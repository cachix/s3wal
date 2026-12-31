//! Split one full leaf while another remains live across archive generations.
use std::{collections::HashSet, sync::Arc, time::Duration};

use futures::TryStreamExt;
use object_store::{memory::InMemory, ObjectStore};
use s3wal::{
    cleanup_receipt_archive, compact_receipts, open, open_reader, Limits, LogPosition, Storage,
};

use super::{interrupt, plan, Collection, Compaction, Job, Process, RustFs, TEST};

const PAGE: u64 = 4096;
const LAST: u64 = 2 * PAGE + 1;

fn entry(id: u64) -> (String, Vec<u8>) {
    (format!("order-{id}"), id.to_be_bytes().to_vec())
}

// Use normal appends and compaction once, then copy their durable objects
// into separate RustFS prefixes. Avoid thousands of HTTP requests per case.
async fn fixture() -> Storage {
    let store = Arc::new(InMemory::new());
    let storage = Storage::new(store.clone());
    let writer = open(store, "fixture").await.unwrap();
    for start in [1, PAGE + 1] {
        let ids = start..start + PAGE;
        let at = writer
            .append_keyed(ids.clone().map(entry).collect())
            .await
            .unwrap();
        assert_eq!(at, ids.map(LogPosition::from_offset).collect::<Vec<_>>());
    }
    assert_eq!(
        compact_receipts(&storage, "fixture").await.unwrap(),
        (2 * PAGE) as usize
    );
    writer.close().await.unwrap();
    storage
}

async fn install(fixture: &Storage, store: Arc<dyn ObjectStore>, prefix: &str) {
    let storage = Storage::new(store.clone());
    for path in fixture.list_prefix("fixture").await.unwrap() {
        let bytes = fixture.get(&path).await.unwrap();
        storage
            .put_bytes(
                &path.replacen("fixture", prefix, 1),
                Arc::unwrap_or_clone(bytes),
                Default::default(),
            )
            .await
            .unwrap();
    }
    let writer = open(store, prefix).await.unwrap();
    let (key, payload) = entry(LAST);
    let at = writer.append_once(&key, payload).await.unwrap();
    assert_eq!(at.offset(), LAST);
    writer
        .reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(at, 1, "audit", false)
        .await
        .unwrap();
    writer.close().await.unwrap();
}

// Read the published links independently of the writer's lookup cache.
async fn leaves(store: Arc<dyn ObjectStore>, prefix: &str) -> HashSet<String> {
    let reader = open_reader(store.clone(), prefix).await.unwrap();
    let id = reader
        .manifest()
        .await
        .unwrap()
        .unwrap()
        .receipt_archive
        .unwrap();
    let path = format!("{prefix}/idempotency/archive/{id}");
    let bytes = Storage::new(store).get(&path).await.unwrap();
    let root: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let directory = &root["data"];
    assert_eq!(directory["level"], 0);
    let children = directory["children"].as_object().unwrap();
    let ids: HashSet<_> = children
        .values()
        .map(|link| link["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), children.len());
    ids
}

async fn check_keys(store: Arc<dyn ObjectStore>, prefix: &str) {
    let writer = open(store, prefix).await.unwrap();
    let ids = (1..=LAST).rev();
    let at = writer
        .append_keyed(ids.clone().map(entry).collect())
        .await
        .unwrap();
    assert_eq!(at.len(), LAST as usize);
    for (id, pos) in ids.zip(at) {
        assert_eq!(pos.offset(), id, "retry moved key {id}");
    }
    let reader = writer.reader(Default::default()).await.unwrap();
    let start = LogPosition::from_offset(LAST);
    assert_eq!(reader.oldest_timestamp().await.unwrap(), start);
    let mut records = reader.replay_from(start);
    let last = records.try_next().await.unwrap().unwrap();
    assert_eq!(last.position, start);
    assert_eq!(last.data, entry(LAST).1);
    assert!(records.try_next().await.unwrap().is_none());
    reader.scrub(Limits::UNLIMITED).await.unwrap();
}

async fn crash_sweep(server: &mut RustFs, prefix: &str, after_delete: bool) {
    let mut sweeper = Process::spawn(
        server,
        TEST,
        &format!("{prefix}-sweep"),
        (server.address, prefix, Job::Sweep { after_delete }),
    );
    sweeper.wait_for("accepted").await;
    server.kill();
    sweeper.kill();
    server.boot();
}

async fn exercise(server: &mut RustFs, template: &Storage, cut: Compaction, writes: usize) {
    let prefix = format!("split-{cut:?}-{writes}");
    let store = server.store(server.address);
    install(template, store.clone(), &prefix).await;
    let original = leaves(store, &prefix).await;
    assert_eq!(original.len(), 2);

    // One new receipt splits a full leaf. The compactor writes two new
    // leaves and a root which still references the untouched original.
    interrupt(server, &prefix, Collection::DeleteFragments, cut, writes).await;
    let store = server.store(server.address);
    let storage = Storage::new(store.clone());
    let current = leaves(store.clone(), &prefix).await;
    if cut == Compaction::Pages {
        assert_eq!(current, original);
    } else {
        assert_eq!(current.len(), 3);
        assert_eq!(original.intersection(&current).count(), 1);
    }
    assert_eq!(
        storage
            .list_prefix(&format!("{prefix}/log"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(plan(&storage, &prefix).await.first_to_keep.offset(), LAST);
    check_keys(store.clone(), &prefix).await;

    let writer = open(store.clone(), &prefix).await.unwrap();
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert!(plan(&storage, &prefix).await.is_empty());
    assert_eq!(
        compact_receipts(&storage, &prefix).await.unwrap(),
        usize::from(cut != Compaction::DeleteReceipts)
    );
    let live = leaves(store, &prefix).await;
    assert_eq!(live.len(), 3);
    assert_eq!(original.intersection(&live).count(), 1);

    let mut abandoned = match cut {
        Compaction::Pages => writes,
        Compaction::Publish => 2,
        _ => 0,
    };
    if cut == Compaction::Pages && writes == 3 {
        // A published sweep leaves its previous root behind as well.
        crash_sweep(server, &prefix, false).await;
        abandoned += 1;
    } else if cut == Compaction::Publish {
        crash_sweep(server, &prefix, true).await;
        abandoned = 0;
    }
    let store = server.store(server.address);
    let storage = Storage::new(store.clone());
    assert_eq!(leaves(store.clone(), &prefix).await, live);
    assert_eq!(
        cleanup_receipt_archive(&storage, &prefix).await.unwrap(),
        abandoned
    );
    assert_eq!(cleanup_receipt_archive(&storage, &prefix).await.unwrap(), 0);
    assert_eq!(leaves(store.clone(), &prefix).await, live);
    assert_eq!(
        storage
            .list_prefix(&format!("{prefix}/idempotency/archive"))
            .await
            .unwrap()
            .len(),
        4
    );
    assert!(storage
        .list_prefix(&format!("{prefix}/idempotency/v1"))
        .await
        .unwrap()
        .is_empty());
    check_keys(store, &prefix).await;
}

#[tokio::test]
#[ignore = "kills maintenance processes and private RustFS, requires rustfs and curl"]
async fn crashes_during_archive_splits() {
    let template = fixture().await;
    let mut server = RustFs::start();
    for (cut, writes) in [
        (Compaction::Pages, 1),
        (Compaction::Pages, 2),
        (Compaction::Pages, 3),
        (Compaction::Publish, 3),
        (Compaction::DeleteOldPages, 3),
        (Compaction::DeleteReceipts, 3),
    ] {
        eprintln!("{cut:?} after {writes} archive writes");
        tokio::time::timeout(
            Duration::from_secs(120),
            exercise(&mut server, &template, cut, writes),
        )
        .await
        .unwrap_or_else(|_| panic!("stalled at {cut:?} after {writes} writes"));
    }
}
