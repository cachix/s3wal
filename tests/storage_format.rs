//! Read frozen v5 objects without rewriting them.
//! See fixtures/README.md for the source revision and expected contents.
use std::sync::Arc;

use futures::TryStreamExt;
use s3wal::low_level::{
    unprefixed_fragment_path, FragmentSeqNo, Limits, LogReader, Manifest, ScrubError, Snapshot,
    Storage,
};
use s3wal::{object_store::memory::InMemory, Error, LogPosition};
use s3wal::{open, StorageFormat};
use serde_json::json;

const ROOT: &[u8] = include_bytes!("fixtures/v5/manifest/MANIFEST");
const MANIFEST: &str = "log/manifest/MANIFEST";

fn pos(n: u64) -> LogPosition {
    LogPosition::from_offset(n)
}

async fn restore() -> (Arc<InMemory>, Storage) {
    restore_fixture("v5").await
}

async fn restore_fixture(fixture: &str) -> (Arc<InMemory>, Storage) {
    let store = Arc::new(InMemory::new());
    let storage = Storage::new(store.clone());
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(fixture);
    let mut dirs = vec![root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let key = path
                    .strip_prefix(&root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .replace('\\', "/");
                let bytes = std::fs::read(path).unwrap();
                storage
                    .put_bytes(&format!("log/{key}"), bytes, Default::default())
                    .await
                    .unwrap();
            }
        }
    }
    (store, storage)
}

#[tokio::test]
async fn frozen_shared_receipt_survives_retirement_and_reopen() {
    let (store, storage) = restore_fixture("groups").await;
    let log = open(store.clone(), "log").await.unwrap();
    assert_eq!(
        reader(&storage).await.oldest_position().await.unwrap(),
        pos(18)
    );
    assert!(storage.list_prefix("log/log").await.unwrap().is_empty());
    let groups = "log/idempotency/groups";
    assert_eq!(storage.list_prefix(groups).await.unwrap().len(), 1);
    let mut entries: Vec<_> = (0..17u8)
        .rev()
        .map(|i| (format!("group-{i}"), vec![i]))
        .collect();
    entries.push(entries[0].clone());
    let mut expected: Vec<_> = (1..=17).rev().map(pos).collect();
    expected.push(pos(17));
    assert_eq!(log.append_keyed(entries.clone()).await.unwrap(), expected);
    assert!(matches!(
        log.append_once("group-9", vec![8]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(log.compact_receipts().await.unwrap(), 17);
    assert!(storage.list_prefix(groups).await.unwrap().is_empty());
    log.close().await.unwrap();

    let reopened = open(store, "log").await.unwrap();
    assert_eq!(reopened.append_keyed(entries).await.unwrap(), expected);
    assert_eq!(
        reopened.append_once("group-9", vec![9]).await.unwrap(),
        pos(10)
    );
    assert_eq!(reopened.append(vec![42]).await.unwrap(), pos(18));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn frozen_receipts_survive_collection_and_recompaction() {
    let (store, storage) = restore_fixture("archive").await;
    let log = open(store.clone(), "log").await.unwrap();
    let orders: Vec<_> = (0..16u8).map(|i| (format!("order-{i}"), vec![i])).collect();
    let positions: Vec<_> = (1..=16).map(pos).collect();
    let batch = vec![vec![16], vec![17]];
    assert_eq!(log.append_keyed(orders.clone()).await.unwrap(), positions);
    assert_eq!(
        log.append_many_once("pair", batch.clone()).await.unwrap(),
        pos(17)
    );
    assert!(matches!(
        log.append_once("pair", vec![16]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(log.append_once("next", vec![18]).await.unwrap(), pos(19));
    assert_eq!(log.compact_receipts().await.unwrap(), 1);
    assert_eq!(log.cleanup_receipt_archive().await.unwrap(), 0);
    log.close().await.unwrap();

    let manifest = Manifest::decode(&storage.get(MANIFEST).await.unwrap()).unwrap();
    let root = format!(
        "log/idempotency/archive/{}",
        manifest.receipt_archive.unwrap()
    );
    assert!(storage.get(&root).await.unwrap().starts_with(b"S3WD\x03"));
    let log = open(store, "log").await.unwrap();
    assert_eq!(log.append_keyed(orders).await.unwrap(), positions);
    assert_eq!(log.append_many_once("pair", batch).await.unwrap(), pos(17));
    assert_eq!(log.append_once("next", vec![18]).await.unwrap(), pos(19));
    assert_eq!(
        reader(&storage).await.next_position().await.unwrap(),
        pos(20)
    );
    log.close().await.unwrap();
}

async fn reader(storage: &Storage) -> LogReader {
    LogReader::open_classic(Default::default(), Arc::new(storage.clone()), "log".into())
        .await
        .unwrap()
}

async fn overwrite(storage: &Storage, key: &str, body: &impl serde::Serialize) {
    storage
        .put_bytes(key, serde_json::to_vec(body).unwrap(), Default::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn v5_replay_reconcile_append_collect_and_reopen() {
    let (store, storage) = restore().await;
    let reader = reader(&storage).await;
    let manifest = Manifest::decode(ROOT).unwrap();
    assert_eq!(reader.manifest().await.unwrap().unwrap(), manifest);
    assert_eq!(reader.oldest_position().await.unwrap(), pos(3));
    assert_eq!(reader.load_intrinsic_cursor().await.unwrap(), Some(pos(3)));
    assert_eq!(reader.next_position().await.unwrap(), pos(14));
    let audit = reader.scrub(Limits::UNLIMITED).await.unwrap();
    assert_eq!(audit.bytes_read, 442);
    assert_eq!(
        audit.calculated_setsum + manifest.collected,
        manifest.setsum
    );
    let records = reader
        .replay_from(pos(3))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let expected = [
        vec![],
        vec![0, 255, 1],
        b"wal".to_vec(),
        vec![42],
        vec![4],
        vec![5],
        vec![6],
        vec![7],
        vec![8],
        vec![7],
        vec![7],
    ];
    assert_eq!(records.len(), expected.len());
    for (i, (record, data)) in records.iter().zip(expected).enumerate() {
        assert_eq!(record.position, pos(3) + i);
        assert_eq!(record.data, data);
    }
    assert!(matches!(
        reader.replay_from(pos(2)).try_next().await,
        Err(Error::GarbageCollected)
    ));
    let log = open(store.clone(), "log").await.unwrap();
    // Complete the second pending receipt first. The payloads are identical.
    assert_eq!(log.append_once("right", vec![7]).await.unwrap(), pos(13));
    assert_eq!(log.append_once("left", vec![7]).await.unwrap(), pos(12));
    assert_eq!(
        log.append_many_once("retired", vec![vec![0], vec![1]])
            .await
            .unwrap(),
        pos(1)
    );
    assert_eq!(
        log.append_many_once("batch", vec![vec![], vec![0, 255, 1], b"wal".to_vec()])
            .await
            .unwrap(),
        pos(3)
    );
    assert_eq!(log.append_once("single", vec![42]).await.unwrap(), pos(6));
    assert!(matches!(
        log.append_once("single", vec![43]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(log.append(vec![9]).await.unwrap(), pos(14));
    reader
        .update_intrinsic_cursor(pos(7), 7, "model", false)
        .await
        .unwrap();
    log.garbage_collect().await.unwrap();
    log.close().await.unwrap();
    let reopened = open(store, "log").await.unwrap();
    assert_eq!(reader.oldest_position().await.unwrap(), pos(7));
    assert_eq!(
        reopened.append_once("single", vec![42]).await.unwrap(),
        pos(6)
    );
    assert_eq!(reopened.append(vec![10]).await.unwrap(), pos(15));
    reader.scrub(Limits::UNLIMITED).await.unwrap();
}

#[tokio::test]
async fn invalid_root_cannot_be_refreshed_reopened_or_overwritten() {
    let (store, storage) = restore().await;
    let reader = reader(&storage).await;
    let before = reader.manifest_and_witness().await.unwrap().unwrap();
    let mut corrupt = ROOT.to_vec();
    corrupt[20] ^= 1;
    storage
        .put_bytes(MANIFEST, corrupt, Default::default())
        .await
        .unwrap();
    let (_, tag) = storage.get_with_e_tag(MANIFEST).await.unwrap();
    assert!(matches!(
        reader.refresh_manifest(&before).await,
        Err(Error::CorruptManifest(_))
    ));
    assert!(matches!(
        open(store, "log").await,
        Err(Error::CorruptManifest(_))
    ));
    assert_eq!(storage.get_with_e_tag(MANIFEST).await.unwrap().1, tag);
}

#[test]
fn default_rollover_bounds_the_direct_tail_and_groups_full_leaves() {
    let options = s3wal::low_level::SnapshotOptions::default();
    let mut root = Manifest::new_empty("producer");
    // At most one snapshot is published per append. The last leaf fills
    // the parent on one append and the next append publishes that parent.
    for n in 1..=16_386u64 {
        let seq_no = FragmentSeqNo::from_u64(n);
        let mut setsum = s3wal::low_level::Setsum::default();
        setsum.insert(&n.to_be_bytes());
        root.apply_fragment(s3wal::low_level::Fragment {
            path: unprefixed_fragment_path(seq_no),
            seq_no,
            start: pos(n),
            limit: pos(n + 1),
            num_bytes: 53,
            setsum,
        });
        if let Some(snapshot) = root.generate_snapshot(options, "producer") {
            root.apply_snapshot(&snapshot).unwrap();
        }
        assert!(root.fragments.len() <= 128);
        if n == 128 || n == 16_385 || n == 16_386 {
            let encoded = root.encode().unwrap();
            assert_eq!(
                encoded.len(),
                110 + 48 * root.fragments.len() + 49 * root.snapshots.len()
            );
            assert_eq!(Manifest::decode(&encoded).unwrap(), root);
        }
    }
    assert_eq!(root.snapshots.len(), 1);
    assert_eq!(root.snapshots[0].depth, 2);
    assert_eq!(root.snapshots[0].limit, pos(16_385));
    assert_eq!(root.fragments.len(), 2);
}

#[test]
fn frozen_manifests_round_trip_byte_for_byte() {
    for bytes in [
        ROOT,
        include_bytes!("fixtures/archive/manifest/MANIFEST").as_slice(),
    ] {
        assert_eq!(Manifest::decode(bytes).unwrap().encode().unwrap(), bytes);
    }
    let mut root = Manifest::new_empty("λογ 🚀");
    for n in 0..16 {
        root.initial_offset = (n & 1 != 0).then(|| pos(u64::MAX));
        root.initial_seq_no = (n & 2 != 0).then_some(FragmentSeqNo::BEGIN);
        root.gc_plan_digest = (n & 4 != 0).then(|| "00".repeat(32));
        root.receipt_archive = (n & 8 != 0).then(|| "ab".repeat(32));
        assert_eq!(Manifest::decode(&root.encode().unwrap()).unwrap(), root);
    }
}

#[test]
fn rejects_bad_roots_before_omitting_derived_fields() {
    for change in 0..13 {
        let mut bad = Manifest::decode(ROOT).unwrap();
        match change {
            0 => bad.initial_seq_no = Some(FragmentSeqNo::ZERO),
            1 => bad.initial_offset = Some(pos(2)),
            2 => bad.collected = Default::default(),
            3 => bad.acc_bytes = 441,
            4 => bad.snapshots[0].path_to_snapshot = "manifest/MANIFEST".into(),
            5 => bad.snapshots[0].depth = 0,
            6 => bad.snapshots[1].start = pos(9),
            7 => bad.snapshots[1].num_bytes = u64::MAX,
            8 => {
                bad.fragments[0].path =
                    "log/Bucket=0000000000001000/FragmentSeqNo=0000000000000009.s3wal".into()
            }
            9 => bad.fragments[0].limit = pos(12),
            10 => bad.fragments.clear(),
            11 => bad.receipt_archive = Some("AB".repeat(32)),
            _ => bad.gc_plan_digest = Some("123".into()),
        }
        assert!(
            matches!(bad.encode(), Err(Error::CorruptManifest(_))),
            "case {change}"
        );
    }
}

#[test]
fn rejects_corruption_even_with_a_recomputed_checksum() {
    let reject = |bytes: &[u8]| {
        assert!(matches!(
            Manifest::decode(bytes),
            Err(Error::CorruptManifest(_))
        ))
    };
    let checked = |mut body: Vec<u8>| {
        body.extend(crc32fast::hash(&body).to_be_bytes());
        reject(&body);
    };
    for n in 0..ROOT.len() {
        let mut damaged = ROOT.to_vec();
        damaged[n] ^= 1;
        reject(&damaged);
        reject(&ROOT[..n]);
    }
    let body = &ROOT[..ROOT.len() - 4];
    for n in 0..body.len() {
        checked(body[..n].to_vec());
    }
    let mut longer = body.to_vec();
    longer.push(0);
    checked(longer);
    // Version, flags, lengths, byte count, total checksum, writer UTF-8,
    // first snapshot depth and last range limit.
    for (offset, replacement) in [
        (4, vec![6]),
        (5, vec![0x80]),
        (6, vec![255; 4]),
        (10, vec![255; 4]),
        (14, vec![255; 4]),
        (18, vec![0; 8]),
        (26, vec![0; 32]),
        (106, vec![255]),
        (122, vec![0]),
        (body.len() - 48, vec![0; 8]),
    ] {
        let mut bytes = body.to_vec();
        bytes[offset..offset + replacement.len()].copy_from_slice(&replacement);
        checked(bytes);
    }
    let root = Manifest::decode(ROOT).unwrap();
    reject(&serde_json::to_vec(&root).unwrap());
    for version in 1..=5 {
        reject(&serde_json::to_vec(&json!({format!("s3wal-v{version}"): root})).unwrap());
    }
}

#[tokio::test]
async fn unsupported_manifest_stops_writes_and_receipt_retirement() {
    let (store, storage) = restore().await;
    let previous = json!({"s3wal-v4":Manifest::decode(ROOT).unwrap()});
    overwrite(&storage, MANIFEST, &previous).await;
    let keys = storage.list_prefix("log/idempotency").await.unwrap();
    assert!(!keys.is_empty());
    assert!(matches!(
        open(store, "log").await,
        Err(Error::CorruptManifest(_))
    ));
    assert!(matches!(
        s3wal::low_level::compact_receipts(&storage, "log").await,
        Err(Error::CorruptManifest(_))
    ));
    assert_eq!(storage.list_prefix("log/idempotency").await.unwrap(), keys);
    assert_eq!(
        *storage.get(MANIFEST).await.unwrap(),
        serde_json::to_vec(&previous).unwrap()
    );
}

#[tokio::test]
async fn full_scrub_checks_the_sequence_between_leaves_and_the_tail() {
    let (_, storage) = restore().await;
    let mut manifest = Manifest::decode(ROOT).unwrap();
    // This tail is locally plausible, including its canonical path, but the
    // preceding snapshot actually ends at sequence 8.
    let tail = &mut manifest.fragments[0];
    tail.seq_no = FragmentSeqNo::from_u64(10);
    tail.path = unprefixed_fragment_path(tail.seq_no);
    manifest.scrub().unwrap();
    storage
        .put_bytes(MANIFEST, manifest.encode().unwrap(), Default::default())
        .await
        .unwrap();
    let reader = reader(&storage).await;
    let errors = reader.scrub(Limits::UNLIMITED).await.unwrap_err();
    assert!(
        matches!(&errors[..], [Error::ScrubError(e)] if matches!(e.as_ref(),ScrubError::NonContiguousFragments{expected,got} if expected.as_u64()==9 && got.as_u64()==10))
    );
    // A subrange can begin at a sequence greater than the retained bound.
    assert_eq!(
        reader
            .scan(
                pos(8),
                Limits {
                    max_records: Some(2),
                    ..Limits::UNLIMITED
                }
            )
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn snapshot_metadata_is_checked_against_the_parent() {
    let (_, storage) = restore().await;
    let manifest = Manifest::decode(ROOT).unwrap();
    let path = format!("log/{}", manifest.snapshots[1].path_to_snapshot);
    let bytes = storage.get(&path).await.unwrap();
    let original: Snapshot = serde_json::from_slice(&bytes).unwrap();
    let reader = reader(&storage).await;
    for change in 0..5 {
        let mut snap = original.clone();
        match change {
            0 => snap.fragments[1].seq_no = snap.fragments[0].seq_no,
            1 => snap.fragments[0].num_bytes += 1,
            2 => snap.fragments[0].start = pos(7),
            3 => snap.fragments[1].path = "other/object".into(),
            _ => snap.depth += 1,
        }
        overwrite(&storage, &path, &snap).await;
        assert!(
            matches!(
                reader.scan(pos(3), Limits::UNLIMITED).await,
                Err(Error::CorruptManifest(_))
            ),
            "case {change}"
        );
    }
}

#[test]
fn direct_sequences_advance_per_fragment_even_after_collection() {
    // Flatten the frozen leaf into a root with a non-default retention boundary.
    let mut root = Manifest::decode(ROOT).unwrap();
    let pointer = &root.snapshots[1];
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/v5")
        .join(&pointer.path_to_snapshot);
    let leaf: Snapshot = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    root.initial_offset = Some(pointer.start);
    root.initial_seq_no = Some(leaf.fragments[0].seq_no);
    root.collected = root.setsum - leaf.setsum;
    root.snapshots.clear();
    root.fragments = leaf.fragments;
    root.scrub().unwrap();
    for (index, n) in [
        (0, 0),
        (0, 1),
        (0, 6),
        (1, 4),
        (1, 5),
        (1, 7),
        (1, u64::MAX),
    ] {
        let mut bad = root.clone();
        let fragment = &mut bad.fragments[index];
        fragment.seq_no = FragmentSeqNo::from_u64(n);
        fragment.path = unprefixed_fragment_path(fragment.seq_no);
        assert!(matches!(
            *bad.scrub().unwrap_err(),
            ScrubError::NonContiguousFragments { .. }
        ));
        assert!(matches!(bad.encode(), Err(Error::CorruptManifest(_))));
    }
    root.initial_seq_no = Some(FragmentSeqNo::from_u64(u64::MAX));
    root.fragments[0].seq_no = root.initial_seq_no.unwrap();
    root.fragments[1].seq_no = FragmentSeqNo::ZERO;
    assert!(root.scrub().is_err());
    root.fragments.truncate(1);
    root.collected = root.setsum - root.fragments[0].setsum;
    root.scrub().unwrap();
    assert_eq!(root.next_fragment_seq_no(), None);
}

#[tokio::test]
async fn empty_scan_skips_snapshot_reads() {
    let (_, storage) = restore().await;
    let reader = reader(&storage).await;
    let manifest = Manifest::decode(ROOT).unwrap();
    // Position 4 is inside both the first snapshot and its first batch.
    // A zero-length range needs neither object.
    let key = format!("log/{}", manifest.snapshots[0].path_to_snapshot);
    storage.delete(&key).await.unwrap();
    let limits = Limits {
        max_records: Some(0),
        ..Limits::UNLIMITED
    };
    let mut short = false;
    let fragments = reader
        .scan_with_cache(&manifest, pos(4), limits, &mut short)
        .await
        .unwrap();
    assert!(fragments.is_empty());
    assert!(short);
    assert_eq!(
        s3wal::low_level::scan_from_manifest(&manifest, pos(4), limits),
        Some(vec![])
    );
}

#[tokio::test]
async fn bounded_scrub_only_reports_verified_bytes_and_keeps_corruption_errors() {
    let (_, storage) = restore().await;
    let reader = reader(&storage).await;
    let head = reader
        .scan(pos(3), Limits::UNLIMITED)
        .await
        .unwrap()
        .remove(0);
    for limits in [
        Limits {
            max_files: Some(1),
            ..Limits::UNLIMITED
        },
        Limits {
            max_bytes: Some(head.num_bytes),
            ..Limits::UNLIMITED
        },
        Limits {
            max_records: Some(2),
            ..Limits::UNLIMITED
        },
    ] {
        let report = reader.scrub(limits).await.unwrap();
        assert!(report.short_read);
        assert_eq!(report.bytes_read, head.num_bytes);
        assert_eq!(report.calculated_setsum, head.setsum);
    }
    let report = reader
        .scrub(Limits {
            max_files: Some(0),
            ..Limits::UNLIMITED
        })
        .await
        .unwrap();
    assert!(report.short_read);
    assert_eq!(report.bytes_read, 0);
    let mut wrong = head.clone();
    wrong.num_bytes += 1;
    assert!(matches!(
        reader.read_records(&wrong).await,
        Err(Error::CorruptFragment(_))
    ));
    let mut wrong = head.clone();
    wrong.limit += 1usize;
    assert!(matches!(
        reader.read_records(&wrong).await,
        Err(Error::CorruptFragment(_))
    ));
    let path = format!("log/{}", head.path);
    let mut data = storage.get(&path).await.unwrap().as_ref().clone();
    data[48] ^= 1;
    storage
        .put_bytes(&path, data, Default::default())
        .await
        .unwrap();
    let errors = reader
        .scrub(Limits {
            max_files: Some(1),
            ..Limits::UNLIMITED
        })
        .await
        .unwrap_err();
    assert!(matches!(&errors[..], [Error::CorruptFragment(_)]));
}

#[tokio::test]
async fn broken_snapshot_metadata_cannot_advance_gc() {
    let (store, storage) = restore().await;
    let log = open(store, "log").await.unwrap();
    let manifest = Manifest::decode(ROOT).unwrap();
    let path = format!("log/{}", manifest.snapshots[0].path_to_snapshot);
    let mut snap: Snapshot = serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    snap.snapshots[1].start = pos(5);
    overwrite(&storage, &path, &snap).await;
    let reader = reader(&storage).await;
    reader
        .update_intrinsic_cursor(pos(8), 8, "model", false)
        .await
        .unwrap();
    let before = storage.list_prefix("log").await.unwrap();
    assert!(matches!(
        log.garbage_collect().await,
        Err(Error::CorruptManifest(_))
    ));
    assert_eq!(storage.list_prefix("log").await.unwrap(), before);
    assert_eq!(storage.get(MANIFEST).await.unwrap().as_slice(), ROOT);
}

struct BadCache(Snapshot);

#[async_trait::async_trait]
impl s3wal::low_level::SnapshotCache for BadCache {
    async fn get(
        &self,
        pointer: &s3wal::low_level::SnapshotPointer,
    ) -> Result<Option<Snapshot>, Error> {
        Ok((pointer.setsum == self.0.setsum).then(|| self.0.clone()))
    }
    async fn put(&self, _: &s3wal::low_level::SnapshotPointer, _: &Snapshot) -> Result<(), Error> {
        Ok(())
    }
}

#[tokio::test]
async fn cached_snapshots_cannot_bypass_validation_on_scan_or_collection() {
    use s3wal::low_level::{ManifestManagerFactory, ManifestPublisher};
    let (_, storage) = restore().await;
    let manifest = Manifest::decode(ROOT).unwrap();
    let path = format!("log/{}", manifest.snapshots[1].path_to_snapshot);
    let mut snap: Snapshot = serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    snap.fragments[0].path = "other/object".into();
    let cache = Arc::new(BadCache(snap));
    let mut reader = reader(&storage).await;
    reader.with_cache(cache.clone());
    assert!(matches!(
        reader.scan(pos(3), Limits::UNLIMITED).await,
        Err(Error::CorruptManifest(_))
    ));
    let (_, factory) = s3wal::low_level::create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(storage),
        "log".into(),
        "audit".into(),
        Arc::new(()),
        cache,
    );
    let manager = factory.open_publisher().await.unwrap();
    assert!(matches!(
        manager.compute_garbage(&Default::default(), pos(9)).await,
        Err(Error::CorruptManifest(_))
    ));
}

#[tokio::test]
async fn invalid_append_ranges_fail_without_waiting_or_publishing() {
    use s3wal::low_level::{ManifestManagerFactory, ManifestPublisher};
    let (_, storage) = restore().await;
    let (_, factory) = s3wal::low_level::create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(storage.clone()),
        "log".into(),
        "audit".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let manager = factory.open_publisher().await.unwrap();
    let seq = FragmentSeqNo::from_u64(10);
    for (start, count) in [(13, 1), (15, 1), (14, 0), (14, u64::MAX)] {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            manager.publish_fragment(
                &(seq, pos(start)),
                &unprefixed_fragment_path(seq),
                count,
                53,
                Default::default(),
                None,
            ),
        )
        .await
        .expect("the next sequence number should never be postponed");
        assert!(matches!(result, Err(Error::CorruptManifest(_))));
    }
    assert_eq!(storage.get(MANIFEST).await.unwrap().as_slice(), ROOT);
}

#[tokio::test]
async fn v5_pending_claim_expiry_is_preserved_without_silent_upgrade() {
    let (store, storage) = restore().await;
    let log = open(store.clone(), "log").await.unwrap();
    reader(&storage)
        .await
        .update_intrinsic_cursor(pos(14), 14, "collector", false)
        .await
        .unwrap();
    log.garbage_collect().await.unwrap();
    let root = storage.get(MANIFEST).await.unwrap();
    assert!(root.starts_with(b"S3WM\x05"));
    assert_eq!(
        Manifest::decode(&root).unwrap().storage_format(),
        StorageFormat::V5
    );
    let fresh = open(store, "log").await.unwrap();
    assert_eq!(
        fresh.reader().info().await.unwrap().storage_format,
        StorageFormat::V5
    );
    assert!(matches!(
        fresh.append_once("left", vec![7]).await,
        Err(Error::IdempotencyExpired)
    ));
    assert_eq!(fresh.append_once("new", vec![8]).await.unwrap(), pos(14));
    assert!(storage
        .get(MANIFEST)
        .await
        .unwrap()
        .starts_with(b"S3WM\x05"));
}
