use std::sync::Arc;

use futures::TryStreamExt;
use s3wal::{
    create_s3_factories, AppendContention, AppendOutcome, Error, FragmentManagerFactory, Garbage,
    GarbageCollectionOptions, Limits, LogPosition, LogReader, ManifestManagerFactory,
    ManifestPublisher, S3FragmentManagerFactory, S3ManifestManagerFactory, Snapshot, SnapshotCache,
    Storage,
};

use crate::gc_recovery::{open, seed, PREFIX};
use crate::s3_10_properties::TestingSnapshotCache;

fn pos(n: u64) -> LogPosition {
    LogPosition::from_offset(n)
}

fn factories(
    storage: &Arc<Storage>,
    cache: Arc<dyn SnapshotCache>,
) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
    create_s3_factories(
        Default::default(),
        Default::default(),
        storage.clone(),
        PREFIX.into(),
        "peer".into(),
        Arc::new(()),
        cache,
    )
}

async fn reader(storage: &Arc<Storage>) -> LogReader {
    LogReader::open_classic(Default::default(), storage.clone(), PREFIX.into())
        .await
        .unwrap()
}

// Opening a writer here would run recovery and hide a broken publication.
async fn check(storage: &Arc<Storage>, start: u64, expected: &[u8]) {
    let reader = reader(storage).await;
    assert_eq!(reader.oldest_timestamp().await.unwrap(), pos(start));
    assert!(!reader.scrub(Limits::UNLIMITED).await.unwrap().short_read);
    let records = reader
        .replay_from(pos(start))
        .map_ok(|r| r.data[0])
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(records, expected);
}

#[tokio::test]
async fn corrupt_existing_snapshot_cannot_replace_the_direct_tail() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 2).await;
    let manifest = writer.manifest_and_witness().await.unwrap().manifest;
    let path = format!(
        "{PREFIX}/{}",
        s3wal::unprefixed_snapshot_path(manifest.setsum)
    );
    storage
        .put_bytes(&path, b"damaged".to_vec(), Default::default())
        .await
        .unwrap();
    let result = writer
        .append_with_options_outcome(vec![3], None)
        .await
        .unwrap();
    assert_eq!(
        result,
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    check(&storage, 1, &[1, 2]).await;
    storage.delete(&path).await.unwrap();
    open(&storage, "recovery").await.close().await.unwrap();
    check(&storage, 1, &[1, 2, 3]).await;
}

#[tokio::test]
async fn reuse_requires_matching_fragments_even_with_a_matching_pointer() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 3).await;
    let manifest = writer.manifest_and_witness().await.unwrap().manifest;
    let path = format!("{PREFIX}/{}", manifest.snapshots[0].path_to_snapshot);
    let mut snapshot: Snapshot =
        serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    snapshot.writer = "peer".into();
    let (_, factory) = factories(&storage, Arc::new(()));
    let publisher = factory.open_publisher().await.unwrap();
    let pointer = publisher.snapshot_install(&snapshot).await.unwrap();
    // Both layouts are contiguous and have the same logical checksum.
    // Only the original sequence numbers identify the stored fragments.
    for frag in &mut snapshot.fragments {
        frag.seq_no = frag.seq_no.successor().unwrap();
        frag.path = s3wal::unprefixed_fragment_path(frag.seq_no);
    }
    snapshot.scrub().unwrap();
    assert_eq!(snapshot.to_pointer(), pointer);
    assert!(matches!(
        publisher.snapshot_install(&snapshot).await,
        Err(Error::CorruptManifest(_))
    ));
}

#[tokio::test]
async fn scrub_bypasses_reader_and_factory_caches() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 3).await;
    let manifest = writer.manifest_and_witness().await.unwrap().manifest;
    let path = format!("{PREFIX}/{}", manifest.snapshots[0].path_to_snapshot);
    let snapshot: Snapshot = serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    let cache = Arc::new(TestingSnapshotCache::with_snapshots(vec![snapshot]));
    let mut cached = reader(&storage).await;
    cached.with_cache(cache.clone());
    let (f, m) = factories(&storage, cache);
    let factory = LogReader::new(
        Default::default(),
        f.make_consumer().await.unwrap(),
        m.make_consumer().await.unwrap(),
    )
    .unwrap();
    storage.delete(&path).await.unwrap();
    for reader in [cached, factory] {
        assert_eq!(
            reader.scan(pos(1), Limits::UNLIMITED).await.unwrap().len(),
            3
        );
        let errors = reader.scrub(Limits::UNLIMITED).await.unwrap_err();
        assert!(matches!(errors.as_slice(), [Error::CorruptManifest(_)]));
    }
}

async fn prepare(storage: &Arc<Storage>) -> (Garbage, s3wal::PreparedGarbage) {
    let writer = seed(storage, 6).await;
    let prepared = writer
        .garbage_collect_phase1_compute_garbage(&Default::default(), Some(pos(2)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    writer.close().await.unwrap();
    let plan: Garbage =
        serde_json::from_slice(&storage.get(&Garbage::path(PREFIX)).await.unwrap()).unwrap();
    // Splitting the left leaf also replaces the parent.
    assert_eq!(plan.snapshots_to_make.len(), 2);
    (plan, prepared)
}

#[tokio::test]
async fn resume_rebuilds_missing_snapshots_before_publication() {
    let storage = Arc::new(crate::support::storage());
    let (plan, _) = prepare(&storage).await;
    for snapshot in &plan.snapshots_to_make {
        storage
            .delete(&format!("{PREFIX}/{}", snapshot.path))
            .await
            .unwrap();
    }
    let resumed = open(&storage, "resumed").await;
    resumed
        .garbage_collect(&Default::default(), Some(pos(2)))
        .await
        .unwrap();
    check(&storage, 2, &[2, 3, 4, 5, 6]).await;
}

#[tokio::test]
async fn damaged_replacement_stops_gc_before_publication() {
    let storage = Arc::new(crate::support::storage());
    let (plan, prepared) = prepare(&storage).await;
    let path = format!("{PREFIX}/{}", plan.snapshots_to_make[0].path);
    storage
        .put_bytes(&path, b"damaged".to_vec(), Default::default())
        .await
        .unwrap();
    // The collector has a valid cached copy of the damaged object.
    let cache = TestingSnapshotCache::with_snapshots(plan.snapshots_to_make);
    let (f, m) = factories(&storage, Arc::new(cache));
    let resumed = s3wal::LogWriter::open(Default::default(), "resumed", f, m, None)
        .await
        .unwrap();
    let gc = GarbageCollectionOptions::default();
    assert!(matches!(
        resumed
            .garbage_collect_phase2_update_manifest(&gc, &prepared)
            .await,
        Err(Error::CorruptManifest(_))
    ));
    check(&storage, 1, &[1, 2, 3, 4, 5, 6]).await;
    storage.delete(&path).await.unwrap();
    open(&storage, "retry")
        .await
        .garbage_collect(&gc, Some(pos(2)))
        .await
        .unwrap();
    check(&storage, 2, &[2, 3, 4, 5, 6]).await;
}

#[tokio::test]
async fn cleanup_after_restart_restores_the_published_replacement() {
    let storage = Arc::new(crate::support::storage());
    let (plan, prepared) = prepare(&storage).await;
    let gc = GarbageCollectionOptions::default();
    let writer = open(&storage, "publish").await;
    writer
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    writer.close().await.unwrap();
    storage
        .delete(&format!("{PREFIX}/{}", plan.snapshots_to_make[0].path))
        .await
        .unwrap();
    let resumed = open(&storage, "cleanup").await;
    resumed
        .garbage_collect_phase3_delete_garbage(&gc)
        .await
        .unwrap();
    check(&storage, 2, &[2, 3, 4, 5, 6]).await;
}

#[tokio::test]
async fn saved_plan_cannot_delete_the_first_retained_snapshot_fragment() {
    for cutoff in [2, 3] {
        let storage = Arc::new(crate::support::storage());
        let writer = seed(&storage, 6).await;
        let gc = GarbageCollectionOptions::default();
        assert!(writer
            .garbage_collect_phase1_compute_garbage(&gc, Some(pos(cutoff)))
            .await
            .unwrap()
            .is_some());
        writer.close().await.unwrap();

        // At 2 the plan rewrites both levels. At 3 it promotes an existing leaf.
        // Change just the exclusive deletion limit, leaving all setsums intact.
        let path = Garbage::path(PREFIX);
        let saved = storage.get(&path).await.unwrap();
        let mut plan: Garbage = serde_json::from_slice(&saved).unwrap();
        assert_eq!(plan.snapshots_to_make.is_empty(), cutoff == 3);
        let retained = s3wal::prefixed_fragment_path(PREFIX, plan.fragments_to_drop_limit);
        plan.fragments_to_drop_limit = plan.fragments_to_drop_limit.successor().unwrap();
        storage
            .put_bytes(
                &path,
                serde_json::to_vec(&plan).unwrap(),
                Default::default(),
            )
            .await
            .unwrap();
        let resumed = open(&storage, "resumed").await;
        let before = resumed.manifest_and_witness().await.unwrap();
        let result = resumed.garbage_collect(&gc, Some(pos(cutoff))).await;
        assert!(
            matches!(result, Err(Error::CorruptGarbage(_))),
            "{result:?}"
        );
        assert_eq!(
            reader(&storage)
                .await
                .manifest_and_witness()
                .await
                .unwrap()
                .unwrap(),
            before
        );
        storage.get(&retained).await.unwrap();
        check(&storage, 1, &[1, 2, 3, 4, 5, 6]).await;

        storage
            .put_bytes(&path, saved.as_ref().clone(), Default::default())
            .await
            .unwrap();
        resumed
            .garbage_collect(&gc, Some(pos(cutoff)))
            .await
            .unwrap();
        check(&storage, cutoff, &(cutoff as u8..=6).collect::<Vec<_>>()).await;
    }
}

#[tokio::test]
async fn changed_snapshot_list_cannot_authorize_deletion_before_or_after_publication() {
    for published in [false, true] {
        let storage = Arc::new(crate::support::storage());
        let (mut plan, prepared) = prepare(&storage).await;
        let gc = GarbageCollectionOptions::default();
        if published {
            let writer = open(&storage, "publish").await;
            writer
                .garbage_collect_phase2_update_manifest(&gc, &prepared)
                .await
                .unwrap();
            writer.close().await.unwrap();
        }
        // Keep the correct fragment bounds but omit one snapshot deletion.
        // Recovery must check the complete list before touching any object.
        let path = Garbage::path(PREFIX);
        let saved = storage.get(&path).await.unwrap();
        plan.snapshots_to_drop.remove(0);
        let changed = serde_json::to_vec(&plan).unwrap();
        storage
            .put_bytes(&path, changed.clone(), Default::default())
            .await
            .unwrap();
        let resumed = open(&storage, "resumed").await;
        let mut before = storage.list_prefix(PREFIX).await.unwrap();
        before.sort();
        let result = if published {
            resumed.garbage_collect_phase3_delete_garbage(&gc).await
        } else {
            // Recover without the old token so we exercise validation of
            // the stored deletion list independently of the plan ETag.
            resumed.garbage_collect(&gc, Some(pos(2))).await
        };
        assert!(
            matches!(result, Err(Error::CorruptGarbage(_))),
            "{result:?}"
        );
        let mut after = storage.list_prefix(PREFIX).await.unwrap();
        after.sort();
        assert_eq!(after, before);
        assert_eq!(storage.get(&path).await.unwrap().as_ref(), &changed);
        storage
            .put_bytes(&path, saved.as_ref().clone(), Default::default())
            .await
            .unwrap();
        resumed.garbage_collect(&gc, Some(pos(2))).await.unwrap();
        check(&storage, 2, &[2, 3, 4, 5, 6]).await;
    }
}
