//! Exercise durable phase boundaries using separate handles on the same prefix.
use s3wal::{
    create_s3_factories, AppendContention, AppendOutcome, Cursor, CursorName, CursorStore, Error,
    FragmentSeqNo, GarbageCollectionOptions, Limits, LogPosition, LogWriter, LogWriterOptions,
    ManifestManagerFactory, Profile, S3LogWriter, SnapshotOptions, Storage,
};
use std::sync::Arc;

pub(super) const PREFIX: &str = "recovery";
fn pos(n: u64) -> LogPosition {
    LogPosition::from_offset(n)
}

pub(super) async fn open(storage: &Arc<Storage>, name: &str) -> S3LogWriter {
    open_with_profile(storage, name, Profile::Latency, SMALL_SNAPSHOTS).await
}

pub(super) const SMALL_SNAPSHOTS: SnapshotOptions = SnapshotOptions {
    snapshot_rollover_threshold: 2,
    fragment_rollover_threshold: 2,
};

pub(super) async fn open_with_profile(
    storage: &Arc<Storage>,
    name: &str,
    profile: Profile,
    snapshots: SnapshotOptions,
) -> S3LogWriter {
    let options = LogWriterOptions::from(profile).test_snapshots(snapshots);
    // Opening can recover an orphan and race yet another publication.
    // Retry only explicit pre-append contention, with a finite budget.
    let mut retries = 0;
    loop {
        let (fragments, manifests) = create_s3_factories(
            options.clone(),
            Default::default(),
            storage.clone(),
            PREFIX.into(),
            name.into(),
            Arc::new(()),
            Arc::new(()),
        );
        match LogWriter::open_or_initialize(options.clone(), name, fragments, manifests, None).await
        {
            Err(Error::LogContentionRetry) if retries < 3 => {
                retries += 1;
                tokio::task::yield_now().await;
            }
            Ok(writer) => return writer,
            Err(error) => panic!("opening {name} failed: {error:?}"),
        }
    }
}

pub(super) async fn seed(storage: &Arc<Storage>, count: u64) -> S3LogWriter {
    let writer = open(storage, "seed").await;
    for i in 1..=count {
        assert_eq!(writer.append(vec![i as u8]).await.unwrap(), pos(i));
    }
    let cursors = CursorStore::new(
        Default::default(),
        storage.clone(),
        PREFIX.into(),
        "reader".into(),
    );
    cursors
        .init(
            &CursorName::new("reader").unwrap(),
            Cursor {
                position: pos(count),
                epoch_us: 1,
                writer: "reader".into(),
            },
        )
        .await
        .unwrap();
    writer
}

pub(super) async fn replay(storage: &Arc<Storage>, start: u64) -> Vec<u8> {
    let log = open(storage, "audit").await;
    let reader = log.reader(Default::default()).await.unwrap();
    reader.scrub(Limits::UNLIMITED).await.unwrap();
    assert_eq!(reader.oldest_timestamp().await.unwrap(), pos(start));
    let mut values = vec![];
    for fragment in reader.scan(pos(start), Limits::UNLIMITED).await.unwrap() {
        for (position, bytes) in reader.read_records(&fragment).await.unwrap().1 {
            assert_eq!(position, pos(start + values.len() as u64));
            assert_eq!(bytes.len(), 1);
            values.push(bytes[0]);
        }
    }
    assert_eq!(
        reader.next_write_timestamp().await.unwrap(),
        pos(start + values.len() as u64)
    );
    values
}

#[tokio::test]
async fn delayed_collector_must_not_delete_a_successors_plan() {
    let storage = Arc::new(crate::support::storage());
    let first = seed(&storage, 8).await;
    let gc = GarbageCollectionOptions::default();
    let original = first
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(3)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    first
        .garbage_collect_phase2_update_manifest(&gc, &original)
        .await
        .unwrap();
    let next = open(&storage, "next").await;
    next.garbage_collect_phase3_delete_garbage(&gc, &original)
        .await
        .unwrap();
    let prepared = next
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    // The first collector resumes after the second one has replaced gc/GARBAGE.
    let result = first
        .garbage_collect_phase3_delete_garbage(&gc, &original)
        .await;
    assert_eq!(replay(&storage, 3).await, [3, 4, 5, 6, 7, 8]);
    assert!(matches!(
        result,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    next.garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    // The old wait also cannot cover the new plan's reader grace period.
    let path = s3wal::Garbage::path(PREFIX);
    let saved = storage.get_with_e_tag(&path).await.unwrap();
    assert!(matches!(
        first
            .garbage_collect_phase3_delete_garbage(&gc, &original)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert_eq!(storage.get_with_e_tag(&path).await.unwrap(), saved);
    let fragment = s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(3));
    storage.get(&fragment).await.unwrap();
    next.garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert!(matches!(
        storage.get(&fragment).await,
        Err(s3wal::StorageError::NotFound { .. })
    ));
    assert_eq!(replay(&storage, 6).await, [6, 7, 8]);
}

#[tokio::test]
async fn cleared_plan_requires_proof_of_publication() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let first = seed(&storage, 4).await;
    let next = open(&storage, "next").await;
    let gc = Default::default();
    let original = first
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    assert_eq!(original.first_to_keep(), pos(4));
    // A stricter bound cancels the unpublished plan without replacing it.
    assert!(next
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(1)))
        .await?
        .is_none());
    assert!(matches!(
        first
            .garbage_collect_phase2_update_manifest(&gc, &original)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert!(matches!(
        first
            .garbage_collect_phase3_delete_garbage(&gc, &original)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert_eq!(replay(&storage, 1).await, [1, 2, 3, 4]);

    // After a peer actually publishes and clears a plan both retries are safe.
    let prepared = first
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    next.garbage_collect(&gc, None).await?;
    first
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await?;
    first
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await?;
    assert_eq!(replay(&storage, 4).await, [4]);
    Ok(())
}

#[tokio::test]
async fn interrupted_reset_is_restored_before_issuing_a_new_plan() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let first = seed(&storage, 4).await;
    let gc = Default::default();
    let original = first
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    // Simulate a resetter stopping immediately after its conditional PUT.
    let path = s3wal::Garbage::path(PREFIX);
    let mut marked: serde_json::Value =
        serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    marked["resetting"] = serde_json::json!("interrupted");
    storage
        .put_bytes(
            &path,
            serde_json::to_vec(&marked).unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        first
            .garbage_collect_phase2_update_manifest(&gc, &original)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    let resumed = open(&storage, "resumed").await;
    let plan = resumed
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    let restored = storage.get_with_e_tag(&path).await.unwrap();
    resumed
        .garbage_collect_phase2_update_manifest(&gc, &plan)
        .await?;
    assert_eq!(storage.get_with_e_tag(&path).await.unwrap(), restored);
    resumed
        .garbage_collect_phase3_delete_garbage(&gc, &plan)
        .await?;
    assert_eq!(replay(&storage, 4).await, [4]);
    Ok(())
}

#[tokio::test]
async fn identical_saved_plans_are_bound_to_their_store() -> Result<(), Error> {
    let source = Arc::new(Storage::in_memory());
    seed(&source, 2).await.close().await?;
    // Copy the same objects in the same order so even the two in-memory
    // stores' sequential ETags agree.
    let left = Arc::new(Storage::in_memory());
    let right = Arc::new(Storage::in_memory());
    for path in source.list_prefix(PREFIX).await.unwrap() {
        let data = source.get(&path).await.unwrap();
        for store in [&left, &right] {
            store
                .put_bytes(&path, data.as_ref().clone(), Default::default())
                .await
                .unwrap();
        }
    }
    let a = open(&left, "collector").await;
    let b = open(&right, "collector").await;
    let gc = Default::default();
    let foreign = a
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    let local = b
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .unwrap();
    let path = s3wal::Garbage::path(PREFIX);
    assert_eq!(
        left.get_with_e_tag(&path).await.unwrap(),
        right.get_with_e_tag(&path).await.unwrap()
    );
    assert!(matches!(
        b.garbage_collect_phase2_update_manifest(&gc, &foreign)
            .await,
        Err(Error::MismatchedLogTarget)
    ));
    assert_eq!(replay(&right, 1).await, [1, 2]);
    b.garbage_collect_phase2_update_manifest(&gc, &local)
        .await?;
    assert!(matches!(
        b.garbage_collect_phase3_delete_garbage(&gc, &foreign).await,
        Err(Error::MismatchedLogTarget)
    ));
    right
        .get(&s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN))
        .await
        .unwrap();
    b.garbage_collect_phase3_delete_garbage(&gc, &local).await?;
    assert!(matches!(
        b.garbage_collect_phase2_update_manifest(&gc, &foreign)
            .await,
        Err(Error::MismatchedLogTarget)
    ));
    assert_eq!(replay(&left, 1).await, [1, 2]);
    Ok(())
}

#[tokio::test]
async fn restart_after_manifest_update_finishes_physical_deletion() {
    let storage = Arc::new(crate::support::storage());
    let gc = GarbageCollectionOptions::default();
    let first = seed(&storage, 8).await;
    let prepared = first
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(2)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    first
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    drop(first);
    let path = s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN);
    assert!(storage.get(&path).await.is_ok());
    let resumed = open(&storage, "resumed").await;
    // A late cursor cannot undo a committed retirement or block its cleanup.
    let result = resumed
        .reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(pos(1), 1, "late", false)
        .await;
    assert!(matches!(result, Err(Error::GarbageCollected)));
    resumed.garbage_collect(&gc, Some(pos(2))).await.unwrap();
    assert!(matches!(
        storage.get(&path).await,
        Err(s3wal::StorageError::NotFound { .. })
    ));
    assert_eq!(replay(&storage, 2).await, [2, 3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn stale_writer_cannot_claim_a_recreated_collected_slot_is_durable() {
    let storage = Arc::new(crate::support::storage());
    let stale = open(&storage, "stale").await;
    let current = seed(&storage, 4).await;
    let reader = current.reader(Default::default()).await.unwrap();
    let old = reader.scan(pos(1), Limits::UNLIMITED).await.unwrap();
    current
        .garbage_collect(&Default::default(), Some(pos(3)))
        .await
        .unwrap();
    let result = stale
        .append_with_options_outcome(vec![99], None)
        .await
        .unwrap();
    assert_eq!(replay(&storage, 3).await, [3, 4]);
    assert_eq!(
        result,
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    let path = s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN);
    assert!(matches!(
        storage.get(&path).await,
        Err(s3wal::StorageError::NotFound { .. })
    ));

    // Simulate another stale writer dying just after the PUT. A reader
    // holding its old reference must never get the new bytes.
    upload(&storage, 1, 99).await;
    assert!(matches!(
        reader.read_records(&old[0]).await,
        Err(Error::CorruptFragment(_))
    ));
    assert_eq!(current.cleanup_retired_fragments().await.unwrap(), 1);
    assert_eq!(current.cleanup_retired_fragments().await.unwrap(), 0);
}

async fn upload(storage: &Storage, seq: u64, value: u8) {
    s3wal::upload_fragment(
        storage,
        PREFIX,
        FragmentSeqNo::from_u64(seq),
        pos(seq),
        vec![vec![value]],
        None,
        1,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn sweep_uses_persisted_bounds_and_preserves_recovery_and_foreign_keys() {
    let storage = Arc::new(crate::support::storage());
    let stale = open(&storage, "maintenance").await;
    let writer = seed(&storage, 12).await;
    let gc = GarbageCollectionOptions::default();
    let prepared = writer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(3)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    // A staged plan has no authority to delete anything.
    assert_eq!(stale.cleanup_retired_fragments().await.unwrap(), 0);
    assert_eq!(replay(&storage, 1).await, (1..=12).collect::<Vec<_>>());
    writer
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    writer
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    upload(&storage, 1, 91).await;
    upload(&storage, 2, 92).await;
    upload(&storage, 13, 13).await;
    let key = s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN);
    let untouched = [
        s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::ZERO),
        s3wal::prefixed_fragment_path("recovery-other", FragmentSeqNo::BEGIN),
        key.replace("Bucket=0000000000000000", "Bucket=0000000000001000"),
        key.replace("/log/", "/log/nested/"),
        key.replace("0000000000000001.s3wal", "1.s3wal"),
        s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(15)),
    ];
    for path in &untouched {
        storage
            .put_bytes(path, vec![42], s3wal::object_store::PutMode::Create.into())
            .await
            .unwrap();
    }
    assert_eq!(stale.cleanup_retired_fragments().await.unwrap(), 2);
    assert_eq!(stale.cleanup_retired_fragments().await.unwrap(), 0);
    for path in &untouched {
        assert_eq!(storage.get(path).await.unwrap().as_slice(), [42]);
    }
    assert_eq!(replay(&storage, 3).await, (3..=13).collect::<Vec<_>>());
}

#[tokio::test]
async fn sweep_handles_sparse_retired_buckets_and_a_partly_live_bucket() {
    check_sparse_sweep(crate::support::storage()).await;
}

pub(super) async fn check_sparse_sweep(storage: Storage) {
    let storage = Arc::new(storage);
    // Seed an empty, already collected log with a large gap between buckets.
    const FIRST: u64 = (1 << 40) + 1;
    let (_, manifests) = create_s3_factories(
        Default::default(),
        Default::default(),
        storage.clone(),
        PREFIX.into(),
        "seed".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let mut manifest = s3wal::Manifest::new_empty("seed");
    manifest.initial_offset = Some(pos(FIRST));
    manifest.initial_seq_no = Some(FragmentSeqNo::from_u64(FIRST));
    manifests.init_manifest(&manifest).await.unwrap();
    let writer = open(&storage, "maintenance").await;
    assert_eq!(writer.append(vec![42]).await.unwrap(), pos(FIRST));
    for n in [1, 4095, 4096, FIRST - 1] {
        upload(&storage, n, 99).await;
    }
    upload(&storage, FIRST + 1, 43).await;
    upload(&storage, FIRST + 4096, 44).await;
    assert_eq!(writer.cleanup_retired_fragments().await.unwrap(), 4);
    assert_eq!(writer.cleanup_retired_fragments().await.unwrap(), 0);
    assert_eq!(replay(&storage, FIRST).await, [42, 43]);
    let future = s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(FIRST + 4096));
    assert!(storage.get(&future).await.is_ok());
}

#[tokio::test]
async fn sweep_after_interrupted_gc_while_writer_appends() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 102).await;
    let gc = GarbageCollectionOptions::default();
    let prepared = writer
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .expect("expected a collection plan");
    writer
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    let (fragments, manifests) = create_s3_factories(
        Default::default(),
        Default::default(),
        storage.clone(),
        PREFIX.into(),
        "sweep".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let collector = s3wal::GarbageCollector::open(Default::default(), fragments, manifests)
        .await
        .unwrap();
    // A manual reset must not discard the snapshot deletes still owed
    // by this committed plan, even when a sweep can remove the fragments.
    let path = s3wal::Garbage::path(PREFIX);
    let before = storage.get(&path).await.unwrap();
    assert!(matches!(
        collector.garbage_collect_phase0_reset_garbage(&gc).await,
        Err(Error::Backoff)
    ));
    assert_eq!(storage.get(&path).await.unwrap(), before);
    let appender = open(&storage, "live").await;
    let (removed, appended) = tokio::join!(
        collector.cleanup_retired_fragments(),
        appender.append(vec![103])
    );
    assert_eq!(removed.unwrap(), 101);
    assert_eq!(appended.unwrap(), pos(103));
    // A failed reset may have restored the plan with a new ETag.
    let prepared = collector
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .unwrap();
    // The pending plan can still finish, including its snapshot deletes.
    collector
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert_eq!(replay(&storage, 102).await, [102, 103]);
}

#[tokio::test]
async fn sweep_rejects_a_boundary_inside_a_live_snapshot() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 12).await;
    writer
        .garbage_collect(&Default::default(), Some(pos(3)))
        .await
        .unwrap();
    upload(&storage, 1, 91).await;
    let path = format!("{PREFIX}/manifest/MANIFEST");
    let bytes = storage.get(&path).await.unwrap();
    let mut root = s3wal::Manifest::decode(&bytes).unwrap();
    assert_eq!(root.initial_seq_no, Some(FragmentSeqNo::from_u64(3)));
    assert!(!root.snapshots.is_empty());
    root.initial_seq_no = Some(FragmentSeqNo::from_u64(4));
    storage
        .put_bytes(&path, root.encode().unwrap(), Default::default())
        .await
        .unwrap();
    assert!(matches!(
        writer.cleanup_retired_fragments().await,
        Err(Error::CorruptManifest(_))
    ));
    assert!(storage
        .get(&s3wal::prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN))
        .await
        .is_ok());
    storage
        .put_bytes(&path, bytes.as_ref().clone(), Default::default())
        .await
        .unwrap();
    assert_eq!(replay(&storage, 3).await, (3..=12).collect::<Vec<_>>());
}

async fn write_stream(storage: &Arc<Storage>, name: &str, base: u8) -> Vec<(LogPosition, u8)> {
    let mut expected = vec![];
    for value in base..base + 8 {
        for attempt in 0..32 {
            let writer = open(storage, name).await;
            let position = writer
                .manifest_and_witness()
                .await
                .unwrap()
                .manifest
                .next_write_timestamp();
            let opts = s3wal::AppendOptions::default().with_required_fragment_start(position);
            tokio::task::yield_now().await;
            match writer
                .append_with_options_outcome(vec![value], Some(opts))
                .await
                .unwrap()
            {
                AppendOutcome::Committed(actual) => assert_eq!(actual, position),
                // Repeated races can exhaust recovery's retry budget even
                // on healthy storage. Never replay a possibly durable write.
                // Require its unique value at this exact position after reopen.
                AppendOutcome::Contended(
                    AppendContention::Durable | AppendContention::Indeterminate,
                ) => {}
                AppendOutcome::Contended(AppendContention::Retryable) => {
                    assert!(attempt < 31, "writer starved");
                    continue;
                }
            }
            expected.push((position, value));
            break;
        }
    }
    expected
}

pub(super) async fn resume_with_writers(
    storage: &Arc<Storage>,
    bound: LogPosition,
    base: u8,
) -> Vec<(LogPosition, u8)> {
    let gc = GarbageCollectionOptions::default();
    let collect = async {
        let collector = open(storage, "collector").await;
        tokio::task::yield_now().await;
        match collector.garbage_collect(&gc, Some(bound)).await {
            Ok(())
            | Err(
                Error::LogContentionDurable
                | Error::LogContentionRetry
                | Error::LogContentionFailure
                | Error::GarbageCollectionPrecondition(_),
            ) => {}
            Err(err) => panic!("unexpected collection failure: {err:?}"),
        }
    };
    let (a, b, ()) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        tokio::join!(
            write_stream(storage, "a", base),
            write_stream(storage, "b", base + 20),
            collect
        )
    })
    .await
    .expect("recovery, append or collection stalled");
    // A snapshot rollover can invalidate the saved plan. A fresh collector
    // must finish the prefix after the writers have quiesced.
    let collector = open(storage, "finish").await;
    collector.garbage_collect(&gc, Some(bound)).await.unwrap();
    a.into_iter().chain(b).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_recover_orphan_and_interrupted_collection() {
    let storage = Arc::new(crate::support::storage());
    let gc = GarbageCollectionOptions::default();
    let writer = seed(&storage, 12).await;
    assert!(writer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .is_some());
    drop(writer);
    // Simulate process loss after a fragment PUT, before its manifest CAS.
    upload(&storage, 13, 13).await;
    let writes = resume_with_writers(&storage, pos(6), 20).await;
    let values = replay(&storage, 6).await;
    assert_eq!(values.len(), 8 + 16);
    assert_eq!(values[..8], [6, 7, 8, 9, 10, 11, 12, 13]);
    for (position, value) in writes {
        assert_eq!(values[(position.offset() - 6) as usize], value);
    }
}

#[tokio::test]
async fn collection_refuses_a_malformed_cursor_registry() {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 4).await;
    storage
        .put_bytes(
            &format!("{PREFIX}/cursor/REGISTRY"),
            serde_json::to_vec(&Cursor::default()).unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    let result = writer.garbage_collect(&Default::default(), None).await;
    assert!(matches!(result, Err(Error::CorruptCursor(_))), "{result:?}");
    assert_eq!(replay(&storage, 1).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn resumed_publication_honors_a_new_reader_cursor() {
    let storage = Arc::new(crate::support::storage());
    let gc = GarbageCollectionOptions::default();
    let first = seed(&storage, 8).await;
    let prepared = first
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    first.close().await.unwrap();

    let cursors = CursorStore::new(
        Default::default(),
        storage.clone(),
        PREFIX.into(),
        "late".into(),
    );
    cursors
        .init(
            &CursorName::new("late").unwrap(),
            Cursor {
                position: pos(3),
                epoch_us: 2,
                writer: "late".into(),
            },
        )
        .await
        .unwrap();
    let resumed = open(&storage, "resumed").await;
    let result = resumed
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await;
    assert!(
        matches!(result, Err(Error::GarbageCollectionPrecondition(_))),
        "{result:?}"
    );
    assert_eq!(replay(&storage, 1).await, [1, 2, 3, 4, 5, 6, 7, 8]);

    resumed.garbage_collect(&gc, None).await.unwrap();
    assert_eq!(replay(&storage, 3).await, [3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn restarted_collection_honors_a_more_conservative_retention_bound() {
    let storage = Arc::new(crate::support::storage());
    let gc = GarbageCollectionOptions::default();
    let first = seed(&storage, 8).await;
    assert!(first
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .is_some());
    drop(first);
    let resumed = open(&storage, "resumed").await;
    resumed.garbage_collect(&gc, Some(pos(3))).await.unwrap();
    assert_eq!(replay(&storage, 3).await, [3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn split_promotes_the_only_surviving_child() {
    for cutoff in [3, 4] {
        let storage = Arc::new(crate::support::storage());
        let log = seed(&storage, 6).await;
        // The root covers [1,5) with two leaves. Retain the entire right
        // leaf at 3, or just its final fragment at 4.
        let manifest = log.manifest_and_witness().await.unwrap().manifest;
        let parent = &manifest.snapshots[0];
        let bytes = storage
            .get(&format!("{PREFIX}/{}", parent.path_to_snapshot))
            .await
            .unwrap();
        let tree: s3wal::Snapshot = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(tree.snapshots.len(), 2);

        let gc = GarbageCollectionOptions::default();
        assert!(log
            .garbage_collect_phase1_compute_garbage(&gc, Some(pos(cutoff)))
            .await
            .unwrap()
            .is_some());
        let bytes = storage.get(&s3wal::Garbage::path(PREFIX)).await.unwrap();
        let plan: s3wal::Garbage = serde_json::from_slice(&bytes).unwrap();
        let root = plan.snapshot_for_root.unwrap();
        assert_eq!(plan.snapshots_to_make.len(), usize::from(cutoff == 4));
        if cutoff == 3 {
            assert_eq!(root, tree.snapshots[1]);
        } else {
            assert_eq!(root, plan.snapshots_to_make[0].to_pointer());
        }
        assert!(plan.snapshots_to_drop.contains(parent));
        assert!(plan
            .snapshots_to_drop
            .iter()
            .all(|p| p.path_to_snapshot != root.path_to_snapshot));

        drop(log);
        let resumed = open(&storage, "resumed").await;
        resumed
            .garbage_collect(&gc, Some(pos(cutoff)))
            .await
            .unwrap();
        let remaining = storage
            .list_prefix(&format!("{PREFIX}/snapshot"))
            .await
            .unwrap();
        assert_eq!(remaining, [format!("{PREFIX}/{}", root.path_to_snapshot)]);
        assert_eq!(
            replay(&storage, cutoff).await,
            (cutoff as u8..=6).collect::<Vec<_>>()
        );
        assert_eq!(resumed.append(vec![7]).await.unwrap(), pos(7));
    }
}

#[tokio::test]
async fn long_lived_collector_follows_peer_appends() -> Result<(), Error> {
    let gc = GarbageCollectionOptions::default();
    for profile in [Profile::Latency, Profile::Throughput, Profile::MultiWriter] {
        let storage = Arc::new(crate::support::storage());
        let collector = open_with_profile(&storage, "collector", profile, SMALL_SNAPSHOTS).await;
        let reader = collector.reader(Default::default()).await.unwrap();

        // Start empty, then collect again with the same handle after the
        // producer has published another fragment.
        for n in 1..=2 {
            let producer = open(&storage, "producer").await;
            assert_eq!(producer.append(vec![n as u8]).await?, pos(n));
            let next = pos(n + 1);
            reader
                .update_intrinsic_cursor(next, n, "consumer", false)
                .await?
                .unwrap();
            collector.garbage_collect(&gc, None).await?;
            assert_eq!(reader.oldest_timestamp().await?, next, "{profile:?}");
            assert!(storage
                .list_prefix(&format!("{PREFIX}/log"))
                .await
                .unwrap()
                .is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn collector_follows_peer_retention_without_an_append() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let first = seed(&storage, 8).await;
    let second = open(&storage, "second").await;
    let gc = GarbageCollectionOptions::default();
    first.garbage_collect(&gc, Some(pos(3))).await?;
    second.garbage_collect(&gc, Some(pos(5))).await?;
    assert_eq!(replay(&storage, 5).await, [5, 6, 7, 8]);
    Ok(())
}

#[tokio::test]
async fn stale_collector_finishes_a_committed_direct_fragment_plan() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let first = seed(&storage, 2).await;
    let second = open(&storage, "second").await;
    let gc = GarbageCollectionOptions::default();
    let prepared = first
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .expect("expected a collection plan");
    first
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await?;
    drop(first);
    second.garbage_collect(&gc, None).await?;
    assert_eq!(second.cleanup_retired_fragments().await?, 0);
    assert_eq!(replay(&storage, 2).await, [2]);
    Ok(())
}

#[tokio::test]
async fn stale_collector_plans_from_snapshots_with_a_retention_bound() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let collector = open(&storage, "collector").await;
    let producer = seed(&storage, 8).await;
    let gc = GarbageCollectionOptions::default();
    let prepared = collector
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(4)))
        .await?
        .expect("expected a collection plan");
    assert_eq!(replay(&storage, 1).await, [1, 2, 3, 4, 5, 6, 7, 8]);
    collector
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await?;
    collector
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await?;
    assert_eq!(replay(&storage, 4).await, [4, 5, 6, 7, 8]);
    producer.close().await?;
    Ok(())
}

#[tokio::test]
async fn stale_collector_resumes_a_peer_plan_for_direct_fragments() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let collector = open(&storage, "collector").await;
    let producer = seed(&storage, 2).await;
    let gc = GarbageCollectionOptions::default();
    assert!(producer
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await?
        .is_some());
    collector.garbage_collect(&gc, None).await?;
    assert_eq!(replay(&storage, 2).await, [2]);
    Ok(())
}

#[tokio::test]
async fn collecting_every_record_must_preserve_the_next_recoverable_slot() {
    let storage = Arc::new(crate::support::storage());
    let writer = open(&storage, "collector").await;
    writer.append(vec![1]).await.unwrap();
    let reader = writer.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(pos(2), 1, "reader", false)
        .await
        .unwrap();
    let gc = GarbageCollectionOptions::default();
    let prepared = writer
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .expect("expected a collection plan");
    upload(&storage, 2, 42).await;
    let path = s3wal::Garbage::path(PREFIX);
    let mut plan: s3wal::Garbage =
        serde_json::from_slice(&storage.get(&path).await.unwrap()).unwrap();
    plan.fragments_to_drop_limit = FragmentSeqNo::from_u64(3);
    storage
        .put_bytes(
            &path,
            serde_json::to_vec(&plan).unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        writer
            .garbage_collect_phase2_update_manifest(&gc, &prepared)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert_eq!(reader.oldest_timestamp().await.unwrap(), pos(1));
    assert_eq!(replay(&storage, 1).await, [1, 42]);
}

#[tokio::test]
async fn stale_collector_cannot_block_gc_after_two_retirements() -> Result<(), Error> {
    let store = crate::support::store();
    let storage = Storage::new(store.clone());
    let current = s3wal::open(store.clone(), PREFIX).await?;
    let gc = Default::default();
    for i in 1..=4 {
        current.append(vec![i]).await?;
    }
    let stale = s3wal::open(store.clone(), PREFIX).await?;
    let reader = current.reader(Default::default()).await?;
    let mut previous_clear = None;
    for offset in [2, 3] {
        reader
            .update_intrinsic_cursor(pos(offset), offset, "reader", false)
            .await?;
        current.garbage_collect(&gc, None).await?;
        assert_eq!(reader.oldest_timestamp().await?, pos(offset));
        let clear = storage.get(&s3wal::Garbage::path(PREFIX)).await.unwrap();
        // Content-based ETags must also distinguish these two empty plans.
        assert_ne!(previous_clear.as_ref(), Some(&clear));
        previous_clear = Some(clear);
    }
    stale.garbage_collect(&gc, None).await?;
    assert_eq!(reader.oldest_timestamp().await?, pos(3));
    let fresh = s3wal::open(store, PREFIX).await?;
    reader
        .update_intrinsic_cursor(pos(5), 5, "reader", false)
        .await?;
    fresh.garbage_collect(&gc, None).await?;
    assert_eq!(reader.oldest_timestamp().await?, pos(5));
    Ok(())
}

#[tokio::test]
async fn delayed_phase_two_cannot_publish_a_successor_plan() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let gc = Default::default();
    let peer = seed(&storage, 8).await;
    let delayed = open(&storage, "delayed").await;
    let original = delayed
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(2)))
        .await?
        .unwrap();
    assert_eq!(original.first_to_keep(), pos(2));
    peer.garbage_collect(&gc, None).await?;
    let next = peer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(5)))
        .await?
        .unwrap();
    assert!(matches!(
        delayed
            .garbage_collect_phase2_update_manifest(&gc, &original)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert_eq!(replay(&storage, 2).await, [2, 3, 4, 5, 6, 7, 8]);
    peer.garbage_collect_phase2_update_manifest(&gc, &next)
        .await?;
    peer.garbage_collect_phase3_delete_garbage(&gc, &next)
        .await?;
    assert_eq!(replay(&storage, 5).await, [5, 6, 7, 8]);
    Ok(())
}

#[tokio::test]
async fn rollover_between_preparation_and_publication_requires_replanning() -> Result<(), Error> {
    let storage = Arc::new(crate::support::storage());
    let writer = seed(&storage, 5).await;
    let collector = open(&storage, "collector").await;
    let gc = Default::default();
    let cutoff = Some(pos(4));
    let prepared = collector
        .garbage_collect_phase1_compute_garbage(&gc, cutoff)
        .await?
        .unwrap();
    // Two leaves become one parent after the deletion list has been saved.
    writer.append(vec![6]).await?;
    assert!(matches!(
        collector
            .garbage_collect_phase2_update_manifest(&gc, &prepared)
            .await,
        Err(Error::GarbageCollectionPrecondition(_))
    ));
    assert_eq!(replay(&storage, 1).await, [1, 2, 3, 4, 5, 6]);
    collector.garbage_collect(&gc, cutoff).await?;
    assert_eq!(replay(&storage, 4).await, [4, 5, 6]);
    Ok(())
}
