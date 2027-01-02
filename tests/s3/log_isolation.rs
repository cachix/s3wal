use std::sync::Arc;

use crate::handles::{open, open_reader};
use futures::TryStreamExt;
use s3wal::low_level::{
    create_s3_factories, destroy, FragmentManagerFactory, GarbageCollector, Limits, LogReader,
    LogWriter, ManifestManagerFactory, S3FragmentManagerFactory, S3ManifestManagerFactory, Storage,
};
use s3wal::{object_store::ObjectStore, Error, LogPosition};

use crate::support;

fn factories(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
    create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(Storage::new(store.clone())),
        prefix.into(),
        "test".into(),
        Arc::new(()),
        Arc::new(()),
    )
}

async fn seed(store: &Arc<dyn ObjectStore>, prefix: &str, data: u8) {
    let log = open(store.clone(), prefix).await.unwrap();
    log.append(vec![data]).await.unwrap();
    log.close().await.unwrap();
}

async fn assert_record(store: &Arc<dyn ObjectStore>, prefix: &str, data: u8) {
    let reader = open_reader(store.clone(), prefix).await.unwrap();
    let mut records = reader.replay_from(LogPosition::from_offset(1));
    assert_eq!(records.try_next().await.unwrap().unwrap().data, [data]);
    assert!(records.try_next().await.unwrap().is_none());
    reader.scrub(Limits::UNLIMITED).await.unwrap();
}

#[tokio::test]
async fn reject_mixed_targets_before_initialization_recovery_or_collection() {
    let store = support::store();
    seed(&store, "live", 7).await;
    for (other, prefix) in [(store.clone(), "other"), (support::store(), "live")] {
        let fragments = || factories(&store, "live").0;
        let manifests = || factories(&other, prefix).1;
        assert!(matches!(
            LogWriter::open_or_initialize(
                Default::default(),
                "test",
                fragments(),
                manifests(),
                None
            )
            .await,
            Err(Error::MismatchedLogTarget)
        ));
        assert!(matches!(
            open_reader(other.clone(), prefix).await,
            Err(Error::UninitializedLog)
        ));

        // This manifest would authorize sweeping the live log's first fragment.
        let retired = open(other.clone(), prefix).await.unwrap();
        let pos = retired.append(vec![8]).await.unwrap();
        let reader = retired.reader(Default::default()).await.unwrap();
        reader
            .update_intrinsic_cursor(pos + 1u64, 1, "test", false)
            .await
            .unwrap()
            .unwrap();
        retired
            .garbage_collect(&Default::default(), None)
            .await
            .unwrap();
        retired.close().await.unwrap();
        assert!(matches!(
            LogWriter::open(Default::default(), "test", fragments(), manifests(), None).await,
            Err(Error::MismatchedLogTarget)
        ));
        assert!(matches!(
            GarbageCollector::open(Default::default(), fragments(), manifests()).await,
            Err(Error::MismatchedLogTarget)
        ));

        let publisher = manifests().open_publisher().await.unwrap();
        destroy(&publisher).await.unwrap();
        assert!(matches!(
            open_reader(other.clone(), prefix).await,
            Err(Error::UninitializedLog)
        ));
        assert_record(&store, "live", 7).await;
    }
}

#[tokio::test]
async fn separate_storage_handles_for_the_same_store_and_prefix_are_valid() {
    let store = support::store();
    let (fragments, _) = factories(&store, "same");
    let (_, manifests) = factories(&store, "same");
    let log = LogWriter::open_or_initialize(Default::default(), "test", fragments, manifests, None)
        .await
        .unwrap();
    let first = log.append(vec![42]).await.unwrap();
    let reader = log.reader(Default::default()).await.unwrap();
    let record = reader.replay_from(first).try_next().await.unwrap().unwrap();
    assert_eq!(record.data, [42]);
    reader
        .update_intrinsic_cursor(record.checkpoint(), 1, "test", false)
        .await
        .unwrap()
        .unwrap();
    log.close().await.unwrap();
    assert_record(&store, "same", 42).await;
    let reopened = open_reader(store, "same").await.unwrap();
    assert_eq!(
        reopened.load_intrinsic_cursor().await.unwrap(),
        Some(record.checkpoint())
    );
}

#[tokio::test]
async fn empty_imports_also_check_the_target() {
    let store = support::store();
    let source = open(store.clone(), "source").await.unwrap();
    let reader = source.reader(Default::default()).await.unwrap();
    let (fragments, _) = factories(&store, "a");
    let (_, manifests) = factories(&store, "b");
    let publisher = fragments.make_publisher().await.unwrap();
    let start = LogPosition::from_offset(1);
    assert!(matches!(
        s3wal::low_level::copy(&reader, start, &publisher, manifests.clone(), None).await,
        Err(Error::MismatchedLogTarget)
    ));
    assert!(matches!(
        LogWriter::bootstrap(
            &Default::default(),
            "test",
            (),
            fragments,
            manifests,
            start,
            vec![],
            None
        )
        .await,
        Err(Error::MismatchedLogTarget)
    ));
    assert!(matches!(
        open_reader(store, "b").await,
        Err(Error::UninitializedLog)
    ));
}

#[tokio::test]
async fn destroy_rejects_nested_logs_before_deleting_either_log() {
    let store = support::store();
    let child = "tenant/log/child";
    seed(&store, "tenant", 1).await;
    seed(&store, child, 2).await;
    let parent = factories(&store, "tenant")
        .1
        .open_publisher()
        .await
        .unwrap();
    assert!(matches!(
        destroy(&parent).await,
        Err(Error::GarbageCollection(_))
    ));
    assert_record(&store, "tenant", 1).await;
    assert_record(&store, child, 2).await;

    let nested = factories(&store, child).1.open_publisher().await.unwrap();
    destroy(&nested).await.unwrap();
    assert_record(&store, "tenant", 1).await;
    destroy(&parent).await.unwrap();
    assert!(Storage::new(store)
        .list_prefix("tenant")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn destroy_rejects_a_fragment_basename_in_the_wrong_bucket() {
    let store = support::store();
    seed(&store, "tenant", 1).await;
    let storage = Storage::new(store.clone());
    let foreign = "tenant/log/Bucket=0000000000001000/FragmentSeqNo=0000000000000001.s3wal";
    storage
        .put_bytes(foreign, vec![2], Default::default())
        .await
        .unwrap();
    let publisher = factories(&store, "tenant")
        .1
        .open_publisher()
        .await
        .unwrap();
    assert!(matches!(
        destroy(&publisher).await,
        Err(Error::GarbageCollection(_))
    ));
    assert_eq!(storage.get(foreign).await.unwrap().as_slice(), [2]);
    assert_record(&store, "tenant", 1).await;
}

#[tokio::test]
async fn reject_mixed_readers_before_they_can_advance_another_logs_cursor() {
    let store = support::store();
    seed(&store, "live", 7).await;
    for (other, prefix) in [(store.clone(), "other"), (support::store(), "live")] {
        seed(&other, prefix, 8).await;
        let fragments = factories(&store, "live").0.make_consumer().await.unwrap();
        let manifests = factories(&other, prefix).1.make_consumer().await.unwrap();
        assert!(matches!(
            LogReader::new(Default::default(), fragments, manifests),
            Err(Error::MismatchedLogTarget)
        ));

        let log = open(other.clone(), prefix).await.unwrap();
        assert!(matches!(
            log.garbage_collect(&Default::default(), None).await,
            Err(Error::NoSuchCursor(_))
        ));
        log.close().await.unwrap();
        assert_record(&other, prefix, 8).await;
        assert_record(&store, "live", 7).await;
    }
}

#[tokio::test]
async fn missing_copy_source_leaves_the_destination_available_for_retry() {
    let store = support::store();
    seed(&store, "source", 42).await;
    let reader = open_reader(store.clone(), "source").await.unwrap();
    let storage = Storage::new(store.clone());
    let path = "source/manifest/MANIFEST";
    let saved = storage.get(path).await.unwrap();
    storage.delete(path).await.unwrap();

    let (fragments, manifests) = factories(&store, "destination");
    let publisher = fragments.make_publisher().await.unwrap();
    let start = LogPosition::from_offset(1);
    assert!(matches!(
        s3wal::low_level::copy(&reader, start, &publisher, manifests.clone(), None).await,
        Err(Error::UninitializedLog)
    ));
    assert!(storage.list_prefix("destination").await.unwrap().is_empty());

    storage
        .put_bytes(path, saved.as_ref().clone(), Default::default())
        .await
        .unwrap();
    s3wal::low_level::copy(&reader, start, &publisher, manifests, None)
        .await
        .unwrap();
    assert_record(&store, "destination", 42).await;
}

#[tokio::test]
async fn destroy_recognizes_only_canonical_batch_receipt_paths() {
    let store = support::store();
    let storage = Storage::new(store.clone());
    let writer = open(store.clone(), "tenant").await.unwrap();
    let batch = (0..128).map(|i| (i.to_string(), vec![23])).collect();
    writer.append_keyed(batch).await.unwrap();
    writer.close().await.unwrap();
    let prefix = "tenant/idempotency/groups";
    let paths = storage.list_prefix(prefix).await.unwrap();
    assert_eq!(paths.len(), 1);
    let foreign = format!("{prefix}/{}", "A".repeat(32));
    storage
        .put_bytes(&foreign, vec![1], Default::default())
        .await
        .unwrap();
    let publisher = factories(&store, "tenant")
        .1
        .open_publisher()
        .await
        .unwrap();
    assert!(matches!(
        destroy(&publisher).await,
        Err(Error::GarbageCollection(_))
    ));
    assert!(storage.get(&paths[0]).await.is_ok());
    storage.delete(&foreign).await.unwrap();
    destroy(&publisher).await.unwrap();
    assert!(storage.list_prefix("tenant").await.unwrap().is_empty());
}
