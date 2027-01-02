use crate::support;

use std::sync::Arc;

use s3wal::low_level::{
    create_s3_factories, upload_fragment, FragmentSeqNo, LogReaderOptions, LogWriter,
    LogWriterOptions, ManifestManagerFactory, ManifestPublisher,
};
use s3wal::testing::now_micros;
use s3wal::{Error, LogPosition};

#[tokio::test]
async fn test_07_open_or_initialize_recovers_orphan() {
    // open_or_initialize must handle the "no manifest, but one orphan fragment exists" state.
    // The first post-init open repairs the orphan and returns LogContentionRetry; the helper must
    // continue through that transition instead of surfacing the retry.
    let storage = Arc::new(support::storage());
    let prefix = "test_07_open_or_initialize_recovers_orphan";
    let writer = "test writer";

    let position = LogPosition::from_offset(1);
    upload_fragment(
        &storage,
        prefix,
        FragmentSeqNo::from_u64(1),
        position,
        vec![vec![42, 43, 44, 45]],
        None,
        now_micros(),
    )
    .await
    .unwrap();

    let options = LogWriterOptions::default();
    let (fragment_factory, manifest_factory) = create_s3_factories(
        options.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        prefix.to_string(),
        writer.to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let log =
        LogWriter::open_or_initialize(options, writer, fragment_factory, manifest_factory, None)
            .await
            .expect("open_or_initialize should recover a single orphan fragment");

    let next_position = log.append(vec![81, 82, 83, 84]).await.unwrap();
    assert_eq!(LogPosition::from_offset(2), next_position);
}

fn refreshing_factory(
    storage: Arc<s3wal::low_level::Storage>,
    prefix: &str,
    writer: &str,
) -> s3wal::low_level::S3ManifestManagerFactory {
    s3wal::low_level::S3ManifestManagerFactory {
        write: {
            let mut options = LogWriterOptions::default();
            options.test_refresh(true);
            options
        },
        read: Default::default(),
        storage,
        prefix: prefix.into(),
        writer: writer.into(),
        mark_dirty: Arc::new(()),
        snapshot_cache: Arc::new(()),
    }
}

#[tokio::test]
async fn stale_recovery_adopts_both_cursors_and_rechecks_the_new_slot() {
    let store = support::store();
    let prefix = "refresh-race";
    let writer = crate::handles::open_or_initialize(store.clone(), prefix, "winner")
        .await
        .unwrap();
    let storage = Arc::new(s3wal::low_level::Storage::new(store));
    let factory = refreshing_factory(storage.clone(), prefix, "recovering");
    let mut stale = factory.open_publisher().await.unwrap();
    let mut also_stale = factory.open_publisher().await.unwrap();
    writer.append_many(vec![vec![1], vec![2]]).await.unwrap();
    let winner = writer.manifest_and_witness().await.unwrap();
    writer.close().await.unwrap();

    // The first fragment is already published. Its two records advance
    // the position by two, but the fragment sequence by only one.
    stale.recover().await.unwrap();
    assert_eq!(stale.latest(), winner);
    let next = (FragmentSeqNo::from_u64(2), LogPosition::from_offset(3));
    assert_eq!(stale.assign_timestamp(1), Some(next));

    // An orphan immediately after the winner must still be recovered.
    upload_fragment(
        &storage,
        prefix,
        next.0,
        next.1,
        vec![vec![3]],
        None,
        now_micros(),
    )
    .await
    .unwrap();
    assert!(matches!(
        also_stale.recover().await,
        Err(Error::LogContentionRetry)
    ));
    let latest = factory.open_publisher().await.unwrap().latest();
    assert_eq!(latest.manifest.next_position(), LogPosition::from_offset(4));
    assert_eq!(latest.manifest.writer, "recovering");
}

async fn manager_with_orphan(
    factory: &s3wal::low_level::S3ManifestManagerFactory,
) -> s3wal::low_level::ManifestManager {
    factory
        .init_manifest(&s3wal::low_level::Manifest::new_empty("init"))
        .await
        .unwrap();
    let manager = factory.open_publisher().await.unwrap();
    upload_fragment(
        &factory.storage,
        &factory.prefix,
        FragmentSeqNo::from_u64(1),
        LogPosition::from_offset(1),
        vec![vec![1]],
        None,
        now_micros(),
    )
    .await
    .unwrap();
    manager
}

#[tokio::test]
async fn recovery_keeps_the_conditional_write_after_refresh() {
    // Let a competing recovery win between the refresh and the manifest PUT.
    struct Race(s3wal::low_level::S3ManifestManagerFactory);
    #[async_trait::async_trait]
    impl s3wal::low_level::MarkDirty for Race {
        async fn mark_dirty(&self, _: LogPosition, _: usize) -> Result<(), Error> {
            let mut other = self.0.open_publisher().await?;
            assert!(matches!(
                other.recover().await,
                Err(Error::LogContentionRetry)
            ));
            Ok(())
        }
    }

    let mut factory =
        refreshing_factory(Arc::new(support::storage()), "refresh-before-put", "winner");
    factory.mark_dirty = Arc::new(Race(factory.clone()));
    factory.writer = "loser".into();
    let mut manager = manager_with_orphan(&factory).await;
    assert!(matches!(
        manager.recover().await,
        Err(Error::LogContentionRetry)
    ));
    let latest = factory.open_publisher().await.unwrap().latest();
    assert_eq!(latest.manifest.writer, "winner");
    assert_eq!(latest.manifest.next_position(), LogPosition::from_offset(2));
}

#[tokio::test]
async fn missing_manifest_during_refresh_prevents_publication() {
    let storage = Arc::new(s3wal::low_level::Storage::in_memory());
    let prefix = "refresh-missing";
    let factory = refreshing_factory(storage.clone(), prefix, "recovering");
    let mut manager = manager_with_orphan(&factory).await;
    storage
        .delete(&format!("{prefix}/manifest/MANIFEST"))
        .await
        .unwrap();
    assert!(matches!(
        manager.recover().await,
        Err(Error::UninitializedLog)
    ));
}
