use crate::support;

use std::sync::Arc;

use s3wal::low_level::storage::PutOptions;

use s3wal::low_level::{
    create_s3_factories, LogReaderOptions, LogWriter, LogWriterOptions, ManifestManager,
    SnapshotOptions, ThrottleOptions,
};
use s3wal::Error;

#[tokio::test]
async fn test_97_destroy_wedge() {
    let storage = Arc::new(support::storage());
    const PREFIX: &str = "test_97_destroy";
    const WRITER: &str = "test_97_destroy writer";
    let options = LogWriterOptions::default().test_snapshots(SnapshotOptions {
        snapshot_rollover_threshold: 2,
        fragment_rollover_threshold: 2,
    });
    let (fragment_factory, manifest_factory) = create_s3_factories(
        options.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        PREFIX.to_string(),
        WRITER.to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let log = LogWriter::open_or_initialize(
        options.clone(),
        WRITER,
        fragment_factory,
        manifest_factory,
        None,
    )
    .await
    .unwrap();

    for i in 0..100 {
        let mut messages = Vec::with_capacity(1000);
        for j in 0..10 {
            messages.push(Vec::from(format!("key:i={},j={}", i, j)));
        }
        log.append_many(messages).await.unwrap();
    }

    storage
        .put_bytes(
            &format!("{}/log/foo", PREFIX),
            Vec::from("CONTENT".to_string()),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let manifest_manager = ManifestManager::new(
        ThrottleOptions::default(),
        options.test_snapshot_options(),
        Arc::clone(&storage),
        PREFIX.to_string(),
        WRITER.to_string(),
        Arc::new(()),
        Arc::new(()),
    )
    .await
    .unwrap();

    assert!(matches!(
        s3wal::low_level::destroy(&manifest_manager)
            .await
            .unwrap_err(),
        Error::GarbageCollection(_)
    ));
}
