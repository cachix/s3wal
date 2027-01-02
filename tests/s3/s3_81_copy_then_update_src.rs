use crate::support;

use std::sync::Arc;

use s3wal::low_level::{
    create_s3_factories, FragmentManagerFactory, LogReader, LogReaderOptions, LogWriter,
    LogWriterOptions, ManifestManagerFactory, S3ManifestManagerFactory, SnapshotOptions,
};
use s3wal::LogPosition;

#[tokio::test]
async fn test_81_copy_then_update_src() {
    // Appending to a log that has failed to write its manifest fails with log contention.
    // Subsequent writes will repair the log and continue to make progress.
    let storage = Arc::new(support::storage());
    let prefix = "test_80_copy_source";
    let writer = "load and scrub writer";
    let init_manifest_factory = S3ManifestManagerFactory {
        write: LogWriterOptions::default(),
        read: LogReaderOptions::default(),
        storage: Arc::clone(&storage),
        prefix: prefix.to_string(),
        writer: "init".to_string(),
        mark_dirty: Arc::new(()),
        snapshot_cache: Arc::new(()),
    };
    init_manifest_factory
        .init_manifest(&s3wal::low_level::Manifest::new_empty("init"))
        .await
        .unwrap();
    let options = LogWriterOptions::default().test_snapshots(SnapshotOptions {
        snapshot_rollover_threshold: 2,
        fragment_rollover_threshold: 2,
    });
    let (fragment_factory, manifest_factory) = create_s3_factories(
        options.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        prefix.to_string(),
        writer.to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let log = LogWriter::open(options, writer, fragment_factory, manifest_factory, None)
        .await
        .unwrap();
    for i in 0..100 {
        let mut batch = Vec::with_capacity(100);
        for j in 0..10 {
            batch.push(Vec::from(format!("key:i={},j={}", i, j)));
        }
        log.append_many(batch).await.unwrap();
    }
    let reader = LogReader::open_classic(
        LogReaderOptions::default(),
        Arc::clone(&storage),
        prefix.to_string(),
    )
    .await
    .unwrap();
    let scrubbed_source = reader
        .scrub(s3wal::low_level::Limits::default())
        .await
        .unwrap();
    let target_prefix = "test_80_copy_target";
    let (target_fragment_factory, target_manifest_factory) = create_s3_factories(
        LogWriterOptions::default(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        target_prefix.to_string(),
        "copy".to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let target_fragment_publisher = target_fragment_factory
        .make_publisher()
        .await
        .expect("make_publisher should succeed");
    s3wal::low_level::copy(
        &reader,
        LogPosition::default(),
        &target_fragment_publisher,
        target_manifest_factory,
        None,
    )
    .await
    .unwrap();
    // Scrub the copy.
    let copied = LogReader::open_classic(
        LogReaderOptions::default(),
        Arc::clone(&storage),
        target_prefix.to_string(),
    )
    .await
    .unwrap();
    let scrubbed_target = copied
        .scrub(s3wal::low_level::Limits::default())
        .await
        .unwrap();
    assert_eq!(
        scrubbed_source.calculated_setsum,
        scrubbed_target.calculated_setsum,
    );
    // Append to the old log
    log.append_many(vec![Vec::from("late-arrival".to_string())])
        .await
        .unwrap();
    // Scrub the new old log.
    let scrubbed_source2 = reader
        .scrub(s3wal::low_level::Limits::default())
        .await
        .unwrap();
    assert_ne!(
        scrubbed_source.calculated_setsum,
        scrubbed_source2.calculated_setsum
    );
    // Scrub the new log.
    let scrubbed_target2 = copied
        .scrub(s3wal::low_level::Limits::default())
        .await
        .unwrap();
    assert_eq!(
        scrubbed_target.calculated_setsum,
        scrubbed_target2.calculated_setsum
    );
}
