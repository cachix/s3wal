use crate::support;

use std::sync::Arc;

use s3wal::low_level::{
    create_s3_factories, GarbageCollectionOptions, LogReaderOptions, LogWriter, LogWriterOptions,
    SnapshotOptions,
};
use s3wal::{Cursor, CursorName, CursorStore, CursorStoreOptions, Error, LogPosition};

/// GC fails with NoSuchCursor when no cursors exist, but succeeds when only the intrinsic cursor
/// (compaction cursor) is present.
#[tokio::test]
async fn test_91_gc_with_only_intrinsic_cursor() {
    let storage = Arc::new(support::storage());
    const PREFIX: &str = "test_91_gc_only_intrinsic";
    const WRITER: &str = "test_91_gc_only_intrinsic writer";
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
    let log =
        LogWriter::open_or_initialize(options, WRITER, fragment_factory, manifest_factory, None)
            .await
            .unwrap();

    // Write some data.
    for i in 0..20 {
        let messages: Vec<Vec<u8>> = (0..10)
            .map(|j| Vec::from(format!("key:i={i},j={j}")))
            .collect();
        log.append_many(messages).await.unwrap();
    }

    // GC should fail: no cursors at all.
    let res = log
        .garbage_collect(&GarbageCollectionOptions::default(), None)
        .await;
    assert!(
        matches!(res, Err(Error::NoSuchCursor(_))),
        "GC should fail without any cursor: {res:?}"
    );

    // Set the intrinsic cursor (compaction) at offset 100, which is well past the start.
    let cursors = CursorStore::new(
        CursorStoreOptions::default(),
        Arc::clone(&storage),
        PREFIX.to_string(),
        WRITER.to_string(),
    );
    cursors
        .init(
            &CursorName::new("compaction").unwrap(),
            Cursor {
                position: LogPosition::from_offset(100),
                epoch_us: 100,
                writer: WRITER.to_string(),
            },
        )
        .await
        .unwrap();

    // GC should now succeed because the intrinsic cursor is present.
    log.garbage_collect(&GarbageCollectionOptions::default(), None)
        .await
        .unwrap();

    println!("test_91_gc_with_only_intrinsic_cursor: passed");
}

/// When both a regular cursor and an intrinsic cursor exist, GC cutoff is the min of both.
/// If the intrinsic cursor is lower, it constrains GC.
#[tokio::test]
async fn test_91_gc_cutoff_prefers_lower_intrinsic_cursor() {
    let storage = Arc::new(support::storage());
    const PREFIX: &str = "test_91_gc_cutoff_intrinsic_lower";
    const WRITER: &str = "test_91_gc_cutoff_intrinsic_lower writer";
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
    let log =
        LogWriter::open_or_initialize(options, WRITER, fragment_factory, manifest_factory, None)
            .await
            .unwrap();

    // Write enough data to have something to GC.
    let mut last_position = LogPosition::default();
    for i in 0..50 {
        let messages: Vec<Vec<u8>> = (0..10)
            .map(|j| Vec::from(format!("key:i={i},j={j}")))
            .collect();
        last_position = log.append_many(messages).await.unwrap();
    }

    let cursors = CursorStore::new(
        CursorStoreOptions::default(),
        Arc::clone(&storage),
        PREFIX.to_string(),
        WRITER.to_string(),
    );

    // Regular cursor far ahead (at the end).
    cursors
        .init(
            &CursorName::new("reader_cursor").unwrap(),
            Cursor {
                position: last_position,
                epoch_us: last_position.offset(),
                writer: WRITER.to_string(),
            },
        )
        .await
        .unwrap();

    // Intrinsic cursor at a low position.
    cursors
        .init(
            &CursorName::new("compaction").unwrap(),
            Cursor {
                position: LogPosition::from_offset(50),
                epoch_us: 50,
                writer: WRITER.to_string(),
            },
        )
        .await
        .unwrap();

    // GC should succeed. It picks the min of reader_cursor (high) and compaction (50).
    log.garbage_collect(&GarbageCollectionOptions::default(), None)
        .await
        .unwrap();

    // After GC, verify the log is still readable from offset 50.
    let reader = log.reader(LogReaderOptions::default()).await.unwrap();
    let oldest = reader.oldest_position().await.unwrap();
    assert!(
        oldest.offset() <= 50,
        "oldest timestamp ({}) should be at or below the intrinsic cursor (50)",
        oldest.offset()
    );

    println!("test_91_gc_cutoff_prefers_lower_intrinsic_cursor: passed");
}

/// Test that update_intrinsic_cursor through LogReader works end-to-end on S3.
#[tokio::test]
async fn test_91_log_reader_update_intrinsic_cursor() {
    let storage = Arc::new(support::storage());
    const PREFIX: &str = "test_91_reader_update";
    const WRITER: &str = "test_91_reader_update writer";
    let options = LogWriterOptions::default();
    let (fragment_factory, manifest_factory) = create_s3_factories(
        options.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        PREFIX.to_string(),
        WRITER.to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let log =
        LogWriter::open_or_initialize(options, WRITER, fragment_factory, manifest_factory, None)
            .await
            .unwrap();

    // Write some data so the log is not empty.
    log.append_many(vec![b"hello".to_vec()]).await.unwrap();

    let reader = log.reader(LogReaderOptions::default()).await.unwrap();

    // First update: initializes the cursor.
    let witness = reader
        .update_intrinsic_cursor(LogPosition::from_offset(10), 1000, WRITER, false)
        .await
        .unwrap()
        .expect("first update should initialize the cursor");
    assert_eq!(witness.cursor().position, LogPosition::from_offset(10));

    // Forward update.
    let witness = reader
        .update_intrinsic_cursor(LogPosition::from_offset(20), 2000, WRITER, false)
        .await
        .unwrap()
        .expect("forward update should succeed");
    assert_eq!(witness.cursor().position, LogPosition::from_offset(20));

    // Rollback guard: going backward without allow_rollback returns None.
    let result = reader
        .update_intrinsic_cursor(LogPosition::from_offset(5), 3000, WRITER, false)
        .await
        .unwrap();
    assert!(
        result.is_none(),
        "backward update should be blocked without allow_rollback"
    );

    // With allow_rollback: going backward succeeds.
    let witness = reader
        .update_intrinsic_cursor(LogPosition::from_offset(5), 4000, WRITER, true)
        .await
        .unwrap()
        .expect("backward update should succeed with allow_rollback");
    assert_eq!(witness.cursor().position, LogPosition::from_offset(5));

    println!("test_91_log_reader_update_intrinsic_cursor: passed");
}

#[tokio::test]
async fn intrinsic_cursor_at_zero_protects_the_first_bootstrapped_record() -> Result<(), Error> {
    use futures::TryStreamExt;
    let store = support::store();
    let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
    let (fragments, manifests) = create_s3_factories(
        Default::default(),
        Default::default(),
        storage.clone(),
        "zero".into(),
        "bootstrap".into(),
        Arc::new(()),
        Arc::new(()),
    );
    LogWriter::bootstrap(
        &Default::default(),
        "bootstrap",
        (),
        fragments,
        manifests,
        LogPosition::MIN,
        vec![vec![42]],
        None,
    )
    .await?;
    let log = crate::handles::open(store, "zero").await?;
    let reader = log.reader(Default::default()).await.unwrap();
    let first = LogPosition::MIN;
    let next = first + 1u64;
    let saved = reader
        .update_intrinsic_cursor(first, 1, "slow", false)
        .await?;
    assert_eq!(saved.unwrap().cursor().position, first);

    let cursors = CursorStore::new(Default::default(), storage, "zero".into(), "fast".into());
    cursors
        .init(
            &CursorName::new("fast").unwrap(),
            Cursor {
                position: next,
                ..Default::default()
            },
        )
        .await?;
    log.garbage_collect(&Default::default(), None).await?;
    assert_eq!(
        reader.replay_from(first).try_next().await?.unwrap().data,
        [42]
    );

    // Once a cursor exists, going back to zero still requires permission.
    assert!(reader
        .update_intrinsic_cursor(next, 2, "slow", false)
        .await?
        .is_some());
    assert!(reader
        .update_intrinsic_cursor(first, 3, "slow", false)
        .await?
        .is_none());
    log.garbage_collect(&Default::default(), None).await?;
    assert_eq!(reader.oldest_position().await?, next);
    Ok(())
}
