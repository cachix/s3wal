use std::sync::Arc;

use futures::TryStreamExt;
use s3wal::{
    builder, object_store::memory::InMemory, open, open_reader, Cursor, CursorName, Error,
    LogPosition, Profile, Reader, RecordStream, StorageFormat, Writer,
};

#[tokio::test]
async fn existing_only_and_read_only_leave_a_missing_prefix_empty() -> Result<(), Error> {
    let store = Arc::new(InMemory::new());
    let config = builder(store.clone(), "orders")
        .profile(Profile::MultiWriter)
        .writer_id("ingest");
    assert!(matches!(
        config.clone().open_existing().await,
        Err(Error::UninitializedLog)
    ));
    assert!(matches!(
        open_reader(store.clone(), "orders").await,
        Err(Error::UninitializedLog)
    ));
    let writer: Writer = config.clone().open().await?;
    let reader: Reader = open_reader(store.clone(), "orders").await?;
    let info = reader.info().await?;
    assert_eq!(info.storage_format, StorageFormat::V6);
    let first = info.oldest_position;
    assert_eq!(first, LogPosition::from_offset(1));
    assert_eq!(info.next_position, first);

    let mut tail: RecordStream = writer.reader().tail().await?;
    assert_eq!(writer.append(vec![1]).await?, first);
    writer.close().await?;
    let checkpoint = tail.try_next().await?.unwrap().checkpoint();
    assert_eq!(reader.next_position().await?, checkpoint);

    let reopened = config.open_existing().await?;
    assert_eq!(reopened.append_once("paid", vec![2]).await?, checkpoint);
    reopened.flush().await?;
    let mut replay = reader.replay_from(checkpoint);
    drop(reader);
    assert_eq!(replay.try_next().await?.unwrap().data, [2]);
    assert!(replay.try_next().await?.is_none());
    reopened.close().await
}

#[tokio::test]
async fn named_cursor_bounds_both_collection_workflows() -> Result<(), Error> {
    let store = Arc::new(InMemory::new());
    let writer = builder(store.clone(), "orders")
        .writer_id("worker")
        .open()
        .await?;
    let first = writer.append_once("paid", vec![1]).await?;
    let second = writer.append(vec![2]).await?;
    let third = writer.append_many(vec![vec![3], vec![4]]).await?;
    let cursors = writer.cursors();
    let name = CursorName::new("index").unwrap();
    let witness = cursors.init(&name, Cursor::at(second)).await?;
    assert_eq!(witness.cursor().writer, "worker");
    let names = writer.cursors().list().await?;
    assert_eq!(names, std::slice::from_ref(&name));
    let other = open(store, "another_log").await?;
    assert!(other.cursors().load(&name).await?.is_none());

    assert!(writer.prepare_collection(Some(first)).await?.is_none());
    let plan = writer.prepare_collection(None).await?.unwrap();
    assert_eq!(plan.first_to_keep(), second);
    writer.publish_collection(&plan).await?;
    writer.finish_collection(&plan).await?;
    let reader = writer.reader();
    assert_eq!(reader.oldest_position().await?, second);
    assert_eq!(writer.append_once("paid", vec![1]).await?, first);

    let advanced = cursors.save(&name, &Cursor::at(third), &witness).await?;
    writer.garbage_collect().await?;
    assert_eq!(reader.oldest_position().await?, third);
    cursors.remove(&name, &advanced).await?;
    assert!(cursors.load(&name).await?.is_none());
    other.close().await?;
    writer.close().await
}

#[tokio::test(flavor = "current_thread")]
async fn close_and_shutdown_drain_a_cancelled_queued_append() -> Result<(), Error> {
    for consume in [true, false] {
        let log = builder(Arc::new(InMemory::new()), "orders")
            .profile(Profile::Throughput)
            .open()
            .await?;
        let reader = log.reader();
        // Yield after admission, before the background flusher gets a turn.
        let mut append = Box::pin(log.append(vec![42]));
        assert!(futures::poll!(&mut append).is_pending());
        drop(append);

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            if consume {
                log.close().await
            } else {
                log.shutdown().await
            }
        })
        .await
        .expect("writer did not drain")?;
        let records = reader
            .replay_from(LogPosition::from_offset(1))
            .map_ok(|record| record.data)
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(records, [vec![42]]);
    }
    Ok(())
}

#[tokio::test]
async fn replacing_a_cursor_invalidates_an_unsafe_collection_plan() -> Result<(), Error> {
    for profile in [Profile::Latency, Profile::Throughput, Profile::MultiWriter] {
        let config = builder(Arc::new(InMemory::new()), "orders").profile(profile);
        let writer = config.clone().open().await?;
        let first = writer.append_once("paid", vec![1]).await?;
        let second = writer.append(vec![2]).await?;
        let third = writer.append(vec![3]).await?;
        let name = CursorName::new("index").unwrap();
        let original = writer.cursors().init(&name, Cursor::at(third)).await?;
        let plan = writer.prepare_collection(None).await?.unwrap();
        assert_eq!(plan.first_to_keep(), third);

        // A replacement consumer needs to replay one more record.
        let peer = config.clone().open_existing().await?;
        let cursors = peer.cursors();
        cursors.remove(&name, &original).await?;
        let replacement = cursors.init(&name, Cursor::at(second)).await?;
        assert!(matches!(
            writer.cursors().remove(&name, &original).await,
            Err(Error::StorageError(e)) if matches!(&*e, object_store::Error::Precondition { .. })
        ));
        assert!(matches!(
            writer.publish_collection(&plan).await,
            Err(Error::GarbageCollectionPrecondition(_))
        ));
        assert_eq!(writer.reader().oldest_position().await?, first);
        writer.close().await?;

        peer.garbage_collect().await?;
        peer.close().await?;
        let audit = config.open_existing().await?;
        assert_eq!(audit.cursors().load(&name).await?, Some(replacement));
        assert_eq!(audit.reader().oldest_position().await?, second);
        assert_eq!(audit.append_once("paid", vec![1]).await?, first);
        let retained = audit
            .replay_from(second)
            .map_ok(|record| record.data)
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(retained, [vec![2], vec![3]]);
        audit.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_close_releases_background_tasks_and_store_handles() -> Result<(), Error> {
    let runtime = tokio::runtime::Handle::current().metrics();
    let baseline = runtime.num_alive_tasks();
    for profile in [Profile::Latency, Profile::Throughput, Profile::MultiWriter] {
        let store = Arc::new(InMemory::new());
        let config = builder(store.clone(), "orders").profile(profile);
        let owners = Arc::strong_count(&store);
        let name = CursorName::new("index").unwrap();
        for round in 0..8 {
            let writer = config.clone().open().await?;
            let key = format!("order-{round}");
            let (ordinary, keyed) = tokio::try_join!(
                writer.append(vec![round]),
                writer.append_once(&key, vec![round])
            )?;
            assert_ne!(ordinary, keyed);
            let end = writer.reader().next_position().await?;
            let cursor = writer.cursors().init(&name, Cursor::at(end)).await?;
            writer.garbage_collect().await?;
            writer.compact_receipts().await?;
            assert_eq!(writer.append_once(&key, vec![round]).await?, keyed);
            writer.cursors().remove(&name, &cursor).await?;
            writer.close().await?;

            // Give detached tasks a chance to exit on this isolated runtime.
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while runtime.num_alive_tasks() > baseline {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{profile:?} leaked tasks in round {round}"));
            assert_eq!(
                Arc::strong_count(&store),
                owners,
                "{profile:?} round {round}"
            );
        }
    }
    Ok(())
}
