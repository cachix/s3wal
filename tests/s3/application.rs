use std::time::Duration;

use futures::TryStreamExt;
use s3wal::{open, Error, LogPosition, Record};

use crate::support;

#[tokio::test]
async fn replay_is_inclusive_and_stops_at_the_first_manifest() -> Result<(), Error> {
    let store = support::store();
    let log = open(store.clone(), "replay").await?;
    let first = LogPosition::from_offset(1);
    assert!(log.replay_from(first).try_next().await?.is_none());
    let start = log.append_many(vec![vec![0], vec![1], vec![2]]).await?;
    let mut replay = log.replay_from(start + 1u64);
    assert_eq!(
        replay.try_next().await?.unwrap(),
        Record {
            position: start + 1u64,
            data: vec![1]
        }
    );
    let mut tail = log.tail().await?;
    let mut resume = log.tail_from(start + 2u64);
    assert_eq!(resume.try_next().await?.unwrap().data, vec![2]);
    let other = open(store, "replay").await?;
    let position = other.append(vec![3]).await?;
    assert_eq!(replay.try_next().await?.unwrap().data, vec![2]);
    assert!(replay.try_next().await?.is_none());
    for follow in [&mut resume, &mut tail] {
        let next = tokio::time::timeout(Duration::from_secs(5), follow.try_next())
            .await
            .unwrap()?;
        assert_eq!(
            next,
            Some(Record {
                position,
                data: vec![3]
            })
        );
    }
    let reader = log.reader(Default::default()).await.unwrap();
    assert_eq!(
        reader.replay_from(position).try_next().await?.unwrap().data,
        vec![3]
    );
    Ok(())
}

#[tokio::test]
async fn same_key_across_writers_restarts_and_gc() -> Result<(), Error> {
    let store = support::store();
    let a = open(store.clone(), "orders").await?;
    let b = open(store.clone(), "orders").await?;
    let key = "a/b/../orders/🎁";
    let (left, right) = tokio::join!(a.append_once(key, vec![1]), b.append_once(key, vec![1]));
    let first = left?;
    assert_eq!(first, right?);
    assert!(matches!(
        a.append_once(key, vec![2]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        a.append_once("", vec![1]).await,
        Err(Error::EmptyIdempotencyKey)
    ));
    let (x, y) = tokio::join!(a.append_once("x", vec![1]), b.append_once("y", vec![1]));
    let mut positions = [x?, y?];
    positions.sort();
    assert_eq!(positions, [first + 1u64, first + 2u64]);
    assert_eq!(a.append(vec![3]).await?, first + 3u64);
    a.close().await?;
    b.close().await?;
    let log = open(store.clone(), "orders").await?;
    assert_eq!(log.append_once(key, vec![1]).await?, first);
    let records = log.replay_from(first).try_collect::<Vec<_>>().await?;
    assert_eq!(records.len(), 4);
    let reader = log.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(first + 3u64, 10, "test", false)
        .await?;
    log.garbage_collect(&Default::default(), None).await?;
    assert!(matches!(
        log.replay_from(first).try_next().await,
        Err(Error::GarbageCollected)
    ));
    assert_eq!(log.append_once(key, vec![1]).await?, first);
    assert_eq!(reader.next_write_timestamp().await?, first + 4u64);
    let other = open(store, "other").await?;
    assert_eq!(other.append_once(key, vec![2]).await?, first);
    Ok(())
}

#[tokio::test]
async fn replay_across_snapshots_and_large_batches() -> Result<(), Error> {
    use s3wal::{create_s3_factories, LogWriter, LogWriterOptions, SnapshotOptions};
    use std::sync::Arc;
    let options = LogWriterOptions::default().test_snapshots(SnapshotOptions {
        snapshot_rollover_threshold: 2,
        fragment_rollover_threshold: 2,
    });
    let (fragments, manifests) = create_s3_factories(
        options.clone(),
        Default::default(),
        Arc::new(support::storage()),
        "replay".into(),
        "snapshots".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let log =
        LogWriter::open_or_initialize(options, "snapshots", fragments, manifests, None).await?;
    let first = log.append_once("start", vec![0]).await?;
    for n in 1..=12 {
        log.append_many(vec![vec![n]; 300]).await?;
    }
    assert!(!log
        .manifest_and_witness()
        .await?
        .manifest
        .snapshots
        .is_empty());
    let mut stream = log.replay_from(first + 251u64);
    for n in 251..=3600u64 {
        let rec = stream.try_next().await?.unwrap();
        assert_eq!(rec.position, first + n);
        assert_eq!(rec.data, vec![((n - 1) / 300 + 1) as u8]);
    }
    assert!(stream.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn damaged_receipt_cannot_authorize_another_append() -> Result<(), Error> {
    use s3wal::Storage;
    let store = support::store();
    let log = open(store.clone(), "orders").await?;
    let first = log.append_once("paid", vec![42]).await?;
    let storage = Storage::new(store);
    let paths = storage.list_prefix("orders/idempotency").await.unwrap();
    assert_eq!(paths.len(), 1);
    let mut bytes = storage.get(&paths[0]).await.unwrap().as_ref().clone();
    *bytes.last_mut().unwrap() ^= 1;
    storage
        .put_bytes(&paths[0], bytes, Default::default())
        .await
        .unwrap();
    assert!(matches!(
        log.append_once("paid", vec![42]).await,
        Err(Error::InvalidReceipt)
    ));
    let replay = log.replay_from(first);
    log.close().await?;
    assert_eq!(replay.try_collect::<Vec<_>>().await?.len(), 1);
    Ok(())
}
