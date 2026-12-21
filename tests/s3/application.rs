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

#[tokio::test]
async fn atomic_batch_retries_check_boundaries_and_keep_the_first_position() -> Result<(), Error> {
    let store = support::store();
    let writer = open(store.clone(), "group").await?;
    assert!(matches!(
        writer.append_many_once("group", vec![]).await,
        Err(Error::EmptyBatch)
    ));
    let batch = vec![b"ab".to_vec(), b"c".to_vec(), vec![]];
    let first = writer.append_many_once("group", batch.clone()).await?;
    let reader = writer.reader(Default::default()).await.unwrap();
    let fragments = reader.scan(first, s3wal::Limits::UNLIMITED).await?;
    assert_eq!(fragments.len(), 1);
    assert_eq!(fragments[0].limit, first + 3u64);
    assert_eq!(writer.append(vec![42]).await?, first + 3u64);
    writer.close().await?;
    let reopened = open(store.clone(), "group").await?;
    assert_eq!(
        reopened.append_many_once("group", batch.clone()).await?,
        first
    );
    for different in [
        vec![b"a".to_vec(), b"bc".to_vec(), vec![]],
        vec![b"abc".to_vec()],
        vec![b"c".to_vec(), b"ab".to_vec(), vec![]],
        vec![b"ab".to_vec(), b"c".to_vec()],
    ] {
        assert!(matches!(
            reopened.append_many_once("group", different).await,
            Err(Error::IdempotencyConflict)
        ));
    }
    let one = reopened.append_once("solo", vec![99]).await?;
    assert_eq!(
        reopened.append_many_once("solo", vec![vec![99]]).await?,
        one
    );
    reader
        .update_intrinsic_cursor(first + 3u64, 42, "reader", false)
        .await?;
    reopened.garbage_collect(&Default::default(), None).await?;
    assert_eq!(reopened.append_many_once("group", batch).await?, first);
    assert_eq!(reader.next_write_timestamp().await?, first + 5u64);
    Ok(())
}

#[tokio::test]
async fn individual_keys_share_a_fragment_and_can_be_retried_in_any_order() -> Result<(), Error> {
    let store = support::store();
    let log = open(store.clone(), "many").await?;
    assert!(matches!(
        log.append_keyed::<&str>(vec![]).await,
        Err(Error::EmptyBatch)
    ));
    assert!(matches!(
        log.append_keyed(vec![("a", vec![1]), ("", vec![1])]).await,
        Err(Error::EmptyIdempotencyKey)
    ));
    assert!(matches!(
        log.append_keyed(vec![("x", vec![1]), ("x", vec![2])]).await,
        Err(Error::IdempotencyConflict)
    ));
    let entries: Vec<_> = (0..20).map(|i| (format!("key-{i}"), vec![i % 3])).collect();
    let positions = log.append_keyed(entries.clone()).await?;
    let first = LogPosition::from_offset(1);
    assert_eq!(
        positions,
        (0..20usize).map(|i| first + i).collect::<Vec<_>>()
    );
    let reader = log.reader(Default::default()).await.unwrap();
    let fragments = reader.scan(first, s3wal::Limits::UNLIMITED).await?;
    assert_eq!(fragments.len(), 1);
    assert_eq!(fragments[0].limit, first + entries.len());
    log.close().await?;
    let reopened = open(store.clone(), "many").await?;
    for (i, (key, data)) in entries.iter().enumerate().rev() {
        assert_eq!(reopened.append_once(key, data.clone()).await?, positions[i]);
    }
    assert!(matches!(
        reopened.append_once("key-5", vec![42]).await,
        Err(Error::IdempotencyConflict)
    ));
    let mixed = reopened
        .append_keyed(vec![
            ("key-8", vec![2]),
            ("new", vec![42]),
            ("key-8", vec![2]),
        ])
        .await?;
    assert_eq!(mixed, [positions[8], first + 20u64, positions[8]]);
    let replay = reopened.replay_from(first).try_collect::<Vec<_>>().await?;
    assert_eq!(replay.len(), 21);
    for (i, (_, data)) in entries.iter().enumerate() {
        assert_eq!(replay[i].data, *data);
    }
    reader
        .update_intrinsic_cursor(first + 20u64, 42, "reader", false)
        .await?;
    reopened.garbage_collect(&Default::default(), None).await?;
    let fresh = open(store, "many").await?;
    assert_eq!(fresh.append_keyed(entries).await?, positions);
    assert_eq!(reader.next_write_timestamp().await?, first + 21u64);
    Ok(())
}

#[tokio::test]
async fn mixed_retries_after_reopen_share_one_new_fragment_across_claim_chunks() -> Result<(), Error>
{
    let store = support::store();
    let writer = open(store.clone(), "mixed").await?;
    let old: Vec<_> = (0..20u8).map(|i| (format!("old-{i}"), vec![i])).collect();
    let original = writer.append_keyed(old.clone()).await?;
    writer.close().await?;

    let reopened = open(store.clone(), "mixed").await?;
    let first = LogPosition::from_offset(1);
    let mut entries = Vec::new();
    let mut expected = Vec::new();
    for (i, entry) in old.into_iter().enumerate() {
        let fresh = (format!("new-{i}"), entry.1.clone());
        entries.extend([entry, fresh.clone(), fresh]);
        expected.extend([original[i], first + 20usize + i, first + 20usize + i]);
    }
    assert_eq!(reopened.append_keyed(entries.clone()).await?, expected);
    let reader = reopened.reader(Default::default()).await.unwrap();
    let fragments = reader.scan(first, s3wal::Limits::UNLIMITED).await?;
    assert_eq!(fragments.len(), 2);
    assert_eq!(fragments[1].start, first + 20usize);
    assert_eq!(fragments[1].limit, first + 40usize);
    reopened.close().await?;

    let retry = open(store, "mixed").await?;
    entries.reverse();
    expected.reverse();
    assert_eq!(retry.append_keyed(entries).await?, expected);
    let replay = retry.replay_from(first).try_collect::<Vec<_>>().await?;
    assert_eq!(replay.len(), 40);
    for (i, record) in replay.iter().enumerate() {
        assert_eq!(record.data, vec![(i % 20) as u8]);
    }
    Ok(())
}

#[tokio::test]
async fn zero_record_scan_inside_a_batch_is_empty() -> Result<(), Error> {
    use s3wal::{scan_from_manifest, Limits};
    let log = open(support::store(), "empty-range").await?;
    let start = log.append_many(vec![vec![1], vec![2], vec![3]]).await?;
    let reader = log.reader(Default::default()).await.unwrap();
    let manifest = reader.manifest().await?.unwrap();
    let limits = Limits {
        max_records: Some(0),
        ..Limits::UNLIMITED
    };
    let middle = start + 1u64;
    assert!(reader.scan(middle, limits).await?.is_empty());
    assert_eq!(scan_from_manifest(&manifest, middle, limits), Some(vec![]));
    for (from, expected) in [(middle, true), (manifest.next_write_timestamp(), false)] {
        let mut short = false;
        let fragments = reader
            .scan_with_cache(&manifest, from, limits, &mut short)
            .await?;
        assert!(fragments.is_empty());
        assert_eq!(short, expected);
    }
    Ok(())
}

#[tokio::test]
async fn record_limit_reports_omitted_fragments() -> Result<(), Error> {
    use s3wal::Limits;
    let log = open(support::store(), "short-read").await?;
    let start = log.append_many(vec![vec![1], vec![2], vec![3]]).await?;
    log.append_many(vec![vec![4], vec![5]]).await?;
    let reader = log.reader(Default::default()).await.unwrap();
    let manifest = reader.manifest().await?.unwrap();
    // Ending inside the last fragment still returns it in full.
    for (records, count, expected) in [(3, 1, true), (4, 2, false), (5, 2, false)] {
        let limits = Limits {
            max_records: Some(records),
            ..Limits::UNLIMITED
        };
        let mut short = false;
        let fragments = reader
            .scan_with_cache(&manifest, start, limits, &mut short)
            .await?;
        assert_eq!(fragments, manifest.fragments[..count]);
        assert_eq!(short, expected);
        assert_eq!(reader.scrub(limits).await.unwrap().short_read, short);
    }
    Ok(())
}
