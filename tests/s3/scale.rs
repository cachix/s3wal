//! Exercise the real transport. Requests are counted after client retries.
use crate::{
    gc_recovery::{open, PREFIX},
    requests::Requests,
    support,
};
use futures::{StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore};
use s3wal::{compact_receipts, Error, LogPosition, Storage};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Instant,
};

async fn footprint(client: &dyn ObjectStore) -> (usize, u64) {
    let objects = client
        .list(Some(&Path::from(format!("{PREFIX}/idempotency"))))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    (objects.len(), objects.iter().map(|m| m.size).sum())
}

#[tokio::test]
async fn compacted_keys_survive_collection_and_mixed_retries() {
    let store = Arc::new(support::storage());
    let writer = open(&store, "writer").await;
    let entries = vec![("a", vec![1]), ("b", vec![2]), ("c", vec![3])];
    let at = writer.append_keyed(entries.clone()).await.unwrap();
    let atomic = writer
        .append_many_once("atomic", vec![vec![4], vec![5]])
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert_eq!(compact_receipts(&store, PREFIX).await.unwrap(), 4);
    assert_eq!(
        store
            .list_prefix(&format!("{PREFIX}/idempotency/archive"))
            .await
            .unwrap()
            .len(),
        2
    );
    let next = open(&store, "next").await;
    let reader = next.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(LogPosition::from_offset(6), 6, "gc", false)
        .await
        .unwrap();
    next.garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert_eq!(reader.oldest_timestamp().await.unwrap().offset(), 6);
    let mut mixed = entries.clone();
    mixed.insert(1, ("new", vec![6]));
    let positions = next.append_keyed(mixed).await.unwrap();
    assert_eq!(
        positions,
        [at[0], LogPosition::from_offset(6), at[1], at[2]]
    );
    next.close().await.unwrap();
    assert_eq!(compact_receipts(&store, PREFIX).await.unwrap(), 1);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(entries).await.unwrap(), at);
    assert_eq!(
        audit
            .append_many_once("atomic", vec![vec![4], vec![5]])
            .await
            .unwrap(),
        atomic
    );
    assert!(matches!(
        audit.append_once("a", vec![42]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(
        audit.append_once("new", vec![6]).await.unwrap(),
        positions[1]
    );
    assert_eq!(reader.next_write_timestamp().await.unwrap().offset(), 7);
}

#[tokio::test]
#[ignore = "set S3WAL_SCALE_FRAGMENTS to benchmark historical reads and receipts"]
async fn scale_costs() {
    let rtt =
        Requests::configured_rtt_ms(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some()).unwrap();
    let requests = Requests::default();
    let client = support::store_with_connector(requests.clone());
    let store = Arc::new(Storage::new(client.clone()));
    let writer = open(&store, "seed").await;
    let max = std::env::var("S3WAL_SCALE_FRAGMENTS").map_or(8, |v| v.parse::<usize>().unwrap());
    assert!(max >= 8);
    let mut prior = 0;
    for n in [8, 64, max] {
        if n > max || n <= prior {
            continue;
        }
        requests.take();
        for f in prior..n {
            let entries = (f * 16..f * 16 + 16)
                .map(|id| (format!("key-{id}"), (id as u64).to_be_bytes().to_vec()))
                .collect();
            writer.append_keyed(entries).await.unwrap();
        }
        let writes = requests.take();
        eprintln!("ingest records={} requests={writes:?}", (n - prior) * 16);
        prior = n;
        let reader =
            s3wal::LogReader::open_classic(Default::default(), store.clone(), PREFIX.into())
                .await
                .unwrap();
        requests.rtt_ms.store(rtt.into(), Ordering::Relaxed);
        requests.take();
        // A direct scan followed by verified serial GETs is the control.
        let start = Instant::now();
        let mut count = 0;
        for f in reader
            .scan(LogPosition::from_offset(1), s3wal::Limits::UNLIMITED)
            .await
            .unwrap()
        {
            for (at, data) in reader.read_records(&f).await.unwrap().1 {
                assert_eq!(at.offset(), count + 1);
                assert_eq!(data, count.to_be_bytes());
                count += 1;
            }
        }
        assert_eq!(count, n as u64 * 16);
        eprintln!(
            "read fragments={n} kind=serial rtt_ms={rtt} elapsed_us={} requests={:?}",
            start.elapsed().as_micros(),
            requests.take()
        );
        for (label, skip) in [("cold", 0), ("warm", 0), ("seek", n * 8 + 3)] {
            requests.take();
            let start = Instant::now();
            let mut rows = reader.replay_from(LogPosition::from_offset(skip as u64 + 1));
            let mut first = 0;
            for id in skip..n * 16 {
                let row = rows.try_next().await.unwrap().unwrap();
                if id == skip {
                    first = start.elapsed().as_micros();
                }
                assert_eq!(row.position.offset(), id as u64 + 1);
                assert_eq!(row.data, (id as u64).to_be_bytes());
            }
            assert!(rows.next().await.is_none());
            eprintln!("read fragments={n} kind={label} rtt_ms={rtt} first_us={first} elapsed_us={} requests={:?}",start.elapsed().as_micros(),requests.take());
        }
        requests.rtt_ms.store(0, Ordering::Relaxed);
    }
    let mut tail = writer.tail().await.unwrap();
    requests.take();
    if max > 8 {
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), tail.next())
                .await
                .is_err()
        );
        let idle = requests.take();
        let start = Instant::now();
        writer.append(vec![42]).await.unwrap();
        assert_eq!(tail.try_next().await.unwrap().unwrap().data, vec![42]);
        eprintln!(
            "tail idle_2s={idle:?} publish_to_read_including_append_us={}",
            start.elapsed().as_micros()
        );
    }
    drop(tail);
    writer.close().await.unwrap();
    let before = footprint(client.as_ref()).await;
    requests.take();
    let start = Instant::now();
    assert_eq!(compact_receipts(&store, PREFIX).await.unwrap(), max * 16);
    let elapsed = start.elapsed();
    let io = requests.take();
    let after = footprint(client.as_ref()).await;
    assert!(after.1 < before.1);
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    eprintln!(
        "merge before={before:?} after={after:?} elapsed_ms={} requests={io:?}",
        elapsed.as_millis()
    );
    requests.take();
    let audit = open(&store, "audit").await;
    eprintln!("reopen requests={:?}", requests.take());
    for kind in ["cold", "warm"] {
        assert_eq!(
            audit
                .append_once("key-0", 0u64.to_be_bytes().to_vec())
                .await
                .unwrap()
                .offset(),
            1
        );
        eprintln!("historical kind={kind} requests={:?}", requests.take());
    }
}

#[tokio::test]
async fn two_compactors_with_an_active_writer_and_collector() {
    let store = Arc::new(support::storage());
    let producer = open(&store, "producer").await;
    let stale = open(&store, "stale").await;
    let collector = open(&store, "gc").await;
    let at = producer.append_once("old", vec![0]).await.unwrap();
    collector
        .reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(at + 1u64, 2, "gc", false)
        .await
        .unwrap();
    let entries: Vec<_> = (1u8..=24).map(|k| (k.to_string(), vec![k])).collect();
    let options = Default::default();
    let (a, b, positions, collection) = tokio::join!(
        compact_receipts(&store, PREFIX),
        compact_receipts(&store, PREFIX),
        producer.append_keyed(entries.clone()),
        collector.garbage_collect(&options, None)
    );
    a.unwrap();
    b.unwrap();
    let positions = positions.unwrap();
    // The append can win the manifest CAS after GC has prepared its plan.
    // Once the competing writes finish, the same collector must recover.
    match collection {
        Err(Error::LogContentionFailure) => {
            collector.garbage_collect(&options, None).await.unwrap()
        }
        result => result.unwrap(),
    }
    let reader = collector.reader(Default::default()).await.unwrap();
    assert_eq!(reader.oldest_timestamp().await.unwrap(), at + 1u64);
    let rows = reader
        .replay_from(at + 1u64)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.len(), entries.len());
    for (position, (_, bytes)) in positions.iter().zip(&entries) {
        let row = &rows[(*position - (at + 1u64)) as usize];
        assert_eq!(row.position, *position);
        assert_eq!(&row.data, bytes);
    }
    compact_receipts(&store, PREFIX).await.unwrap();
    assert_eq!(stale.append_once("old", vec![0]).await.unwrap(), at);
    assert_eq!(stale.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(
        producer
            .append_once("last", vec![25])
            .await
            .unwrap()
            .offset(),
        26
    );
}

// Keep timing out of assertions. Counts include SDK retries on the wire.
#[tokio::test]
#[ignore = "request and storage costs of independent claims on RustFS"]
async fn receipt_page_costs() {
    assert!(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some());
    for (batches, width) in [(1usize, 16usize), (32, 16), (1, 512), (1, 2048)] {
        let requests = Requests {
            timeout: Some(std::time::Duration::from_secs(120)),
            ..Default::default()
        };
        let disk = support::store_with_connector(requests.clone());
        let writer = s3wal::open(disk.clone(), PREFIX).await.unwrap();
        let entry = |i: usize| (format!("order-{i}"), (i as u64).to_be_bytes().to_vec());
        let n = batches * width;
        requests.take();
        let start = Instant::now();
        for from in (0..n).step_by(width) {
            let at = writer
                .append_keyed((from..from + width).map(entry).collect())
                .await
                .unwrap();
            assert!(at
                .iter()
                .enumerate()
                .all(|(i, p)| p.offset() == (from + i + 1) as u64));
        }
        let write_ms = start.elapsed().as_millis();
        let write = requests.take();
        let before = footprint(disk.as_ref()).await;
        requests.take();
        let start = Instant::now();
        assert_eq!(writer.compact_receipts().await.unwrap(), n);
        let compact_ms = start.elapsed().as_millis();
        let compact = requests.take();
        let after = footprint(disk.as_ref()).await;
        writer.close().await.unwrap();
        let reader = s3wal::open(disk, PREFIX).await.unwrap();
        for i in [0, n / 2, n - 1] {
            let (key, data) = entry(i);
            assert_eq!(
                reader.append_once(&key, data).await.unwrap().offset(),
                (i + 1) as u64
            );
        }
        eprintln!("receipts batches={batches} width={width} write={write:?} compact={compact:?} before={before:?} after={after:?} write_ms={write_ms} compact_ms={compact_ms}");
    }
}
