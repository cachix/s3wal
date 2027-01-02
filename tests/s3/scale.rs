//! Exercise the real transport. Requests are counted after client retries.
use crate::{
    gc_recovery::{open, PREFIX},
    requests::Requests,
    support,
};
use futures::{StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore};
use s3wal::low_level::{compact_receipts, Storage};
use s3wal::{Error, LogPosition};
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

fn keyed_entries(start: usize, n: usize) -> Vec<(String, Vec<u8>)> {
    (start..start + n)
        .map(|i| (i.to_string(), vec![23]))
        .collect()
}

async fn check_batch(writer: &s3wal::low_level::S3LogWriter, start: usize, n: usize) {
    let at = writer.append_keyed(keyed_entries(start, n)).await.unwrap();
    assert_eq!(at.len(), n);
    for (i, p) in at.iter().enumerate() {
        assert_eq!(p.offset(), (start + i + 1) as u64);
    }
}

#[tokio::test]
async fn mixed_retry_after_retirement_keeps_new_keys_together() {
    use s3wal::Profile;
    for profile in [Profile::Latency, Profile::MultiWriter] {
        let (disk, counts) = crate::meter::metered(support::store());
        let writer = crate::handles::open_with_profile(disk.clone(), PREFIX, "owner", profile)
            .await
            .unwrap();
        let old = writer.append_once("old", vec![7]).await.unwrap();
        assert_eq!(writer.compact_receipts().await.unwrap(), 1);
        let mut batch = keyed_entries(0, 128);
        batch.insert(64, ("old".into(), vec![7]));
        counts.fragment_puts.store(0, Ordering::Relaxed);
        let mut positions = writer.append_keyed(batch.clone()).await.unwrap();
        assert_eq!(positions.remove(64), old);
        assert_eq!(
            positions,
            (2..=129).map(LogPosition::from_offset).collect::<Vec<_>>()
        );
        assert_eq!(counts.fragment_puts.load(Ordering::Relaxed), 1);

        // A peer can retire recent keys too. Detect conflicts before
        // publishing any new entries that precede them in this call.
        assert_eq!(
            compact_receipts(&Storage::new(disk), PREFIX).await.unwrap(),
            128
        );
        batch[0] = ("new".into(), vec![1]);
        batch[1].1 = vec![2];
        assert!(matches!(
            writer.append_keyed(batch).await,
            Err(Error::IdempotencyConflict)
        ));
        assert_eq!(counts.fragment_puts.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn interleaved_retries_read_each_live_group_once_per_pass() {
    let (disk, counts) = crate::meter::metered(support::store());
    // Separate writers leave all eight groups live on disk, exceeding
    // the reader's four-entry cache. Alternate groups on every record.
    for group in 0..8 {
        let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
        check_batch(&writer, group * 64, 64).await;
        writer.close().await.unwrap();
    }
    let reader = crate::handles::open(disk, PREFIX).await.unwrap();
    // Opening a writer probes for an unpublished tail fragment.
    counts.fragment_gets.store(0, Ordering::Relaxed);
    let ids = (0..512).map(|i| (i % 8) * 64 + i / 8).collect::<Vec<u64>>();
    // The second pass covers the recent-key lookup on the same handle.
    for slice in [&ids[..], &ids[256..]] {
        counts.group_gets.store(0, Ordering::Relaxed);
        let batch = slice.iter().map(|id| (id.to_string(), vec![23])).collect();
        let positions = reader.append_keyed(batch).await.unwrap();
        assert_eq!(
            positions,
            slice
                .iter()
                .map(|id| LogPosition::from_offset(id + 1))
                .collect::<Vec<_>>()
        );
        assert!(counts.group_gets.load(Ordering::Relaxed) <= 8);
    }
    assert_eq!(counts.fragment_puts.load(Ordering::Relaxed), 8);
    assert_eq!(counts.fragment_gets.load(Ordering::Relaxed), 0);
}

// Measure page rewrites as the same log fills, including the first batch
// after retirement. Check the positions again through a fresh handle.
#[tokio::test]
#[ignore = "claim page traffic at increasing live receipt counts"]
async fn claim_page_writes() {
    let (disk, counts) = crate::meter::metered(support::store());
    let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
    let report = |phase: &str, start: usize, batches: usize, width: usize| {
        let gets = counts.claim_gets.swap(0, Ordering::Relaxed);
        let puts = counts.claim_puts.swap(0, Ordering::Relaxed);
        let bytes = counts.claim_bytes.swap(0, Ordering::Relaxed);
        eprintln!("claims phase={phase} start={start} batches={batches} width={width} gets={gets} puts={puts} bytes={bytes}");
    };
    let mut next = 0;
    for (batches, width) in [
        (1, 128),
        (1, 128),
        (16, 16),
        (1, 1536),
        (16, 1),
        (1, 128),
        (1, 6000),
        (1, 128),
    ] {
        let start = next;
        for _ in 0..batches {
            check_batch(&writer, next, width).await;
            next += width;
        }
        report("append", start, batches, width);
    }
    assert_eq!(writer.compact_receipts().await.unwrap(), next);
    report("retire", next, 1, next);
    let reader = crate::handles::open(disk, PREFIX).await.unwrap();
    check_batch(&reader, 0, next).await;
    assert_eq!(counts.claim_puts.load(Ordering::Relaxed), 0);
    assert_eq!(counts.claim_gets.load(Ordering::Relaxed), 0);
    check_batch(&writer, next, 128).await;
    report("reuse", next, 1, 128);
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
    assert_eq!(reader.oldest_position().await.unwrap().offset(), 6);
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
    assert_eq!(reader.next_position().await.unwrap().offset(), 7);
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
        let reader = s3wal::low_level::LogReader::open_classic(
            Default::default(),
            store.clone(),
            PREFIX.into(),
        )
        .await
        .unwrap();
        requests.rtt_ms.store(rtt.into(), Ordering::Relaxed);
        requests.take();
        // A direct scan followed by verified serial GETs is the control.
        let start = Instant::now();
        let mut count = 0;
        for f in reader
            .scan(
                LogPosition::from_offset(1),
                s3wal::low_level::Limits::UNLIMITED,
            )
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
    assert_eq!(reader.oldest_position().await.unwrap(), at + 1u64);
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
        let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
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
        let reader = crate::handles::open(disk, PREFIX).await.unwrap();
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

// Alternate handles to force stale pages without a race for the log tail.
#[tokio::test]
#[ignore = "request and storage costs after reloading claim pages"]
async fn alternating_writer_completion_costs() {
    let (disk, counts) = crate::meter::metered(support::store());
    let writers = [
        crate::handles::open(disk.clone(), PREFIX).await.unwrap(),
        crate::handles::open(disk.clone(), PREFIX).await.unwrap(),
    ];
    let store = Storage::new(disk.clone());
    counts.claim_gets.store(0, Ordering::Relaxed);
    counts.puts.store(0, Ordering::Relaxed);
    counts.put_bytes.store(0, Ordering::Relaxed);
    for i in 0..8 {
        check_batch(&writers[i % 2], i * 128, 128).await;
    }
    let groups = store
        .list_prefix(&format!("{PREFIX}/idempotency/groups"))
        .await
        .unwrap()
        .len();
    let (_, retained) = footprint(disk.as_ref()).await;
    let puts = counts.puts.swap(0, Ordering::Relaxed);
    let bytes = counts.put_bytes.swap(0, Ordering::Relaxed);
    let reads = counts.claim_gets.load(Ordering::Relaxed);
    assert_eq!(writers[0].compact_receipts().await.unwrap(), 1024);
    let (_, archived) = footprint(disk.as_ref()).await;
    let compact_puts = counts.puts.swap(0, Ordering::Relaxed);
    let compact_bytes = counts.put_bytes.swap(0, Ordering::Relaxed);
    let audit = crate::handles::open(disk, PREFIX).await.unwrap();
    check_batch(&audit, 0, 1024).await;
    assert_eq!(counts.puts.load(Ordering::Relaxed), 0);
    eprintln!(
        "alternating groups={groups} claim_gets={reads} puts={puts} put_bytes={bytes} \
         retained={retained} compact_puts={compact_puts} compact_bytes={compact_bytes} archived={archived}"
    );
}

// Count all writes so moving a claim update to a different object or
// delaying it until compaction is visible in the same workload.
#[tokio::test]
#[ignore = "request costs of keyed batch completion on RustFS"]
async fn receipt_completion_costs() {
    assert!(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some());
    for seed in [0, 4096] {
        let requests = Requests::default();
        let (disk, counts) = crate::meter::metered(support::store_with_connector(requests.clone()));
        let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
        let stale = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
        let report = |phase: Option<&str>| {
            let [gets, lists, deletes, other] = requests.take();
            let puts = counts.puts.swap(0, Ordering::Relaxed);
            let bytes = counts.put_bytes.swap(0, Ordering::Relaxed);
            let pages = counts.claim_puts.swap(0, Ordering::Relaxed);
            let page_bytes = counts.claim_bytes.swap(0, Ordering::Relaxed);
            if let Some(phase) = phase {
                eprintln!("completion seed={seed} phase={phase} gets={gets} lists={lists} deletes={deletes} other={other} puts={puts} bytes={bytes} pages={pages} page_bytes={page_bytes}");
            }
        };
        if seed > 0 {
            check_batch(&writer, 0, seed).await;
            assert_eq!(writer.compact_receipts().await.unwrap(), seed);
        }
        report(None);
        for i in 0..8 {
            check_batch(&writer, seed + 128 * i, 128).await;
            if i == 0 || i == 7 {
                let phase = if i == 0 { "first" } else { "next_seven" };
                report(Some(phase));
                let (objects, bytes) = footprint(disk.as_ref()).await;
                eprintln!("retained seed={seed} phase={phase} objects={objects} bytes={bytes}");
                report(None);
            }
        }
        let mut total = seed + 1024;
        if seed == 0 {
            for i in 1024..1040 {
                let at = writer.append_once(&i.to_string(), vec![23]).await.unwrap();
                assert_eq!(at.offset(), i + 1);
            }
            total += 16;
            report(Some("singles"));
            check_batch(&writer, 896, 128).await;
            report(Some("warm_batch"));

            let end = LogPosition::from_offset(total as u64 + 1);
            writer
                .reader(Default::default())
                .await
                .unwrap()
                .update_intrinsic_cursor(end, 1, "collector", false)
                .await
                .unwrap();
            writer
                .garbage_collect(&Default::default(), None)
                .await
                .unwrap();
            let cold = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
            let reader = cold.reader(Default::default()).await.unwrap();
            assert_eq!(reader.oldest_position().await.unwrap(), end);
            report(None);
            assert_eq!(cold.append_once("7", vec![23]).await.unwrap().offset(), 8);
            report(Some("cold_key"));
            assert_eq!(
                stale.append_once("516", vec![23]).await.unwrap().offset(),
                517
            );
            report(Some("stale_key"));
            assert!(matches!(
                stale.append_once("15", vec![99]).await,
                Err(Error::IdempotencyConflict)
            ));
        }
        let cold = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
        report(None);
        let start = if seed == 0 { 256 } else { total - 128 };
        check_batch(&cold, start, 128).await;
        report(Some("cold_batch"));

        let store = Storage::new(disk.clone());
        let live = crate::receipts::live_receipts(&store, PREFIX).await;
        report(None);
        assert_eq!(writer.compact_receipts().await.unwrap(), live);
        report(Some("compact"));
        assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
        let audit = crate::handles::open(disk, PREFIX).await.unwrap();
        report(None);
        check_batch(&audit, 0, total).await;
        assert_eq!(counts.puts.load(Ordering::Relaxed), 0);
        report(Some("archived"));
    }
}
