use std::sync::Arc;
use std::time::Duration;

use futures::future::try_join_all;
use s3wal::builder;
use s3wal::low_level::{AppendContention, AppendOptions, AppendOutcome, Limits};
use s3wal::{object_store::memory::InMemory, LogPosition, Profile};

#[tokio::test]
async fn profiles_share_positions_and_conditional_append_semantics() {
    let store = Arc::new(InMemory::new());
    let first = LogPosition::from_offset(1);
    let mut expected = Vec::new();
    for (index, profile) in [Profile::Latency, Profile::Throughput, Profile::MultiWriter]
        .into_iter()
        .enumerate()
    {
        let log = builder(store.clone(), "orders")
            .writer_id("writer")
            .profile(profile)
            .open()
            .await
            .unwrap()
            .into_low_level();
        let position = first + index;
        let required = |start| Some(AppendOptions::default().with_required_fragment_start(start));
        let rejected = log
            .append_with_options_outcome(vec![99], required(position + 1u64))
            .await
            .unwrap();
        assert_eq!(
            rejected,
            AppendOutcome::Contended(AppendContention::Retryable)
        );
        let data = vec![index as u8];
        let committed = log
            .append_with_options_outcome(data.clone(), required(position))
            .await
            .unwrap();
        assert_eq!(committed, AppendOutcome::Committed(position));
        expected.push((position, data));
        log.close().await.unwrap();
    }
    let log = builder(store, "orders")
        .writer_id("audit")
        .open_existing()
        .await
        .unwrap();
    let reader = log.reader().into_low_level();
    let mut replay = Vec::new();
    for fragment in reader.scan(first, Limits::UNLIMITED).await.unwrap() {
        replay.extend(reader.read_records(&fragment).await.unwrap().1);
    }
    assert_eq!(replay, expected);
    log.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn throughput_batches_ready_appends_on_an_idle_writer() {
    let log = builder(Arc::new(InMemory::new()), "orders")
        .writer_id("writer")
        .profile(Profile::Throughput)
        .open()
        .await
        .unwrap();
    // Poll all producers together, before the background flusher can run.
    let mut positions = try_join_all((0..16).map(|id| log.append(vec![id])))
        .await
        .unwrap();
    positions.sort_unstable();
    let first = LogPosition::from_offset(1);
    assert_eq!(
        positions,
        (0..16usize).map(|i| first + i).collect::<Vec<_>>()
    );
    let reader = log.reader().into_low_level();
    let fragments = reader.scan(first, Limits::UNLIMITED).await.unwrap();
    assert_eq!(fragments.len(), 1);
    assert_eq!(
        reader.read_records(&fragments[0]).await.unwrap().1.len(),
        16
    );
    log.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_during_coalescing_still_wakes_the_flusher() {
    let log = builder(Arc::new(InMemory::new()), "orders")
        .writer_id("writer")
        .profile(Profile::Throughput)
        .open()
        .await
        .unwrap();
    let reader = log.reader();
    let mut submitted = Box::pin(log.append(vec![7]));
    assert!(futures::poll!(&mut submitted).is_pending());
    drop(submitted);

    // No second producer or pin release to wake a stalled flusher.
    tokio::time::timeout(Duration::from_secs(2), async {
        while reader.next_position().await.unwrap() == LogPosition::from_offset(1) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled producer stranded its queued append");
    assert_eq!(
        reader.next_position().await.unwrap(),
        LogPosition::from_offset(2)
    );
    log.close().await.unwrap();
}

#[tokio::test]
async fn throughput_coalesces_concurrent_keys_and_isolates_conflicts() {
    let store = Arc::new(InMemory::new());
    let log = builder(store.clone(), "orders")
        .writer_id("writer")
        .profile(Profile::Throughput)
        .open()
        .await
        .unwrap();
    let keys: Vec<_> = (0..16).map(|id| format!("key-{id}")).collect();
    let at = try_join_all(
        keys.iter()
            .zip(0..)
            .map(|(key, id)| log.append_once(key, vec![id])),
    )
    .await
    .unwrap();
    let reader = log.reader().into_low_level();
    assert_eq!(
        reader
            .scan(LogPosition::from_offset(1), Limits::UNLIMITED)
            .await
            .unwrap()
            .len(),
        1
    );
    let (a, b, c) = tokio::join!(
        log.append_once(&keys[0], vec![99]),
        log.append_once("other", vec![42]),
        log.append_once("other", vec![42])
    );
    assert!(matches!(a, Err(s3wal::Error::IdempotencyConflict)));
    assert_eq!(b.unwrap(), c.unwrap());
    log.close().await.unwrap();
    let audit = builder(store, "orders")
        .writer_id("audit")
        .open_existing()
        .await
        .unwrap();
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(audit.append_once(key, vec![i as u8]).await.unwrap(), at[i]);
    }
    assert_eq!(reader.next_position().await.unwrap().offset(), 18);
}

#[tokio::test]
async fn bounded_queue_handles_large_records_and_cancelled_waiters() {
    let log = builder(Arc::new(InMemory::new()), "orders")
        .writer_id("writer")
        .profile(Profile::Throughput)
        .open()
        .await
        .unwrap();
    let mut leader = Box::pin(log.append_once("cancelled", vec![0]));
    assert!(futures::poll!(&mut leader).is_pending());
    let mut waiters = Box::pin(try_join_all((1..=64u8).map(|id| {
        let log = &log;
        async move { log.append_once(&format!("{id}"), vec![id]).await }
    })));
    assert!(futures::poll!(&mut waiters).is_pending());
    drop(leader);
    let mut positions = tokio::time::timeout(Duration::from_secs(5), waiters)
        .await
        .unwrap()
        .unwrap();
    positions.sort_unstable();
    positions.dedup();
    assert_eq!(positions.len(), 64);
    assert_eq!(
        log.append_once("big", vec![1; 1024 * 1024 + 1])
            .await
            .unwrap()
            .offset(),
        65
    );
    log.close().await.unwrap();
}

fn rss_kib() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/status").ok()?;
    stat.lines()
        .find(|line| line.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "process residency sample, run alone with --nocapture"]
async fn resource_plateau() {
    let store = Arc::new(InMemory::new());
    let mut logs = Vec::new();
    let runtime = tokio::runtime::Handle::current().metrics();
    let sample = |stage: &str, value: u64| {
        eprintln!(
            "{stage}={value} rss_kib={:?} tasks={}",
            rss_kib(),
            runtime.num_alive_tasks()
        );
    };
    sample("idle logs", 0);
    for id in 1..=2048 {
        logs.push(
            builder(store.clone(), &format!("log-{id}"))
                .writer_id("idle")
                .open()
                .await
                .unwrap(),
        );
        if id % 512 == 0 {
            sample("idle logs", id);
        }
    }
    for log in logs {
        log.close().await.unwrap();
    }
    sample("idle logs", 0);
    let log = builder(store, "stream")
        .writer_id("ingest")
        .profile(Profile::Throughput)
        .open()
        .await
        .unwrap();
    let reader = log.reader().into_low_level();
    for round in 1..=64u64 {
        let writes = try_join_all((0..32u8).map(|id| log.append(vec![id; 32768])));
        let keys = try_join_all((0..32u8).map(|id| {
            let log = &log;
            async move {
                log.append_once(&format!("{round}-{id}"), vec![id; 32768])
                    .await
            }
        }));
        writes.await.unwrap();
        keys.await.unwrap();
        let next = reader.next_position().await.unwrap();
        assert_eq!(next.offset(), 1 + round * 64);
        reader
            .update_intrinsic_cursor(next, round, "consumer", false)
            .await
            .unwrap();
        log.garbage_collect().await.unwrap();
        if round % 8 == 0 {
            sample("ingested_mib", round * 2);
        }
    }
    drop(reader);
    log.close().await.unwrap();
    sample("open logs", 0);
}

#[tokio::test]
async fn maintenance_uses_the_open_log_and_respects_shutdown() {
    let store = Arc::new(InMemory::new());
    let orders = s3wal::open(store.clone(), "orders").await.unwrap();
    let other = s3wal::open(store, "other").await.unwrap();
    let first = orders.append_once("a", vec![1]).await.unwrap();
    other.append_once("a", vec![2]).await.unwrap();
    assert_eq!(orders.compact_receipts().await.unwrap(), 1);
    assert_eq!(orders.compact_receipts().await.unwrap(), 0);
    assert_eq!(orders.cleanup_receipt_archive().await.unwrap(), 0);
    assert_eq!(orders.append_once("a", vec![1]).await.unwrap(), first);
    assert_eq!(other.compact_receipts().await.unwrap(), 1);
    orders.shutdown().await.unwrap();
    assert!(matches!(
        orders.compact_receipts().await,
        Err(s3wal::Error::LogClosed)
    ));
    assert!(matches!(
        orders.cleanup_receipt_archive().await,
        Err(s3wal::Error::LogClosed)
    ));
    other.close().await.unwrap();
}
