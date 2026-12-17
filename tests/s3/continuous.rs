//! Independent keyed producers with a concurrent replay and collection loop.
mod profile;

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use futures::TryStreamExt;
use s3wal::{
    Error, Limits, LogPosition, LogReader, Profile, S3LogWriter, SnapshotOptions, Storage,
};
use tokio::{
    sync::{mpsc, Barrier},
    task::JoinSet,
};

use crate::gc_recovery::{open_with_profile, PREFIX, SMALL_SNAPSHOTS};
use crate::requests::Requests;

const WRITERS: usize = 4;
const KEYS_PER_ROUND: usize = 1 + 2 * WRITERS;

fn entry(id: usize) -> (String, Vec<u8>) {
    (format!("order-{id}"), (id as u64).to_be_bytes().to_vec())
}

fn keys(round: usize, writer: usize) -> [usize; 3] {
    let shared = round * KEYS_PER_ROUND;
    let private = shared + 1 + writer * 2;
    [shared, private, private + 1]
}

#[derive(Clone, Copy, PartialEq)]
enum Workload {
    Shared,
    Independent,
    Unpaced,
}

#[derive(Default)]
struct ProducerStats {
    writer: usize,
    max_peer_batches: usize,
    retries: usize,
    batches: Vec<Duration>,
}

async fn produce(
    log: S3LogWriter,
    writer: usize,
    rounds: usize,
    completed: &AtomicUsize,
    tx: mpsc::Sender<[LogPosition; 3]>,
) -> ProducerStats {
    let mut stats = ProducerStats {
        writer,
        ..Default::default()
    };
    for round in 0..rounds {
        let ids = keys(round, writer);
        let mut attempt = 0;
        // Each producer has at most one batch in flight. Any completions
        // since this load belong to peers, even across caller retries.
        let prior = completed.load(Ordering::SeqCst);
        let started = Instant::now();
        let positions = loop {
            let entries = ids.map(entry).into_iter().collect();
            match log.append_keyed(entries).await {
                Ok(positions) => break positions,
                Err(
                    Error::LogContentionRetry
                    | Error::LogContentionFailure
                    | Error::LogContentionDurable,
                ) if attempt < 16 => {
                    attempt += 1;
                    stats.retries += 1;
                    tokio::task::yield_now().await;
                }
                Err(e) => panic!("writer {writer}, round {round}: {e:?}"),
            }
        };
        let peers = completed.fetch_add(1, Ordering::SeqCst) - prior;
        stats.batches.push(started.elapsed());
        stats.max_peer_batches = stats.max_peer_batches.max(peers);
        // Retry one member separately while the other producers advance.
        let (key, data) = entry(ids[2]);
        assert_eq!(log.append_once(&key, data).await.unwrap(), positions[2]);
        tx.send(positions.try_into().unwrap()).await.unwrap();
    }
    log.close().await.unwrap();
    stats
}

async fn collect(
    storage: &Arc<Storage>,
    reader: &LogReader,
    limit: u64,
    snapshots: SnapshotOptions,
    stats: &mut profile::Profile,
) -> usize {
    let cutoff = LogPosition::from_offset(limit);
    reader
        .update_intrinsic_cursor(cutoff, limit, "replay", false)
        .await
        .unwrap();
    for attempt in 0..16 {
        let collector = open_with_profile(storage, "collector", Profile::Latency, snapshots).await;
        let result = stats.collect(&collector, cutoff).await;
        collector.close().await.unwrap();
        match result {
            Ok(()) => return attempt,
            Err(
                Error::LogContentionDurable
                | Error::LogContentionRetry
                | Error::LogContentionFailure
                | Error::GarbageCollectionPrecondition(_),
            ) => tokio::task::yield_now().await,
            Err(e) => panic!("collect through {limit}: {e:?}"),
        }
    }
    panic!("collection stalled at {limit}");
}

async fn workload(rounds: usize, snapshots: SnapshotOptions, mode: Workload) {
    let mut stats = profile::Profile::new();
    let requests = Requests::default();
    let endpoint = std::env::var("S3WAL_TEST_ENDPOINT").ok();
    let rtt_ms = Requests::configured_rtt_ms(endpoint.is_some()).unwrap();
    let prefix = format!("test-{}", uuid::Uuid::new_v4());
    let memory = Arc::new(object_store::memory::InMemory::new());
    let client = || {
        let disk = match &endpoint {
            Some(endpoint) => {
                crate::support::s3_store(endpoint.clone(), prefix.clone(), requests.clone())
            }
            None => memory.clone(),
        };
        crate::receipt_gc::measured(disk)
    };
    let (gate, storage) = client();
    let mut clients = vec![gate];
    let mut producers = JoinSet::new();
    let start = Arc::new(Barrier::new(WRITERS + 1));
    let completed = Arc::new(AtomicUsize::new(0));
    let mut reports = Vec::new();
    for writer in 0..WRITERS {
        let producer = if mode != Workload::Shared {
            let (gate, store) = client();
            clients.push(gate);
            store
        } else {
            storage.clone()
        };
        let log = open_with_profile(
            &producer,
            &format!("writer-{writer}"),
            Profile::MultiWriter,
            snapshots,
        )
        .await;
        // Normally bound the lead of faster writers during collection.
        // In the control, even the fastest writer can finish independently.
        let capacity = if mode == Workload::Unpaced { rounds } else { 1 };
        let (tx, rx) = mpsc::channel(capacity);
        let completed = completed.clone();
        let ready = start.clone();
        producers.spawn(async move {
            ready.wait().await;
            produce(log, writer, rounds, &completed, tx).await
        });
        reports.push(rx);
    }
    let reader = LogReader::open_classic(Default::default(), storage.clone(), PREFIX.into())
        .await
        .unwrap();
    let mut history = BTreeMap::new();
    let mut next = 1;
    let mut gc_retries = 0;
    let mut advances = 0;
    // Exclude setup and the final receipt audit from the HTTP and time samples.
    requests.take();
    requests.rtt_ms.store(rtt_ms.into(), Ordering::Relaxed);
    let started = Instant::now();
    start.wait().await;
    let mut oldest = 1;
    for round in 0..rounds {
        let mut shared = None;
        let mut limit = u64::MAX;
        for (writer, rx) in reports.iter_mut().enumerate() {
            let positions = rx.recv().await.unwrap();
            assert_eq!(
                *shared.get_or_insert(positions[0]),
                positions[0],
                "shared key moved"
            );
            let end = positions.iter().max().unwrap().offset() + 1;
            // Future claims by this writer can only start at or beyond
            // this end. Stay behind every writer's acknowledged progress.
            limit = limit.min(end);
            for (id, pos) in keys(round, writer).into_iter().zip(positions) {
                if let Some(previous) = history.insert(pos.offset(), id) {
                    assert_eq!(previous, id, "different keys at {pos:?}");
                }
            }
        }
        if round + 1 == rounds {
            limit = (rounds * KEYS_PER_ROUND) as u64 + 1;
            assert_eq!(reader.next_write_timestamp().await.unwrap().offset(), limit);
        } else if mode == Workload::Unpaced {
            continue;
        }
        assert!(limit > next);
        let mut replay = reader.replay_from(LogPosition::from_offset(next));
        while next < limit {
            let record = replay.try_next().await.unwrap().expect("missing record");
            assert_eq!(record.position.offset(), next);
            assert_eq!(record.data, entry(history[&next]).1, "wrong key at {next}");
            next += 1;
        }
        gc_retries += collect(&storage, &reader, limit, snapshots, &mut stats).await;
        let current = reader.oldest_timestamp().await.unwrap().offset();
        assert!((oldest..=limit).contains(&current));
        advances += usize::from(current > oldest);
        oldest = current;
    }
    let results = producers.join_all().await;
    let elapsed = started.elapsed();
    requests.rtt_ms.store(0, Ordering::Relaxed);
    let http = requests.take().iter().sum::<u64>();
    let added_ms = requests.delay_ns.load(Ordering::Relaxed) as f64 / 1e6 / http.max(1) as f64;
    if mode != Workload::Unpaced {
        assert!(advances > 1, "collection only progressed at shutdown");
    }
    assert_eq!(history.len(), rounds * KEYS_PER_ROUND);
    assert_eq!(reader.oldest_timestamp().await.unwrap().offset(), next);
    reader.scrub(Limits::UNLIMITED).await.unwrap();
    let remaining = storage.list_prefix(&format!("{PREFIX}/log")).await.unwrap();
    assert!(
        remaining.is_empty(),
        "retired fragments left behind: {remaining:?}"
    );

    // All fragments are retired. Receipts alone must reproduce the exact
    // positions, without publishing any more records.
    let audit = open_with_profile(&storage, "audit", Profile::Latency, snapshots).await;
    let stable = audit.manifest_and_witness().await.unwrap();
    let (positions, entries): (Vec<_>, Vec<_>) = history
        .into_iter()
        .map(|(pos, id)| (LogPosition::from_offset(pos), entry(id)))
        .unzip();
    for (expected, batch) in positions.chunks(32).zip(entries.chunks(32)) {
        assert_eq!(audit.append_keyed(batch.to_vec()).await.unwrap(), expected);
    }
    assert_eq!(stable, audit.manifest_and_witness().await.unwrap());
    assert_eq!(audit.append(vec![42]).await.unwrap().offset(), next);
    audit.close().await.unwrap();
    crate::receipt_gc::Gate::report(&clients);
    stats.report(if snapshots == SMALL_SNAPSHOTS {
        "small"
    } else {
        "default"
    });
    for producer in &results {
        eprintln!(
            "writer={} active_ms={:.2} max_ms={:.2} max_peer_batches={} retries={}",
            producer.writer,
            producer.batches.iter().sum::<Duration>().as_secs_f64() * 1000.0,
            producer.batches.iter().max().unwrap().as_secs_f64() * 1000.0,
            producer.max_peer_batches,
            producer.retries,
        );
    }
    let contention = results.iter().map(|s| s.retries).sum::<usize>();
    let mut batches: Vec<_> = results.into_iter().flat_map(|s| s.batches).collect();
    assert_eq!(batches.len(), WRITERS * rounds);
    batches.sort_unstable();
    let percentile_ms =
        |p: usize| batches[(batches.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    eprintln!(
        "rtt_ms={rtt_ms} added_ms={added_ms:.2} http={http} keys_per_s={:.3} batches={} batch_p50_ms={:.2} batch_p95_ms={:.2}",
        positions.len() as f64 / elapsed.as_secs_f64(),
        batches.len(), percentile_ms(50), percentile_ms(95),
    );
    eprintln!(
        "{WRITERS} writers, {rounds} rounds, {} keys, {} explicit single-key retries, \
         {advances} GC advances, {contention} batch retries on contention, \
         {gc_retries} GC retries in {elapsed:?}",
        positions.len(),
        WRITERS * rounds
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_keyed_writes_with_collection() {
    run(SMALL_SNAPSHOTS, Workload::Shared).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_keyed_independent_clients() {
    run(SMALL_SNAPSHOTS, Workload::Independent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_keyed_default_snapshots() {
    run(SnapshotOptions::default(), Workload::Shared).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_keyed_unpaced() {
    run(SMALL_SNAPSHOTS, Workload::Unpaced).await;
}

async fn run(snapshots: SnapshotOptions, mode: Workload) {
    let rounds = std::env::var("S3WAL_STRESS_ROUNDS").map_or(6, |n| n.parse().unwrap());
    assert!(rounds >= 3);
    tokio::time::timeout(
        std::time::Duration::from_secs(30 * rounds as u64),
        workload(rounds, snapshots, mode),
    )
    .await
    .expect("continuous workload stalled");
}
