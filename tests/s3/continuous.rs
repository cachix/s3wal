//! Independent keyed producers with a concurrent replay and collection loop.
mod profile;
pub(crate) mod soak;
#[cfg(test)]
mod wide;

use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use crate::pressure_api::{
    oldest_position, Limits, LogReader, S3LogWriter, SnapshotOptions, Storage,
};
use futures::TryStreamExt;
use s3wal::{Error, LogPosition, Profile};
use tokio::{
    sync::{mpsc, Barrier},
    task::JoinSet,
};

use crate::requests::Requests;
use crate::writer_setup::{open_with_profile, PREFIX, SMALL_SNAPSHOTS};

const WRITERS: usize = 4;

fn keys_per_round(writers: usize) -> usize {
    1 + 2 * writers
}

fn entry(id: usize) -> (String, Vec<u8>) {
    (format!("order-{id}"), (id as u64).to_be_bytes().to_vec())
}

fn keys(round: usize, writer: usize, writers: usize) -> [usize; 3] {
    let shared = round * keys_per_round(writers);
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

struct Batch {
    positions: [LogPosition; 3],
    latency: Duration,
    peers: usize,
    retries: usize,
}

async fn append_batch(
    log: &S3LogWriter,
    ids: [usize; 3],
    completed: &AtomicUsize,
    retry_limit: usize,
) -> Result<Batch, Error> {
    let mut retries = 0;
    // At most one batch per producer is in flight. Any completions
    // since this load belong to peers, even across caller retries.
    let prior = completed.load(Ordering::SeqCst);
    let started = Instant::now();
    loop {
        let entries = ids.map(entry).into_iter().collect();
        match log.append_keyed(entries).await {
            Ok(positions) => {
                let peers = completed.fetch_add(1, Ordering::SeqCst) - prior;
                return Ok(Batch {
                    positions: positions.try_into().unwrap(),
                    latency: started.elapsed(),
                    peers,
                    retries,
                });
            }
            Err(
                Error::LogContentionRetry
                | Error::LogContentionFailure
                | Error::LogContentionDurable,
            ) if retries < retry_limit => {
                retries += 1;
                tokio::task::yield_now().await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn retry_member(log: &S3LogWriter, id: usize, position: LogPosition) {
    let (key, data) = entry(id);
    assert_eq!(log.append_once(&key, data).await.unwrap(), position);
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
        let ids = keys(round, writer, WRITERS);
        let batch = append_batch(&log, ids, completed, 16)
            .await
            .unwrap_or_else(|e| panic!("writer {writer}, round {round}: {e:?}"));
        stats.batches.push(batch.latency);
        stats.retries += batch.retries;
        stats.max_peer_batches = stats.max_peer_batches.max(batch.peers);
        retry_member(&log, ids[2], batch.positions[2]).await;
        tx.send(batch.positions).await.unwrap();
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

async fn audit(
    storage: &Arc<Storage>,
    reader: &LogReader,
    snapshots: SnapshotOptions,
    history: BTreeMap<u64, usize>,
) {
    let next = history.len() as u64 + 1;
    assert_eq!(oldest_position(reader).await.unwrap().offset(), next);
    reader.scrub(Limits::UNLIMITED).await.unwrap();
    let remaining = storage.list_prefix(&format!("{PREFIX}/log")).await.unwrap();
    assert!(
        remaining.is_empty(),
        "retired fragments left behind: {remaining:?}"
    );

    // All fragments are retired. Receipts alone must reproduce the exact
    // positions, without publishing any more records.
    let audit = open_with_profile(storage, "audit", Profile::Latency, snapshots).await;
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
}

// Each S3 client has a separate connection pool but uses the same prefix.
// In memory the backing store itself must be shared.
fn clients(
    requests: Requests,
    single_delete: bool,
) -> (u16, impl Fn() -> Arc<dyn object_store::ObjectStore>) {
    let endpoint = std::env::var("S3WAL_TEST_ENDPOINT").ok();
    let rtt_ms = Requests::configured_rtt_ms(endpoint.is_some()).unwrap();
    let prefix = format!("test-{}", uuid::Uuid::new_v4());
    let memory = Arc::new(object_store::memory::InMemory::new());
    let client = move || -> Arc<dyn object_store::ObjectStore> {
        match &endpoint {
            Some(url) => crate::support::s3_store_with_deletes(
                url.clone(),
                prefix.clone(),
                requests.clone(),
                single_delete,
            ),
            None => memory.clone(),
        }
    };
    (rtt_ms, client)
}

async fn check_replay(reader: &LogReader, history: &BTreeMap<u64, usize>, start: u64, limit: u64) {
    let mut replay = reader.replay_from(LogPosition::from_offset(start));
    for offset in start..limit {
        let record = replay.try_next().await.unwrap().expect("missing record");
        assert_eq!(record.position.offset(), offset);
        assert_eq!(
            record.data,
            entry(history[&offset]).1,
            "wrong key at {offset}"
        );
    }
}

#[cfg(test)]
async fn workload(rounds: usize, snapshots: SnapshotOptions, mode: Workload) {
    let mut stats = profile::Profile::new();
    let requests = Requests::default();
    let (rtt_ms, disk) = clients(requests.clone(), false);
    let client = || crate::receipt_gc::measured(disk());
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
            for (id, pos) in keys(round, writer, WRITERS).into_iter().zip(positions) {
                if let Some(previous) = history.insert(pos.offset(), id) {
                    assert_eq!(previous, id, "different keys at {pos:?}");
                }
            }
        }
        if round + 1 == rounds {
            limit = (rounds * keys_per_round(WRITERS)) as u64 + 1;
            assert_eq!(reader.next_position().await.unwrap().offset(), limit);
        } else if mode == Workload::Unpaced {
            continue;
        }
        assert!(limit > next);
        check_replay(&reader, &history, next, limit).await;
        next = limit;
        gc_retries += collect(&storage, &reader, limit, snapshots, &mut stats).await;
        let current = reader.oldest_position().await.unwrap().offset();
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
    assert_eq!(history.len(), rounds * keys_per_round(WRITERS));
    let key_count = history.len();
    audit(&storage, &reader, snapshots, history).await;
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
        key_count as f64 / elapsed.as_secs_f64(),
        batches.len(), percentile_ms(50), percentile_ms(95),
    );
    eprintln!(
        "{WRITERS} writers, {rounds} rounds, {} keys, {} explicit single-key retries, \
         {advances} GC advances, {contention} batch retries on contention, \
         {gc_retries} GC retries in {elapsed:?}",
        key_count,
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

#[cfg(test)]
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
