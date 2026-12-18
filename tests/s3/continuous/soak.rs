//! Keep all writers competing until the same deadline, then drain and verify.
use super::*;
use std::sync::OnceLock;

#[derive(Default)]
struct Window {
    completed: usize,
    last: Duration,
    max_gap: Duration,
}

impl Window {
    // Include both edges of the window, even for a writer with no completions.
    fn observe(&mut self, at: Duration, duration: Duration) {
        if at <= duration {
            self.completed += 1;
            self.max_gap = self.max_gap.max(at - self.last);
            self.last = at;
        }
    }

    fn longest_gap(&self, duration: Duration) -> Duration {
        self.max_gap.max(duration - self.last)
    }
}

#[derive(Default)]
struct Progress {
    window: Window,
    max_wait: Duration,
    peers: usize,
    retries: usize,
    positions: Vec<[LogPosition; 3]>,
}

async fn drive(
    log: S3LogWriter,
    writer: usize,
    writers: usize,
    completed: &AtomicUsize,
    start: Instant,
    duration: Duration,
) -> Progress {
    let mut progress = Progress::default();
    while start.elapsed() < duration {
        let round = progress.positions.len();
        let ids = keys(round, writer, writers);
        // Keep retrying the same keys until success or the run's watchdog.
        let batch = append_batch(&log, ids, completed, usize::MAX)
            .await
            .unwrap_or_else(|e| panic!("writer {writer}, round {round}: {e:?}"));
        progress.window.observe(start.elapsed(), duration);
        progress.max_wait = progress.max_wait.max(batch.latency);
        progress.peers = progress.peers.max(batch.peers);
        progress.retries += batch.retries;
        progress.positions.push(batch.positions);
        retry_member(&log, ids[2], batch.positions[2]).await;
    }
    log.close().await.unwrap();
    progress
}

async fn soak(writers: usize, duration: Duration) {
    let requests = Requests::default();
    let (rtt, disk) = clients(requests.clone());
    let client = || Arc::new(Storage::new(disk()));
    let storage = client();
    let barrier = Arc::new(Barrier::new(writers + 1));
    let start = Arc::new(OnceLock::new());
    let completed = Arc::new(AtomicUsize::new(0));
    let mut producers = JoinSet::new();
    for writer in 0..writers {
        let log = open_with_profile(
            &client(),
            &format!("writer-{writer}"),
            Profile::MultiWriter,
            SMALL_SNAPSHOTS,
        )
        .await;
        let ready = barrier.clone();
        let start = start.clone();
        let completed = completed.clone();
        producers.spawn(async move {
            ready.wait().await;
            let started = *start.get_or_init(Instant::now);
            (
                writer,
                drive(log, writer, writers, &completed, started, duration).await,
            )
        });
    }
    requests.take();
    requests.rtt_ms.store(rtt.into(), Ordering::Relaxed);
    barrier.wait().await;
    let results = producers.join_all().await;
    let elapsed = start.get().unwrap().elapsed();
    requests.rtt_ms.store(0, Ordering::Relaxed);
    let http = requests.take().iter().sum::<u64>();
    let mut history = BTreeMap::new();
    let mut shared = BTreeMap::new();
    let mut in_window = 0;
    let total = completed.load(Ordering::SeqCst);
    for (writer, result) in results {
        in_window += result.window.completed;
        eprintln!(
            "soak_writer={writer} writers={writers} completed={} drained={} gap_ms={} \
             wait_ms={} peers={} retries={}",
            result.window.completed,
            result.positions.len() - result.window.completed,
            result.window.longest_gap(duration).as_millis(),
            result.max_wait.as_millis(),
            result.peers,
            result.retries,
        );
        for (round, positions) in result.positions.into_iter().enumerate() {
            assert_eq!(*shared.entry(round).or_insert(positions[0]), positions[0]);
            for (id, pos) in keys(round, writer, writers).into_iter().zip(positions) {
                if let Some(old) = history.insert(pos.offset(), id) {
                    assert_eq!(old, id, "different keys at {pos:?}");
                }
            }
        }
    }
    assert!(total > 0, "no writer attempted a batch");
    assert_eq!(history.len(), 2 * total + shared.len());
    let key_count = history.len();
    let reader = LogReader::open_classic(Default::default(), storage.clone(), PREFIX.into())
        .await
        .unwrap();
    let limit = key_count as u64 + 1;
    assert_eq!(reader.next_write_timestamp().await.unwrap().offset(), limit);
    check_replay(&reader, &history, 1, limit).await;
    collect(
        &storage,
        &reader,
        limit,
        SMALL_SNAPSHOTS,
        &mut profile::Profile::new(),
    )
    .await;
    audit(&storage, &reader, SMALL_SNAPSHOTS, history).await;
    eprintln!(
        "soak_writers={writers} seconds={} rtt_ms={rtt} completed={in_window} \
         batches={total} keys={key_count} http={http} drain_ms={}",
        duration.as_secs(),
        elapsed.saturating_sub(duration).as_millis(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timed writer soak with a short smoke run under --include-ignored"]
async fn keyed_writer_soak() {
    let seconds = std::env::var("S3WAL_SOAK_SECONDS").map_or(1, |s| s.parse::<u64>().unwrap());
    assert!(seconds > 0);
    let duration = Duration::from_secs(seconds);
    let selected = std::env::var("S3WAL_SOAK_WRITERS")
        .ok()
        .map(|n| n.parse::<usize>().unwrap());
    assert!(matches!(selected, None | Some(8 | 16 | 32)));
    for writers in [8, 16, 32] {
        if selected.is_some_and(|count| count != writers) {
            continue;
        }
        eprintln!("starting writers={writers} seconds={seconds}");
        tokio::time::timeout(duration + Duration::from_secs(180), soak(writers, duration))
            .await
            .unwrap_or_else(|_| panic!("stalled at {writers} writers"));
    }
}

#[test]
fn progress_includes_idle_edges_and_excludes_late_finishes() {
    let duration = Duration::from_secs(10);
    for (seconds, count, gap) in [
        (vec![11], 0, 10),
        (vec![7, 9], 2, 7),
        (vec![1, 8, 10], 3, 7),
        (vec![1, 2, 11], 2, 8),
    ] {
        let mut window = Window::default();
        for at in seconds {
            window.observe(Duration::from_secs(at), duration);
        }
        assert_eq!(window.completed, count);
        assert_eq!(window.longest_gap(duration), Duration::from_secs(gap));
    }
}
