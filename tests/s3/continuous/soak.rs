//! Keep all writers competing until the same deadline, then drain and verify.
use super::*;
use std::sync::OnceLock;

mod markers;
mod timings;

#[derive(Default)]
struct Window {
    completed: usize,
    last: Duration,
    max_gap: Duration,
    gap_start: Duration,
}

impl Window {
    // Include both edges of the window, even for a writer with no completions.
    fn observe(&mut self, at: Duration, duration: Duration) {
        if at <= duration {
            self.completed += 1;
            if at - self.last > self.max_gap {
                self.max_gap = at - self.last;
                self.gap_start = self.last;
            }
            self.last = at;
        }
    }

    fn longest_gap(&self, duration: Duration) -> (Duration, Duration) {
        let trailing = duration - self.last;
        if trailing > self.max_gap {
            (self.last, trailing)
        } else {
            (self.gap_start, self.max_gap)
        }
    }
}

#[derive(Default)]
struct Progress {
    window: Window,
    max_wait: Duration,
    append_time: Duration,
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
        progress.append_time += batch.latency;
        progress.max_wait = progress.max_wait.max(batch.latency);
        progress.peers = progress.peers.max(batch.peers);
        progress.retries += batch.retries;
        progress.positions.push(batch.positions);
        retry_member(&log, ids[2], batch.positions[2]).await;
    }
    log.close().await.unwrap();
    progress
}

// Keep the foreground HTTP counters and injected RTT independent of
// the two background clients. Each uses its own prefix and one fixed
// object. Dropping the JoinSet cancels both readers on a watchdog timeout.
async fn start_readers(
    ready: Arc<Barrier>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> JoinSet<usize> {
    let mut tasks = JoinSet::new();
    for _ in 0..2 {
        let store = Storage::new(crate::support::store_with_connector(
            object_store::client::ReqwestConnector::default(),
        ));
        let size = 256 * 1024;
        store
            .put_bytes(
                "load",
                vec![42; size],
                crate::pressure_api::storage::PutMode::Create.into(),
            )
            .await
            .unwrap();
        let ready = ready.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            ready.wait().await;
            let mut reads = 0;
            while !*stop.borrow() {
                let bytes = store.get("load").await.unwrap();
                assert_eq!(bytes.len(), size);
                reads += 1;
            }
            store.delete("load").await.unwrap();
            reads
        });
    }
    tasks
}

async fn soak(writers: usize, duration: Duration) {
    let delay = |name| {
        std::env::var(name)
            .ok()
            .map(|ms| Duration::from_millis(ms.parse().unwrap()))
    };
    let stale_delete_delay = delay("S3WAL_SOAK_STALE_DELETE_MS");
    let ticket_delete_delay = delay("S3WAL_SOAK_TICKET_DELETE_MS");
    let first_head_delay = delay("S3WAL_SOAK_HEAD_DELAY_MS");
    let profile_http = std::env::var("S3WAL_SOAK_PROFILE").as_deref() == Ok("1");
    let single_delete = std::env::var("S3WAL_SOAK_SINGLE_DELETE").as_deref() == Ok("1");
    if stale_delete_delay.is_some()
        || ticket_delete_delay.is_some()
        || first_head_delay.is_some()
        || profile_http
        || single_delete
    {
        assert!(
            std::env::var_os("S3WAL_TEST_ENDPOINT").is_some(),
            "ticket delays, delete controls and HTTP profiling require an S3 endpoint"
        );
    }
    let counts = Arc::new(crate::requests::WriterRequests {
        timings: profile_http.then(Default::default),
        stale_delete_delay,
        ticket_delete_delay,
        first_head_delay,
        ..Default::default()
    });
    let requests = Requests {
        writers: Some(counts.clone()),
        ..Default::default()
    };
    let (rtt, disk) = clients(requests.clone(), single_delete);
    let release = markers::Mode::configured();
    let trace = (std::env::var("S3WAL_SOAK_TICKET_TRACE").as_deref() == Ok("1")).then(|| {
        assert!(
            matches!(
                release,
                Some(markers::Mode::Background | markers::Mode::Manifest | markers::Mode::Paced)
            ),
            "ticket tracing requires background, manifest or paced release"
        );
        Arc::new(markers::trace::Trace::default())
    });
    let maintenance = release.map(|mode| (mode, disk()));
    if let Some((mode, store)) = &maintenance {
        markers::sweep(&**store, *mode).await.unwrap();
    }
    let client = || Arc::new(Storage::new(disk()));
    let storage = client();
    if stale_delete_delay.is_some() {
        storage
            .put_bytes(
                &format!("{PREFIX}/{}", crate::requests::STRANDED),
                vec![],
                crate::pressure_api::storage::PutMode::Create.into(),
            )
            .await
            .unwrap();
    }
    let pressure = std::env::var("S3WAL_SOAK_PRESSURE").as_deref() == Ok("1");
    let barrier = Arc::new(Barrier::new(writers + 1 + if pressure { 2 } else { 0 }));
    let (stop, rx) = tokio::sync::watch::channel(false);
    let readers = if pressure {
        assert!(
            std::env::var("S3WAL_TEST_ENDPOINT").is_ok_and(|s| s.starts_with("http://127.0.0.1:")),
            "use benchmarks/pressure.sh with disposable RustFS"
        );
        Some(start_readers(barrier.clone(), rx).await)
    } else {
        None
    };
    let start = Arc::new(OnceLock::new());
    let completed = Arc::new(AtomicUsize::new(0));
    let mut producers = JoinSet::new();
    for writer in 0..writers {
        let tickets = release.map(|mode| {
            let mut tickets = markers::Tickets::new(disk(), mode);
            tickets.trace = trace.as_ref().map(|t| t.client(writer));
            tickets
        });
        let writer_store = tickets
            .as_ref()
            .map_or_else(client, |t| Arc::new(Storage::new(Arc::new(t.clone()))));
        let log = open_with_profile(
            &writer_store,
            &format!("writer-{writer}"),
            Profile::MultiWriter,
            SMALL_SNAPSHOTS,
        )
        .await;
        let ready = barrier.clone();
        let start = start.clone();
        let completed = completed.clone();
        producers.spawn(profile::measure_writer(async move {
            ready.wait().await;
            let started = *start.get_or_init(Instant::now);
            let result = drive(log, writer, writers, &completed, started, duration).await;
            if let Some(tickets) = tickets {
                tickets.drain().await.unwrap();
                tickets.report(writer);
            }
            (writer, result)
        }));
    }
    requests.take();
    let take_writer_counts = || {
        [
            &counts.page_gets,
            &counts.page_unchanged,
            &counts.page_bytes,
            &counts.page_puts,
            &counts.page_conflicts,
            &counts.ticket_heads,
            &counts.create_conflicts,
            &counts.stale_deletes,
            &counts.delayed_ticket_deletes,
            &counts.total_us,
            &counts.slowest_us,
        ]
        .map(|n| n.swap(0, Ordering::Relaxed))
    };
    take_writer_counts();
    if let Some(times) = &counts.timings {
        times.lock().unwrap().clear();
    }
    requests.rtt_ms.store(rtt.into(), Ordering::Relaxed);
    barrier.wait().await;
    let results = producers.join_all().await;
    // Include the outstanding cleanup and its HTTP requests in the result.
    let swept = if let Some((mode, store)) = &maintenance {
        markers::sweep(&**store, *mode).await.unwrap()
    } else {
        0
    };
    let elapsed = start.get().unwrap().elapsed();
    if let Some(mode) = release {
        eprintln!("soak_release mode={mode:?} swept={swept}");
    }
    requests.rtt_ms.store(0, Ordering::Relaxed);
    let calls = requests.take();
    let http = calls.iter().sum::<u64>();
    let [gets, lists, deletes, other] = calls;
    let [page_gets, unchanged, bytes, page_puts, page_conflicts, ticket_heads, creates, stale_deletes, delayed_deletes, total_us, slowest_us] =
        take_writer_counts();
    assert!(unchanged <= page_gets && page_gets <= gets);
    assert!(page_puts + ticket_heads <= other && page_conflicts <= page_puts);
    assert!(creates <= page_conflicts);
    if stale_delete_delay.is_some() {
        assert!(stale_deletes > 0, "the stranded ticket was never cleared");
    }
    if let Some(delay) = ticket_delete_delay {
        assert!(delayed_deletes > 0, "no ticket deletion to delay");
        eprintln!(
            "soak_ticket_delete delay_ms={} attempts={delayed_deletes}",
            delay.as_millis()
        );
    }
    if let Some(delay) = first_head_delay {
        assert!(ticket_heads > 0, "no ticket HEAD to delay");
        eprintln!(
            "soak_head delay_ms={} finished={}",
            delay.as_millis(),
            u8::from(counts.head_delay_finished.load(Ordering::Relaxed))
        );
    }
    eprintln!("soak_latency total_us={total_us} slowest_us={slowest_us} create_conflicts={creates} stale_deletes={stale_deletes}");
    eprintln!("soak_pages gets={page_gets} unchanged={unchanged} bytes={bytes} puts={page_puts} conflicts={page_conflicts} ticket_heads={ticket_heads}");
    eprintln!("soak_requests gets={gets} lists={lists} deletes={deletes} other={other}");
    if let Some(readers) = readers {
        stop.send(true).unwrap();
        let counts = readers.join_all().await;
        assert!(counts.iter().all(|n| *n > 0));
        eprintln!(
            "soak_pressure readers=2 get_kib=256 reads={} elapsed_ms={}",
            counts.iter().sum::<usize>(),
            elapsed.as_millis()
        );
    }
    let mut history = BTreeMap::new();
    let mut shared = BTreeMap::new();
    let mut in_window = 0;
    let total = completed.load(Ordering::SeqCst);
    let mut admission = profile::Admission::default();
    let mut append = Duration::ZERO;
    for ((writer, result), stats) in results {
        admission.waits += stats.waits;
        admission.elapsed += stats.elapsed;
        admission.longest = admission.longest.max(stats.longest);
        admission.expired += stats.expired;
        admission.bypassed += stats.bypassed;
        append += result.append_time;
        in_window += result.window.completed;
        let (gap_start, gap) = result.window.longest_gap(duration);
        eprintln!(
            "soak_writer={writer} writers={writers} completed={} drained={} gap_ms={} \
             wait_ms={} peers={} retries={} gap_start_ms={}",
            result.window.completed,
            result.positions.len() - result.window.completed,
            gap.as_millis(),
            result.max_wait.as_millis(),
            result.peers,
            result.retries,
            gap_start.as_millis(),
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
    eprintln!("soak_admission waits={} admission_ms={} max_admission_ms={} append_ms={} ticket_timeouts={} admission_timeouts={}",
        admission.waits, admission.elapsed.as_millis(), admission.longest.map_or(0, |(d, ..)| d.as_millis()),
        append.as_millis(), admission.expired, admission.bypassed);
    if let Some(times) = &counts.timings {
        let rows = std::mem::take(&mut *times.lock().unwrap());
        timings::report(rows, &admission, http, total_us, slowest_us);
    }
    if let Some(trace) = trace {
        trace.report(*start.get().unwrap(), admission.expired);
    }
    assert!(total > 0, "no writer attempted a batch");
    assert!(
        storage
            .list_prefix(&format!("{PREFIX}/admission"))
            .await
            .unwrap()
            .is_empty(),
        "ticket left after all writers closed"
    );
    assert_eq!(history.len(), 2 * total + shared.len());
    let key_count = history.len();
    let reader = LogReader::open_classic(Default::default(), storage.clone(), PREFIX.into())
        .await
        .unwrap();
    let limit = key_count as u64 + 1;
    assert_eq!(
        crate::pressure_api::next_position(&reader)
            .await
            .unwrap()
            .offset(),
        limit
    );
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

#[cfg_attr(test, tokio::test(flavor = "multi_thread", worker_threads = 4))]
#[cfg_attr(
    test,
    ignore = "timed writer soak with a short smoke run under --include-ignored"
)]
pub(crate) async fn keyed_writer_soak() {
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
    for (seconds, count, start, gap) in [
        (vec![11], 0, 0, 10),
        (vec![7, 9], 2, 0, 7),
        (vec![1, 8, 10], 3, 1, 7),
        (vec![5, 10], 2, 0, 5),
        (vec![1, 2, 11], 2, 2, 8),
    ] {
        let mut window = Window::default();
        for at in seconds {
            window.observe(Duration::from_secs(at), duration);
        }
        assert_eq!(window.completed, count);
        assert_eq!(
            window.longest_gap(duration),
            (Duration::from_secs(start), Duration::from_secs(gap))
        );
    }
}
