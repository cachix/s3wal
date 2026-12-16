//! End-to-end workloads for the public s3wal API. See benchmarks/README.md for usage.
use std::future::Future;
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{future::try_join_all, TryStreamExt};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use rand::{rngs::StdRng, RngCore, SeedableRng};
use s3wal::{
    create_s3_factories, AppendOptions, AppendOutcome, Error, Limits, LogPosition,
    LogWriterOptions, ManifestRefresh, Profile, S3FragmentManagerFactory, S3LogWriter,
    S3ManifestManagerFactory,
};

mod cleanup;
mod contention;

// Use the same isolated prefixes and optional S3 endpoint as the S3 tests.
#[path = "../tests/s3/support.rs"]
mod support;

const PREFIX: &str = "bench";
const KIB: usize = 1024;
const MIB: usize = KIB * KIB;
const WARMUP: usize = 5;

fn payload(count: usize, size: usize) -> Vec<Vec<u8>> {
    let mut rng = StdRng::seed_from_u64(42);
    let mut records = vec![vec![0; size]; count];
    for record in &mut records {
        rng.fill_bytes(record);
    }
    records
}

// Count at the transport boundary so retries count as separate requests.
#[derive(Clone, Debug, Default)]
struct Requests {
    counts: Arc<[AtomicU64; 4]>,
    no_pool: bool,
    rtt_ms: Arc<AtomicU64>,
    delay_ns: Arc<AtomicU64>,
}

impl Requests {
    // Use the blocking pool for sub-millisecond sleep precision without
    // blocking a Tokio worker or serializing concurrent requests.
    async fn delay(&self, duration: Duration) {
        let start = Instant::now();
        tokio::task::spawn_blocking(move || std::thread::sleep(duration))
            .await
            .expect("latency timer panicked");
        self.delay_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    // GET, LIST, delete (including DeleteObjects), other.
    fn take(&self) -> [u64; 4] {
        self.counts.each_ref().map(|n| n.swap(0, Ordering::Relaxed))
    }
}

impl HttpConnector for Requests {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        let mut options = options.clone();
        if self.no_pool {
            options = options.with_pool_max_idle_per_host(0);
        }
        let client = ReqwestConnector::default().connect(&options)?;
        Ok(HttpClient::new(Meter {
            client,
            requests: self.clone(),
        }))
    }
}

#[derive(Debug)]
struct Meter {
    client: HttpClient,
    requests: Requests,
}

#[async_trait::async_trait]
impl HttpService for Meter {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let query = request.uri().query().unwrap_or_default();
        let has = |key| {
            query
                .split('&')
                .any(|pair| pair.split('=').next() == Some(key))
        };
        let index = match request.method().as_str() {
            "GET" if has("list-type") => 1,
            "GET" => 0,
            "DELETE" => 2,
            "POST" if has("delete") => 2,
            _ => 3,
        };
        self.requests.counts[index].fetch_add(1, Ordering::Relaxed);
        let manifest_put =
            request.method() == "PUT" && request.uri().path().ends_with("/manifest/MANIFEST");
        // Read once per attempt so both halves use the same setting, even
        // on errors and retries inside the object store client.
        let rtt_ms = self.requests.rtt_ms.load(Ordering::Relaxed);
        let half = Duration::from_millis(rtt_ms) / 2;
        if rtt_ms != 0 {
            self.requests.delay(half).await;
        }
        let response = self.client.execute(request).await;
        if rtt_ms != 0 {
            self.requests.delay(half).await;
        }
        match &response {
            Err(_) => contention::transport_error(),
            Ok(r) if r.status() == 412 => contention::precondition_failed(manifest_put),
            _ => {}
        }
        response
    }
}

struct Suite {
    requests: Option<Requests>,
    samples: usize,
    options: LogWriterOptions,
}

impl Suite {
    fn rtt_ms(&self) -> Result<u16, Box<dyn std::error::Error>> {
        let rtt_ms: u16 = std::env::var("S3WAL_BENCH_RTT_MS")
            .unwrap_or_else(|_| "0".into())
            .parse()?;
        if rtt_ms != 0 && self.requests.is_none() {
            return Err("S3WAL_BENCH_RTT_MS requires an S3 endpoint".into());
        }
        Ok(rtt_ms)
    }

    fn storage(&self) -> Arc<s3wal::Storage> {
        Arc::new(match &self.requests {
            Some(counter) => s3wal::Storage::new(support::store_with_connector(counter.clone())),
            None => support::storage(),
        })
    }

    fn factories(
        &self,
        storage: Arc<s3wal::Storage>,
        name: &str,
    ) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
        create_s3_factories(
            self.options.clone(),
            Default::default(),
            storage,
            PREFIX.into(),
            name.into(),
            Arc::new(()),
            Arc::new(()),
        )
    }

    async fn open(&self) -> Result<S3LogWriter, Error> {
        self.open_writer(self.storage(), "writer").await
    }

    async fn open_writer(
        &self,
        storage: Arc<s3wal::Storage>,
        name: &str,
    ) -> Result<S3LogWriter, Error> {
        let (fragments, manifests) = self.factories(storage, name);
        S3LogWriter::open_or_initialize(self.options.clone(), name, fragments, manifests, None)
            .await
    }

    async fn measure<F: Future<Output = Result<(), Error>>>(
        &self,
        name: &str,
        records: usize,
        payload_bytes: usize,
        mut prepare: impl FnMut(usize) -> F,
    ) -> Result<(), Error> {
        let mut times = Vec::with_capacity(self.samples);
        for i in 0..WARMUP + self.samples {
            if i == WARMUP {
                if let Some(counter) = &self.requests {
                    counter.take();
                    counter.delay_ns.store(0, Ordering::Relaxed);
                }
            }
            // Allocate input records before starting the timer.
            let operation = prepare(i);
            let start = Instant::now();
            operation.await?;
            let elapsed = start.elapsed();
            if i >= WARMUP {
                times.push(elapsed);
            }
        }
        times.sort_unstable();
        let percentile = |p: usize| times[(self.samples * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
        let rate = self.samples as f64 / times.iter().sum::<Duration>().as_secs_f64();
        print!(
            "{name:<28} {:>10.2} {:>10.2} {:>12.0} {:>12.0} {:>10.2}",
            percentile(50),
            percentile(95),
            rate,
            rate * records as f64,
            rate * payload_bytes as f64 / MIB as f64,
        );
        if let Some(counter) = &self.requests {
            let requests = counter.take().iter().sum::<u64>();
            let per_op = requests as f64 / self.samples as f64;
            print!(" {per_op:>10.3}");
            if records == 0 {
                print!(" {:>10}", "-");
            } else {
                print!(" {:>10.4}", per_op / records as f64);
            }
            if counter.rtt_ms.load(Ordering::Relaxed) != 0 {
                let added = counter.delay_ns.load(Ordering::Relaxed) as f64 / 1e6;
                print!(" {:>10.2}", added / requests.max(1) as f64);
            }
        }
        println!();
        Ok(())
    }

    async fn writes(
        &self,
        name: &str,
        mode: Write,
        count: usize,
        size: usize,
    ) -> Result<(), Error> {
        let writer = self.open().await?;
        let first = LogPosition::from_offset(1);
        let batch = payload(count, size);
        self.measure(name, count, count * size, |i| {
            mode.run(&writer, first + (i * count), batch.clone())
        })
        .await?;

        // Independently confirm the published range, including warm-up writes.
        let reader = writer
            .reader(Default::default())
            .await
            .expect("open reader");
        let end = first + ((self.samples + WARMUP) * count);
        assert_eq!(reader.next_write_timestamp().await?, end);
        writer.close().await
    }

    async fn keyed_writes(&self) -> Result<(), Error> {
        let storage = self.storage();
        let mut writer = self.open_writer(storage.clone(), "writer").await?;
        let first = LogPosition::from_offset(1);
        let count = WARMUP + self.samples;
        let keys: Vec<_> = (0..count).map(|i| format!("order-{i:08}")).collect();
        let data = payload(count, KIB);
        // Replay the same sequence of distinct keys, including warm-ups.
        // A successful retry is an operation but adds no records or bytes.
        for (name, added, reopen) in [
            ("append_once/new/1KiB", 1, false),
            ("append_once/retry/1KiB", 0, false),
            ("append_once/reopened/1KiB", 0, true),
        ] {
            if reopen {
                writer.close().await?;
                writer = self.open_writer(storage.clone(), "reopened").await?;
            }
            self.measure(name, added, added * KIB, |i| {
                let writer = &writer;
                let key = &keys[i];
                let record = data[i].clone();
                async move {
                    assert_eq!(writer.append_once(key, record).await?, first + i);
                    Ok(())
                }
            })
            .await?;
        }

        // Check the published log outside the timed region. Returning the
        // original positions would not, by itself, rule out duplicate writes.
        let mut replay = writer.replay_from(first);
        for (i, expected) in data.into_iter().enumerate() {
            let record = replay.try_next().await?.expect("missing keyed record");
            assert_eq!(record.position, first + i);
            assert_eq!(record.data, expected);
        }
        assert!(replay.try_next().await?.is_none(), "retry added a record");
        writer.close().await
    }

    async fn keyed_batches(&self, independent: bool) -> Result<(), Error> {
        const N: usize = 16;
        let writer = self.open().await?;
        let first = LogPosition::from_offset(1);
        let count = WARMUP + self.samples;
        let data = payload(count * N, KIB);
        if independent {
            self.measure("append_keyed/16x1KiB", N, N * KIB, |i| {
                let writer = &writer;
                let entries = data[i * N..(i + 1) * N]
                    .iter()
                    .enumerate()
                    .map(|(j, data)| (format!("order-{:08}", i * N + j), data.clone()))
                    .collect();
                async move {
                    let positions = writer.append_keyed(entries).await?;
                    assert_eq!(positions.len(), N);
                    for (j, at) in positions.into_iter().enumerate() {
                        assert_eq!(at, first + i * N + j);
                    }
                    Ok(())
                }
            })
            .await?;
        } else {
            self.measure("append_many_once/16x1KiB", N, N * KIB, |i| {
                let writer = &writer;
                let records = data[i * N..(i + 1) * N].to_vec();
                let key = format!("batch-{i:08}");
                async move {
                    let at = writer.append_many_once(&key, records).await?;
                    assert_eq!(at, first + i * N);
                    Ok(())
                }
            })
            .await?;
        }

        let reader = writer
            .reader(Default::default())
            .await
            .expect("open reader");
        assert_eq!(reader.scan(first, Limits::UNLIMITED).await?.len(), count);
        let mut replay = writer.replay_from(first);
        for (i, expected) in data.into_iter().enumerate() {
            let record = replay.try_next().await?.expect("missing batch record");
            assert_eq!(record.position, first + i);
            assert_eq!(record.data, expected);
        }
        assert!(replay.try_next().await?.is_none());
        writer.close().await
    }

    async fn mixed_keys(&self, reopen: bool) -> Result<(), Error> {
        const N: usize = 8;
        let storage = self.storage();
        let mut writer = self.open_writer(storage.clone(), "writer").await?;
        let first = LogPosition::from_offset(1);
        let count = WARMUP + self.samples;
        // The reopened writer sees a different set of old keys on every call.
        let seeded = if reopen { count * N } else { N };
        let data = payload(seeded + count * N, KIB);
        let entry = |j: usize| (format!("order-{j:08}"), data[j].clone());
        writer
            .append_keyed((0..seeded).map(entry).collect())
            .await?;
        let name = if reopen {
            writer.close().await?;
            writer = self.open_writer(storage, "reopened").await?;
            "keyed/8new+8cold"
        } else {
            "keyed/8new+8recent"
        };
        self.measure(name, N, N * KIB, |i| {
            let writer = &writer;
            let old = if reopen { i * N } else { 0 };
            let new = seeded + i * N;
            let entries = (0..N)
                .flat_map(|j| [entry(old + j), entry(new + j)])
                .collect();
            async move {
                let positions = writer.append_keyed(entries).await?;
                assert_eq!(positions.len(), N * 2);
                for j in 0..N {
                    assert_eq!(positions[2 * j], first + old + j);
                    assert_eq!(positions[2 * j + 1], first + new + j);
                }
                Ok(())
            }
        })
        .await?;

        let mut replay = writer.replay_from(first);
        for (i, expected) in data.into_iter().enumerate() {
            let record = replay.try_next().await?.expect("missing mixed record");
            assert_eq!(record.position, first + i);
            assert_eq!(record.data, expected);
        }
        assert!(replay.try_next().await?.is_none());
        writer.close().await
    }

    async fn reads(&self) -> Result<(), Error> {
        const FRAGMENTS: usize = 16;
        const BATCH: usize = 64;
        let writer = self.open().await?;
        let reader = writer
            .reader(Default::default())
            .await
            .expect("open reader");
        let stale = writer.manifest_and_witness().await?;
        let first = LogPosition::from_offset(1);
        let batch = payload(BATCH, KIB);
        for i in 0..FRAGMENTS {
            let start = writer.append_many(batch.clone()).await?;
            assert_eq!(start, first + (i * BATCH));
        }
        let current = writer.manifest_and_witness().await?;
        writer.close().await?;

        self.measure("refresh/unchanged", 0, 0, |_| async {
            assert!(matches!(
                reader.refresh_manifest(&current).await?,
                ManifestRefresh::Unchanged
            ));
            Ok(())
        })
        .await?;
        self.measure("refresh/changed", 0, 0, |_| async {
            let ManifestRefresh::Changed(updated) = reader.refresh_manifest(&stale).await? else {
                panic!("expected a changed manifest");
            };
            assert_eq!(updated.witness, current.witness);
            Ok(())
        })
        .await?;

        let fragments = reader.scan(first, Limits::UNLIMITED).await?;
        assert_eq!(fragments.len(), FRAGMENTS);
        let fragment = &fragments[0];
        let bytes = reader.read_bytes(fragment).await?;
        let (sum, records, _, _) = reader.parse_records(&bytes, first).await?;
        assert_eq!(sum, fragment.setsum);
        assert_eq!(records.len(), BATCH);
        assert_eq!(reader.parse_records_fast(&bytes, first).await?.0, records);

        self.measure("decode/64KiB/setsum", BATCH, BATCH * KIB, |_| async {
            black_box(reader.parse_records(&bytes, first).await?);
            Ok(())
        })
        .await?;
        self.measure("decode/64KiB/crc-only", BATCH, BATCH * KIB, |_| async {
            black_box(reader.parse_records_fast(&bytes, first).await?);
            Ok(())
        })
        .await?;

        self.measure(
            "replay/16x64KiB",
            FRAGMENTS * BATCH,
            FRAGMENTS * BATCH * KIB,
            |_| async {
                let mut next = first;
                for fragment in reader.scan(first, Limits::UNLIMITED).await? {
                    let (sum, records, _, _) = reader.read_records(&fragment).await?;
                    assert_eq!(sum, fragment.setsum);
                    assert_eq!(fragment.start, next);
                    next += records.len();
                    black_box(records);
                }
                assert_eq!(next, first + (FRAGMENTS * BATCH));
                Ok(())
            },
        )
        .await
    }
}

#[derive(Clone, Copy)]
enum Write {
    Single,
    Conditional,
    Batch,
    Concurrent,
}

impl Write {
    async fn run(
        self,
        writer: &S3LogWriter,
        start: LogPosition,
        mut records: Vec<Vec<u8>>,
    ) -> Result<(), Error> {
        match self {
            Self::Single => assert_eq!(writer.append(records.pop().unwrap()).await?, start),
            Self::Conditional => {
                let options = AppendOptions::default().with_required_fragment_start(start);
                let result = writer
                    .append_with_options_outcome(records.pop().unwrap(), Some(options))
                    .await?;
                assert_eq!(result, AppendOutcome::Committed(start));
            }
            Self::Batch => assert_eq!(writer.append_many(records).await?, start),
            Self::Concurrent => {
                let mut positions =
                    try_join_all(records.into_iter().map(|r| writer.append(r))).await?;
                positions.sort_unstable();
                for (i, position) in positions.into_iter().enumerate() {
                    assert_eq!(position, start + i);
                }
            }
        }
        Ok(())
    }
}

const PRODUCER_WORKERS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Workload {
    Standard,
    Idempotency,
    Cleanup,
    Contention,
    Sustained,
    Mixed,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // cargo test --all-targets also executes harness-free bench binaries.
    if !std::env::args().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let mut modes = std::env::args().filter_map(|arg| match arg.as_str() {
        "--idempotency" => Some(Workload::Idempotency),
        "--cleanup" => Some(Workload::Cleanup),
        "--contention" => Some(Workload::Contention),
        "--sustained" => Some(Workload::Sustained),
        "--mixed" => Some(Workload::Mixed),
        _ => None,
    });
    let mode = modes.next().unwrap_or(Workload::Standard);
    if modes.next().is_some() {
        return Err(
            "select only one of --idempotency, --cleanup, --contention, --sustained or --mixed"
                .into(),
        );
    }
    // Preserve the single-threaded scheduler for historical comparisons.
    let mut runtime = if matches!(mode, Workload::Sustained | Workload::Mixed) {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder.worker_threads(PRODUCER_WORKERS);
        builder
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    runtime.enable_all().build()?.block_on(benchmark(mode))
}

async fn benchmark(mode: Workload) -> Result<(), Box<dyn std::error::Error>> {
    let quick = std::env::args().any(|arg| arg == "--quick");
    let contention = mode == Workload::Contention;
    if !matches!(
        mode,
        Workload::Contention | Workload::Mixed | Workload::Idempotency
    ) && std::env::var_os("S3WAL_BENCH_RTT_MS").is_some()
    {
        return Err("S3WAL_BENCH_RTT_MS requires --contention, --mixed or --idempotency".into());
    }
    if !contention && std::env::var_os("S3WAL_BENCH_WRITERS").is_some() {
        return Err("S3WAL_BENCH_WRITERS requires --contention".into());
    }
    let refresh_before_recovery = std::env::args().any(|arg| arg == "--refresh-before-recovery");
    if refresh_before_recovery && !contention {
        return Err("--refresh-before-recovery requires --contention".into());
    }
    let adaptive = std::env::args().any(|arg| arg == "--adaptive-refresh");
    if adaptive && refresh_before_recovery {
        return Err("select either --adaptive-refresh or --refresh-before-recovery".into());
    }
    if adaptive && (!contention || std::env::var_os("S3WAL_TEST_ENDPOINT").is_none()) {
        return Err("--adaptive-refresh requires --contention and an S3 endpoint".into());
    }
    let profile = std::env::args().any(|arg| arg == "--profile");
    let no_pool = std::env::args().any(|arg| arg == "--no-pool");
    if profile && !contention {
        return Err("--profile requires --contention".into());
    }
    if no_pool && (!profile || std::env::var_os("S3WAL_TEST_ENDPOINT").is_none()) {
        return Err("--no-pool requires --profile and an S3 endpoint".into());
    }
    let (quick_samples, full_samples) = match mode {
        Workload::Standard | Workload::Idempotency => (5, 100),
        Workload::Cleanup => (3, 20),
        Workload::Contention => (32, 256),
        Workload::Sustained => (128, 2048),
        Workload::Mixed => (3, 24),
    };
    let samples = if quick { quick_samples } else { full_samples };
    let selection = std::env::var("S3WAL_BENCH_PROFILE").unwrap_or_else(|_| "latency".into());
    let policy = match selection.as_str() {
        "latency" => Profile::Latency,
        "throughput" => Profile::Throughput,
        "multi_writer" => Profile::MultiWriter,
        _ => return Err("S3WAL_BENCH_PROFILE must be latency, throughput or multi_writer".into()),
    };
    let mut options = LogWriterOptions::from(policy);
    options.test_refresh(refresh_before_recovery);
    let yield_override = std::env::var("S3WAL_BENCH_YIELD_AFTER").ok();
    if let Some(burst) = &yield_override {
        if !contention {
            return Err("S3WAL_BENCH_YIELD_AFTER requires --contention".into());
        }
        options.test_yield_after(burst.parse()?);
    }
    let throttle = options.test_fragment_throttle();
    if let Ok(interval) = std::env::var("S3WAL_BENCH_INTERVAL_US") {
        throttle.batch_interval_us = interval.parse()?;
        if throttle.batch_interval_us == 0 {
            // Explicit zero also removes the default rate limit for CPU comparisons.
            throttle.throughput = 1_000_000;
        }
    }
    let interval = throttle.batch_interval_us;
    let throughput = throttle.throughput;
    println!("writer_profile={selection} batch_interval_us={interval} refresh_before_recovery={refresh_before_recovery} yield_override={}",
        yield_override.as_deref().unwrap_or("none"));
    let requests = std::env::var_os("S3WAL_TEST_ENDPOINT").map(|_| Requests {
        no_pool,
        ..Requests::default()
    });
    let suite = Suite {
        samples,
        options,
        requests,
    };
    let backend = if suite.requests.is_some() {
        "S3"
    } else {
        "memory"
    };
    if mode == Workload::Mixed {
        return suite.mixed(backend, if quick { 1 } else { 2 }).await;
    }
    if mode == Workload::Sustained {
        return suite.sustained(backend, if quick { 64 } else { 128 }).await;
    }
    if contention {
        let retry_us = std::env::var("S3WAL_BENCH_RETRY_US")
            .unwrap_or_else(|_| "0".into())
            .parse()?;
        suite
            .contention(
                backend,
                if quick { 8 } else { 16 },
                retry_us,
                profile,
                adaptive,
            )
            .await?;
        return Ok(());
    }
    if mode == Workload::Cleanup {
        suite
            .cleanup(backend, if quick { 1 } else { WARMUP })
            .await?;
        return Ok(());
    }
    let rtt_ms = suite.rtt_ms()?;
    if let Some(counter) = &suite.requests {
        counter.rtt_ms.store(rtt_ms.into(), Ordering::Relaxed);
    }
    println!("backend={backend} samples={samples} warmup={WARMUP} batch_interval_us={interval} fragment_limit_per_s={throughput} rtt_ms={rtt_ms}");
    print!(
        "{:<28} {:>10} {:>10} {:>12} {:>12} {:>10}",
        "workload", "p50 us", "p95 us", "ops/s", "records/s", "MiB/s"
    );
    if suite.requests.is_some() {
        print!(" {:>10} {:>10}", "HTTP/op", "HTTP/rec");
        if rtt_ms != 0 {
            print!(" {:>10}", "added_ms");
        }
    }
    println!();
    suite.writes("append/1KiB", Write::Single, 1, KIB).await?;
    suite.keyed_writes().await?;
    suite.keyed_batches(false).await?;
    suite.keyed_batches(true).await?;
    suite.mixed_keys(false).await?;
    suite.mixed_keys(true).await?;
    if mode == Workload::Idempotency {
        return Ok(());
    }
    suite
        .writes("conditional/1KiB", Write::Conditional, 1, KIB)
        .await?;
    suite
        .writes("conditional/1MiB", Write::Conditional, 1, MIB)
        .await?;
    suite.writes("batch/64x1KiB", Write::Batch, 64, KIB).await?;
    suite
        .writes("concurrent/16x1KiB", Write::Concurrent, 16, KIB)
        .await?;
    suite.reads().await?;
    Ok(())
}
