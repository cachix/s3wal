//! Compare formats over the same completed keys and keep the initial
//! tree as a control for changes in depth and leaf occupancy.
//! Every cold lookup gets a fresh writer cache and reuses the HTTP pool.
use super::distributed::{entries, key};
use super::*;
use futures::future::try_join_all;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

#[path = "../../../../tests/s3/client.rs"]
mod client;
#[path = "../../../../tests/s3/requests.rs"]
mod requests;
use requests::Requests;

mod stalls;

const BASE: u64 = 1_000_000;
const ADDED: u64 = (FOLD_AT - GROUP) as u64;

async fn add_runs(merge: &mut Merge<'_>, mut root: String, payload: &str) -> String {
    for start in (BASE..BASE + ADDED).step_by(GROUP) {
        root = merge
            .build(Some(root), entries(start, GROUP as u64, payload))
            .await
            .unwrap();
    }
    root
}

#[derive(Default)]
struct Samples {
    times: Vec<u128>,
    gets: usize,
    bytes: usize,
    http_gets: u64,
}

impl Samples {
    fn record(&mut self, time: u128, tree: &Tree<'_>, requests: &Requests) {
        let (gets, bytes) = tree.reads.take();
        let [http_gets, lists, deletes, other] = requests.take();
        assert_eq!([lists, deletes, other], [0; 3]);
        self.times.push(time);
        self.gets += gets;
        self.bytes += bytes;
        self.http_gets += http_gets;
    }

    fn report(mut self, layout: &str, kind: &str, cache: &str) {
        self.times.sort_unstable();
        let n = self.times.len();
        let percentile = |p: usize| self.times[(n * p).div_ceil(100) - 1];
        eprintln!(
            "lookup layout={layout} kind={kind} cache={cache} n={n} gets={} bytes={} http_gets={} p50_us={} p95_us={} p99_us={}",
            self.gets, self.bytes, self.http_gets, percentile(50), percentile(95), percentile(99)
        );
    }
}

#[tokio::test]
#[ignore = "builds a million-key receipt archive and measures cold lookups"]
async fn cold_receipt_lookups() {
    const N: u64 = 256;
    let rtt =
        Requests::configured_rtt_ms(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some()).unwrap();
    let requests = Requests::default();
    let store = Storage::new(client::store_with_connector(requests.clone()));
    let tree = Tree::new(&store, "log");
    let payload = hash(b"payload");
    let mut merge = Merge::new(&store, "log");
    let seed = merge.build(None, entries(0, BASE, &payload)).await.unwrap();
    let dir = tree.directory(&seed).await.unwrap();
    let direct = merge
        .build_tree(Some((seed.clone(), dir)), entries(BASE, ADDED, &payload))
        .await
        .unwrap();
    let buffered = add_runs(&mut merge, seed.clone(), &payload).await;
    let mut bloom = Merge::new(&store, "log");
    bloom.layout = Layout::Bloom;
    let bloom_root = add_runs(&mut bloom, seed.clone(), &payload).await;
    // Compare the previous packed layout with the same keys and probes.
    let mut uniform = Merge::new(&store, "log");
    uniform.layout = Layout::Uniform;
    let wide = uniform
        .build(None, entries(0, BASE, &payload))
        .await
        .unwrap();
    let previous = add_runs(&mut uniform, wide, &payload).await;
    let runs = ADDED as usize / GROUP;
    let layouts = [
        ("direct", direct, BASE + ADDED, 0),
        ("buffered", buffered, BASE + ADDED, runs),
        ("bloom", bloom_root, BASE + ADDED, runs),
        ("uniform", previous, BASE + ADDED, runs),
        ("seed", seed, BASE, 0),
    ];
    for (layout, id, keys, runs) in &layouts {
        let index = tree.index(id).await.unwrap();
        let size = store
            .head(&format!("{}{id}", tree.root))
            .await
            .unwrap()
            .size;
        eprintln!(
            "lookup layout={layout} keys={keys} runs={runs} base_level={} root_bytes={size} rtt_ms={rtt}",
            index.base.level
        );
        assert_eq!(index.runs.len(), *runs);
        if matches!(*layout, "bloom" | "buffered") {
            // A larger absent sample isolates filter positives from network
            // noise without issuing a page GET for each positive.
            let mut positives = 0;
            let mut probes = 0;
            for i in BASE + ADDED..BASE + ADDED + 100_000 {
                let k = key(i);
                for run in &index.runs {
                    if let Some(link) = run.directory.child(&k) {
                        probes += 1;
                        positives += usize::from(link.possible(&k));
                    }
                }
            }
            eprintln!("filters layout={layout} probes={probes} positives={positives}");
        }
    }
    requests.take();
    tree.reads.take();
    requests.rtt_ms.store(rtt.into(), Relaxed);
    for (kind, first, span) in [
        ("absent", BASE + ADDED, N),
        ("historical", 0, BASE),
        ("recent", BASE, ADDED),
    ] {
        // The seed does not contain recent keys.
        let cases = &layouts[..layouts.len() - usize::from(first == BASE)];
        let mut samples = layouts
            .each_ref()
            .map(|_| [Samples::default(), Samples::default()]);
        for i in 0..N {
            let at = first + i * span / N;
            let k = key(at);
            let expected = (at < BASE + ADDED).then(|| LogPosition::from_offset(at + 1));
            // Rotate the order for each key to share changing host load.
            for slot in 0..cases.len() {
                let j = (i as usize + slot) % cases.len();
                let cache = Archive::default();
                for sample in &mut samples[j] {
                    let id = cases[j].1.clone();
                    let start = Instant::now();
                    let found = cache.find(&tree, id, &k, &payload).await.unwrap();
                    sample.record(start.elapsed().as_micros(), &tree, &requests);
                    assert_eq!(found, expected);
                }
            }
        }
        for ((layout, ..), [cold, warm]) in cases.iter().zip(samples) {
            cold.report(layout, kind, "cold");
            warm.report(layout, kind, "warm");
        }
    }
}

// Isolate archive publication including the manifest race and retries.
// Each worker has its own cache and submits a full group. With two
// workers, half the keys overlap, just as when two listings overlap.
#[tokio::test]
#[ignore = "compares serial and batched checks on a million-key base"]
async fn concurrent_receipt_compaction() {
    let rtt =
        Requests::configured_rtt_ms(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some()).unwrap();
    let requests = Requests::default();
    let store = Storage::new(client::store_with_connector(requests.clone()));
    let mut seed = Merge::new(&store, "log");
    let payload = hash(b"payload");
    let root = seed.build(None, entries(0, BASE, &payload)).await.unwrap();
    let path = crate::manifest::manifest_path("log");
    let groups = [BASE, BASE + PAGE as u64].map(|start| entries(start, GROUP as u64, &payload));
    for trial in 0..5 {
        for workers in [1, 2] {
            for serial_checks in [trial % 2 == 0, trial % 2 != 0] {
                // Use a fresh root nonce. The runs fit without updating
                // any of the shared base directories.
                let index = seed.tree.index(&root).await.unwrap();
                let mut manifest = crate::Manifest::new_empty("compaction");
                manifest.receipt_archive = Some(seed.write_index(index).await.unwrap());
                store
                    .put_bytes(
                        &path,
                        crate::interfaces::s3::encode_manifest(&manifest).unwrap(),
                        Default::default(),
                    )
                    .await
                    .unwrap();
                let caches = groups.each_ref().map(|_| Archive {
                    serial_checks,
                    ..Default::default()
                });
                let proposals = groups[..workers]
                    .iter()
                    .zip(&caches)
                    .map(|(entries, cache)| {
                        publish(&store, "log", Change::Compact(entries, cache))
                    });
                requests.take();
                requests.rtt_ms.store(rtt.into(), Relaxed);
                let start = Instant::now();
                try_join_all(proposals).await.unwrap();
                let elapsed_us = start.elapsed().as_micros();
                requests.rtt_ms.store(0, Relaxed);
                let [gets, lists, deletes, other] = requests.take();
                assert_eq!(lists, 0);
                let unique = GROUP + (workers - 1) * PAGE;
                let width = if serial_checks { 1 } else { runs::CHECK_READS };
                eprintln!("compact trial={trial} workers={workers} width={width} unique={unique} rtt_ms={rtt} elapsed_us={elapsed_us} gets={gets} deletes={deletes} other={other}");

                let id = Archive::default()
                    .refresh(&store, "log")
                    .await
                    .unwrap()
                    .unwrap();
                let index = seed.tree.index(&id).await.unwrap();
                let mut expected = entries(BASE, unique as u64, &payload);
                for run in &index.runs {
                    for link in run.directory.children.values() {
                        for (key, value) in seed.page(&link.id).await.unwrap() {
                            assert!(link.possible(&key));
                            assert_eq!(expected.remove(&key), Some(value));
                        }
                    }
                }
                assert!(expected.is_empty());
                let prior = Archive::default()
                    .find(&seed.tree, id, &key(0), &payload)
                    .await
                    .unwrap();
                assert_eq!(prior, Some(LogPosition::from_offset(1)));
            }
        }
    }
}

const ARCHIVED: usize = 2 * GROUP;

fn record(i: usize) -> (String, Vec<u8>) {
    (format!("order-{i}"), (i as u64).to_be_bytes().to_vec())
}

// Restore a real log for each trial. Seed uploads and position checks
// run outside the timer, with the simulated network delay disabled.
struct SeedLog {
    objects: Vec<(String, Arc<Vec<u8>>)>,
    n: usize,
}

impl SeedLog {
    async fn build() -> Self {
        let n: usize = std::env::var("S3WAL_COMPACT_KEYS").map_or(2048, |s| s.parse().unwrap());
        Self::with_keys(n).await
    }

    async fn with_keys(n: usize) -> Self {
        assert!((1..=GROUP).contains(&n));
        let disk = Arc::new(object_store::memory::InMemory::new());
        let source = Storage::new(disk.clone());
        let log = crate::open(disk, "log").await.unwrap();
        for start in [0, GROUP] {
            log.append_keyed((start..start + GROUP).map(record).collect())
                .await
                .unwrap();
            assert_eq!(log.compact_receipts().await.unwrap(), GROUP);
        }
        let positions = log
            .append_keyed((ARCHIVED..ARCHIVED + n).map(record).collect())
            .await
            .unwrap();
        for (i, position) in positions.iter().enumerate() {
            assert_eq!(position.offset(), (ARCHIVED + i + 1) as u64);
        }
        log.close().await.unwrap();
        let mut objects = vec![];
        for path in source.list_prefix("log/").await.unwrap() {
            let bytes = source.get(&path).await.unwrap();
            objects.push((path, bytes));
        }
        Self { objects, n }
    }

    async fn restore(
        &self,
        connector: impl object_store::client::HttpConnector,
    ) -> Arc<dyn object_store::ObjectStore> {
        let client = client::store_with_connector(connector);
        let store = Storage::new(client.clone());
        for chunk in self.objects.chunks(32) {
            try_join_all(chunk.iter().map(|(path, bytes)| {
                store.put_bytes(path, bytes.to_vec(), PutMode::Create.into())
            }))
            .await
            .unwrap();
        }
        client
    }

    async fn verify(
        &self,
        client: Arc<dyn object_store::ObjectStore>,
        compacted: bool,
        appends: usize,
    ) {
        let store = Storage::new(client.clone());
        let mut remaining = 0;
        for path in store.list_prefix("log/idempotency/claims").await.unwrap() {
            let page = hot::Page::load(&store, &path).await.unwrap().unwrap();
            remaining += page.body.rows.len();
        }
        assert_eq!(remaining, if compacted { 0 } else { self.n });
        if compacted {
            let cache = Archive::default();
            for i in ARCHIVED..ARCHIVED + self.n {
                let (key, payload) = record(i);
                assert_eq!(
                    cache
                        .lookup(&store, "log", &hash(key.as_bytes()), &hash(&payload))
                        .await
                        .unwrap(),
                    Some(LogPosition::from_offset((i + 1) as u64))
                );
            }
        }
        let audit = crate::open(client, "log").await.unwrap();
        let first = ARCHIVED + self.n + 1;
        let mut stream = audit.replay_from(LogPosition::from_offset(first as u64));
        for i in 0..appends {
            let row = stream.try_next().await.unwrap().unwrap();
            assert_eq!(row.position.offset(), (first + i) as u64);
            assert_eq!(row.data, message(i));
        }
        assert!(stream.try_next().await.unwrap().is_none());
        for i in [0, ARCHIVED - 1, ARCHIVED, ARCHIVED + self.n - 1] {
            let (key, payload) = record(i);
            assert_eq!(
                audit.append_once(&key, payload).await.unwrap().offset(),
                i as u64 + 1
            );
        }
        assert!(matches!(
            audit.append_once(&record(ARCHIVED).0, vec![1]).await,
            Err(Error::IdempotencyConflict)
        ));
        audit.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "times individual S3 bulk deletes without a concurrent writer or compactor"]
async fn isolated_receipt_deletes() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    assert!(
        std::env::var_os("S3WAL_TEST_ENDPOINT").is_some(),
        "run via benchmarks/rustfs.sh"
    );
    assert_eq!(Requests::configured_rtt_ms(true).unwrap(), 0);
    // This backend-only comparison still measures one delete per key.
    // Use real single-row bytes and unique synthetic object names.
    let seed = SeedLog::with_keys(1).await;
    let (_, bytes) = seed
        .objects
        .iter()
        .find(|(path, data)| {
            path.strip_prefix("log/idempotency/claims/")
                .is_some_and(|id| {
                    hot::Rows::decode(id, data).is_ok_and(|page| page.rows.len() == 1)
                })
        })
        .unwrap();
    for (trial, n) in [256, 1000, 1000, 256].into_iter().enumerate() {
        let receipts = SeedLog {
            objects: (0..n)
                .map(|i: usize| {
                    (
                        format!("log/idempotency/v1/{}", hash(&i.to_be_bytes())),
                        bytes.clone(),
                    )
                })
                .collect(),
            n,
        };
        let requests = Requests {
            timeout: Some(Duration::from_secs(120)),
            ..Default::default()
        };
        let store = Storage::new(receipts.restore(requests.clone()).await);
        let keys = store.list_prefix("log").await.unwrap();
        assert_eq!(keys.len(), n);
        // Repeat the same request after verifying the keys are gone.
        // Wall-clock timestamps align the intervals with an optional server trace.
        for present in [true, false] {
            requests.take();
            let start_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_micros();
            let start = Instant::now();
            store.delete_many(&keys).await.unwrap();
            let elapsed_us = start.elapsed().as_micros();
            let end_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_micros();
            assert_eq!(
                requests.take(),
                [0, 0, 1, 0],
                "expected a single DeleteObjects attempt"
            );
            assert!(store.list_prefix("log").await.unwrap().is_empty());
            eprintln!("isolated trial={trial} keys={n} present={present} start_us={start_us} end_us={end_us} elapsed_us={elapsed_us}");
        }
    }
}

#[tokio::test]
#[ignore = "times listing, receipt reads, publication and retirement"]
async fn receipt_compaction_end_to_end() {
    let network = std::env::var_os("S3WAL_TEST_ENDPOINT").is_some();
    let rtt = Requests::configured_rtt_ms(network).unwrap();
    let seed = SeedLog::build().await;
    let n = seed.n;
    for trial in 0..3 {
        let times = Arc::new(requests::CompactionTimes::default());
        let requests = Requests {
            compaction: Some(times.clone()),
            ..Default::default()
        };
        let client = seed.restore(requests.clone()).await;
        let store = Storage::new(client.clone());
        requests.take();
        requests.rtt_ms.store(rtt.into(), Relaxed);
        let start = Instant::now();
        let retired = compact_receipts(&store, "log").await.unwrap();
        let stop = Instant::now();
        requests.rtt_ms.store(0, Relaxed);
        let [gets, lists, deletes, other] = requests.take();
        assert_eq!(retired, n);
        let elapsed_us = (stop - start).as_micros();
        let phases = if network {
            let publish = *times.publish.get().unwrap();
            let retire = *times.retire.get().unwrap();
            format!(
                " load_us={} publish_us={} retire_us={}",
                (publish - start).as_micros(),
                (retire - publish).as_micros(),
                (stop - retire).as_micros()
            )
        } else {
            String::new()
        };
        eprintln!("retirement trial={trial} keys={n} rtt_ms={rtt} elapsed_us={elapsed_us}{phases} gets={gets} lists={lists} deletes={deletes} other={other}");

        seed.verify(client, true, 0).await;
    }
}

fn message(i: usize) -> Vec<u8> {
    let mut payload = vec![0; 1024];
    payload[..8].copy_from_slice(&(i as u64).to_be_bytes());
    payload
}

#[tokio::test]
#[ignore = "measures append latency under receipt compaction"]
async fn append_during_compaction() {
    let network = std::env::var_os("S3WAL_TEST_ENDPOINT").is_some();
    let rtt = Requests::configured_rtt_ms(network).unwrap();
    let seed = SeedLog::build().await;
    // Balance order and predecessor across rounds. Zero is the idle control.
    let widths = [0, 8, 16, 32];
    for trial in 0..widths.len() {
        for step in [0, 1, 3, 2] {
            let reads = widths[(trial + step) % widths.len()];
            foreground_trial(&seed, trial, reads, rtt, None).await;
        }
    }
}

async fn foreground_trial(
    seed: &SeedLog,
    trial: usize,
    reads: usize,
    rtt: u16,
    trace: Option<Arc<stalls::Trace>>,
) -> Arc<dyn object_store::ObjectStore> {
    let n = seed.n;
    let requests = Requests::default();
    let client = match &trace {
        Some(t) => {
            seed.restore(stalls::Connector(requests.clone(), t.clone()))
                .await
        }
        None => seed.restore(requests.clone()).await,
    };
    let writer = crate::open(client.clone(), "log").await.unwrap();
    requests.take();
    requests.rtt_ms.store(rtt.into(), Relaxed);
    let done = std::cell::Cell::new(false);
    let start = Instant::now();
    if let Some(t) = &trace {
        t.start(start);
    }
    let compact = async {
        if reads == 0 {
            return 0;
        }
        let options = ReceiptCompactionOptions::default()
            .with_page_concurrency(NonZeroUsize::new(reads).unwrap());
        let job = writer.compact_receipts_with_options(options);
        let retired = stalls::COMPACTING.scope((), job).await.unwrap();
        let elapsed = start.elapsed().as_micros();
        done.set(true);
        assert_eq!(retired, n);
        elapsed
    };
    // One outstanding append. Include the last call even if it
    // finishes after compaction, so slow calls cannot disappear.
    let write = async {
        let mut calls = Vec::new();
        while !done.get() && (reads != 0 || calls.len() < 128) {
            let i = calls.len();
            let payload = message(i);
            let begin = Instant::now();
            let position = writer.append(payload).await.unwrap();
            calls.push((begin, Instant::now()));
            if let Some(t) = &trace {
                t.appended(calls.len());
            }
            assert_eq!(position.offset(), (ARCHIVED + n + i + 1) as u64);
        }
        calls
    };
    let (calls, compact_us) = tokio::join!(biased; write, compact);
    let elapsed_us = start.elapsed().as_micros();
    requests.rtt_ms.store(0, Relaxed);
    let [gets, lists, deletes, other] = requests.take();
    let appends = calls.len();
    assert!(appends > 0);
    if let Some(t) = &trace {
        t.report(trial, &calls);
    }
    writer.close().await.unwrap();
    seed.verify(client.clone(), reads != 0, appends).await;
    let mut samples: Vec<_> = calls.iter().map(|(a, b)| (*b - *a).as_micros()).collect();
    samples.sort_unstable();
    let percentile = |p: usize| samples[(appends * p).div_ceil(100) - 1];
    eprintln!("foreground trial={trial} reads={reads} keys={n} rtt_ms={rtt} compact_us={compact_us} elapsed_us={elapsed_us} appends={appends} p50_us={} p95_us={} p99_us={} max_us={} gets={gets} lists={lists} deletes={deletes} other={other}", percentile(50), percentile(95), percentile(99), percentile(100));
    eprintln!("samples_us={samples:?}");
    client
}
