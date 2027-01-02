//! Seeded overlapping batches and maintenance against a single in-memory log.
use crate::gc_recovery::{open, open_with_profile, PREFIX, SMALL_SNAPSHOTS};
use futures::{future::join_all, stream::BoxStream, TryStreamExt};
use object_store::{memory::InMemory, path::Path, *};
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use s3wal::low_level::{Limits, Storage};
use s3wal::{Error as WalError, LogPosition, Profile};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy)]
enum Fault {
    Fail,
    LoseAck,
    Cancel,
}

#[derive(Debug, Default)]
struct FaultCounts {
    failed_before_send: usize,
    lost_successful_reply: usize,
    cancelled: usize,
}

#[derive(Debug)]
struct Link {
    disk: Arc<InMemory>,
    rng: Mutex<StdRng>,
    fault: Mutex<Option<(usize, Fault)>>,
    cancelled: Notify,
    counts: Arc<Mutex<FaultCounts>>,
}

impl Link {
    fn new(disk: &Arc<InMemory>, rng: &mut StdRng, counts: &Arc<Mutex<FaultCounts>>) -> Arc<Self> {
        Arc::new(Self {
            disk: disk.clone(),
            rng: Mutex::new(StdRng::seed_from_u64(rng.gen())),
            fault: Mutex::default(),
            cancelled: Notify::new(),
            counts: counts.clone(),
        })
    }

    async fn delay(&self) {
        let turns = self.rng.lock().unwrap().gen_range(0..4);
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
    }

    fn arm(&self, rng: &mut StdRng, puts: usize) {
        let fault = *[Fault::Fail, Fault::LoseAck, Fault::Cancel]
            .choose(rng)
            .unwrap();
        *self.fault.lock().unwrap() = Some((rng.gen_range(1..=puts), fault));
    }

    async fn drive<T>(&self, call: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancelled.notified() => {
                self.counts.lock().unwrap().cancelled += 1;
                None
            },
            result = call => Some(result),
        }
    }

    fn next_fault(&self) -> Option<Fault> {
        let mut schedule = self.fault.lock().unwrap();
        let (remaining, _) = schedule.as_mut()?;
        *remaining -= 1;
        if *remaining == 0 {
            schedule.take().map(|(_, f)| f)
        } else {
            None
        }
    }
}

impl std::fmt::Display for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("seeded link")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Link {
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let timeout = || Error::Generic {
            store: "seeded link",
            source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
        };
        let fault = self.next_fault();
        self.delay().await;
        if matches!(fault, Some(Fault::Fail)) {
            self.counts.lock().unwrap().failed_before_send += 1;
            return Err(timeout());
        }
        let result = self.disk.put_opts(path, data, opts).await;
        self.delay().await;
        match fault {
            Some(Fault::LoseAck) if result.is_ok() => {
                self.counts.lock().unwrap().lost_successful_reply += 1;
                Err(timeout())
            }
            Some(Fault::Cancel) => {
                self.cancelled.notify_one();
                std::future::pending().await
            }
            _ => result,
        }
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.delay().await;
        let result = self.disk.get_opts(path, opts).await;
        self.delay().await;
        result
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.disk.put_multipart_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.disk.delete_stream(paths)
    }
    fn list(&self, path: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.disk.list(path)
    }
    async fn list_with_delimiter(&self, path: Option<&Path>) -> Result<ListResult> {
        self.disk.list_with_delimiter(path).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.disk.copy_opts(from, to, opts).await
    }
}

fn pos(n: usize) -> LogPosition {
    LogPosition::from_offset(n as u64)
}

pub(super) fn entry(id: u8) -> (String, Vec<u8>) {
    (format!("key-{id}"), vec![id])
}

// No assumptions about which concurrent operation wins. Index by both
// position and logical key. Retain the entire history across collections.
#[derive(Default)]
pub(super) struct Model {
    positions: Vec<Option<LogPosition>>,
    records: Vec<Option<u8>>,
}

impl Model {
    pub(super) fn resize(&mut self, end: usize) {
        self.positions.resize(end, None);
        self.records.resize(end, None);
    }

    pub(super) fn observe(&mut self, id: u8, at: LogPosition) {
        let index = usize::try_from(at.offset())
            .unwrap()
            .checked_sub(1)
            .unwrap();
        if let Some(old) = self.positions[id as usize].replace(at) {
            assert_eq!(old, at, "key {id} changed position");
        }
        if let Some(old) = self.records[index].replace(id) {
            assert_eq!(old, id, "position {at:?} changed key");
        }
    }

    pub(super) async fn check(
        &mut self,
        disk: Arc<dyn ObjectStore>,
        prefix: &str,
        lower: usize,
        upper: usize,
        complete: bool,
    ) {
        let reader = s3wal::open_reader(disk, prefix).await.unwrap();
        let info = reader.info().await.unwrap();
        let start = info.oldest_position.offset() as usize;
        assert!(
            (lower..=upper).contains(&start),
            "retained from {start}, expected {lower}..={upper}"
        );
        let mut next = start;
        let mut replay = reader.replay_from(pos(start));
        while let Some(record) = replay.try_next().await.unwrap() {
            assert_eq!(record.position, pos(next));
            assert_eq!(record.data.len(), 1);
            self.observe(record.data[0], record.position);
            next += 1;
        }
        assert_eq!(pos(next), info.next_position, "replay disagrees with info");
        assert!(
            self.records[next - 1..].iter().all(Option::is_none),
            "acknowledged record missing at {next}"
        );
        if complete {
            assert_eq!(next, self.records.len() + 1);
            assert!(self.positions.iter().all(Option::is_some));
            reader
                .into_low_level()
                .scrub(Limits::UNLIMITED)
                .await
                .unwrap();
        }
    }
}

fn transient(e: &WalError) -> bool {
    matches!(
        e,
        WalError::LogContentionRetry
            | WalError::LogContentionDurable
            | WalError::LogContentionFailure
    ) || matches!(e, WalError::StorageError(e) if matches!(e.as_ref(), Error::Generic { store: "seeded link", .. }))
}

async fn run(seed: u64, counts: &Arc<Mutex<FaultCounts>>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let disk = Arc::new(InMemory::new());
    let clean = Arc::new(Storage::new(disk.clone()));
    let mut model = Model::default();
    let mut first = 1;
    let mut cutoff = 1;
    for round in 0..5 {
        let base = model.records.len();
        let end = base + rng.gen_range(5..=12);
        model.resize(end);
        let collector_link = Link::new(&disk, &mut rng, counts);
        let collector = open(&Arc::new(Storage::new(collector_link.clone())), "gc").await;
        collector
            .reader(Default::default())
            .await
            .unwrap()
            .update_intrinsic_cursor(pos(cutoff), round + 1, "model", false)
            .await
            .unwrap();
        if rng.gen_bool(0.5) {
            collector_link.arm(&mut rng, 3);
        }

        let mut writers = Vec::new();
        // Each batch includes a common key, sometimes twice. Every new key
        // is offered at least once, even if its only caller gets interrupted.
        let mut batches = vec![vec![base as u8]; rng.gen_range(3..=5)];
        for id in base..end {
            let count = rng.gen_range(1..=batches.len());
            batches.shuffle(&mut rng);
            for batch in &mut batches[..count] {
                batch.push(id as u8);
            }
        }
        for (i, ids) in batches.iter_mut().enumerate() {
            if base > 0 {
                ids.push(rng.gen_range(0..base) as u8);
            }
            ids.shuffle(&mut rng);
            let link = Link::new(&disk, &mut rng, counts);
            // Only MultiWriter tries to move a displaced group together.
            let profile = match seed % 5 {
                0 => Profile::Latency,
                1 => Profile::MultiWriter,
                2 => [Profile::Latency, Profile::MultiWriter][i % 2],
                3 => Profile::Throughput,
                _ => [Profile::Latency, Profile::Throughput, Profile::MultiWriter][i % 3],
            };
            let writer = open_with_profile(
                &Arc::new(Storage::new(link.clone())),
                "client",
                profile,
                SMALL_SNAPSHOTS,
            )
            .await;
            if rng.gen_bool(0.7) {
                link.arm(&mut rng, ids.len() + 2);
            }
            writers.push((writer, link));
        }
        let calls = writers
            .iter()
            .zip(&batches)
            .map(|((writer, link), ids)| async move {
                let entries = ids.iter().copied().map(entry).collect();
                link.drive(writer.append_keyed(entries)).await
            });
        let compactor = Link::new(&disk, &mut rng, counts);
        compactor.arm(&mut rng, 3);
        let compact = Storage::new(compactor.clone());
        let peer = Storage::new(Link::new(&disk, &mut rng, counts));
        let sweep = Storage::new(Link::new(&disk, &mut rng, counts));
        let pause = rng.gen_range(0..30);
        let options = Default::default();
        let (results, gc, merge, other, cleanup) = tokio::join!(biased;
            join_all(calls),
            collector_link.drive(collector.garbage_collect(&options, None)),
            compactor.drive(s3wal::low_level::compact_receipts(&compact, PREFIX)),
            s3wal::low_level::compact_receipts(&peer, PREFIX),
            async {
                for _ in 0..pause { tokio::task::yield_now().await; }
                s3wal::low_level::cleanup_receipt_archive(&sweep, PREFIX).await
            },
        );
        if let Some(Err(e)) = gc {
            assert!(
                transient(&e) || matches!(e, WalError::GarbageCollectionPrecondition(_)),
                "round {round}, collection: {e:?}"
            );
        }
        for (operation, result) in [
            ("compaction", merge),
            ("peer compaction", Some(other)),
            ("cleanup", Some(cleanup)),
        ] {
            if let Some(Err(e)) = result {
                assert!(transient(&e), "round {round}, {operation}: {e:?}");
            }
        }
        for (result, ids) in results.into_iter().zip(&batches) {
            match result {
                None => (),
                Some(Err(e)) => assert!(transient(&e), "round {round}, {ids:?}: {e:?}"),
                Some(Ok(at)) => {
                    assert_eq!(at.len(), ids.len());
                    for (&id, position) in ids.iter().zip(at) {
                        model.observe(id, position);
                    }
                }
            }
        }
        drop(writers);
        drop(collector);
        // Opening a writer can publish an orphan. Check acknowledgements
        // against the visible log before either recovery or retries.
        model
            .check(disk.clone(), PREFIX, first, cutoff, false)
            .await;
        let audit = open(&clean, "audit").await;
        audit.garbage_collect(&options, None).await.unwrap();
        let mut ids: Vec<_> = (0..end as u8).collect();
        ids.shuffle(&mut rng);
        for &id in &ids {
            let (key, data) = entry(id);
            let at = audit.append_once(&key, data).await.unwrap();
            model.observe(id, at);
        }
        let (key, _) = entry(ids[0]);
        assert!(matches!(
            audit.append_once(&key, vec![255]).await,
            Err(WalError::IdempotencyConflict)
        ));
        model
            .check(disk.clone(), PREFIX, cutoff, cutoff, true)
            .await;
        first = cutoff;
        // Retire only a fully retried prefix at a fragment boundary.
        // Recovery of unresolved receipts during GC is tested in receipt_gc.
        cutoff = base + 1;
    }
    s3wal::low_level::compact_receipts(&clean, PREFIX)
        .await
        .unwrap();
    s3wal::low_level::cleanup_receipt_archive(&clean, PREFIX)
        .await
        .unwrap();
    let audit = open(&clean, "archive").await;
    let ids = (0..model.records.len() as u8).rev();
    let positions = audit
        .append_keyed(ids.clone().map(entry).collect())
        .await
        .unwrap();
    assert_eq!(positions.len(), model.records.len());
    for (id, at) in ids.zip(positions) {
        model.observe(id, at);
    }
    model.check(disk.clone(), PREFIX, first, first, true).await;
}

pub(super) fn seeds(default: u64) -> Vec<u64> {
    let seeds = match std::env::var("S3WAL_SEED") {
        Ok(value) => vec![value.parse().unwrap()],
        Err(_) => {
            (0..std::env::var("S3WAL_SEEDS").map_or(default, |n| n.parse().unwrap())).collect()
        }
    };
    assert!(!seeds.is_empty());
    seeds
}

#[tokio::test]
async fn overlapping_writers() {
    let counts = Arc::default();
    for seed in seeds(8) {
        eprintln!("S3WAL_SEED={seed}");
        tokio::time::timeout(std::time::Duration::from_secs(30), run(seed, &counts))
            .await
            .unwrap();
    }
    eprintln!("{:?}", counts.lock().unwrap());
}
