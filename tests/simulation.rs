//! Deterministic I/O interleavings against the real writer, reader and GC.
//! S3WAL_SEED=42 cargo test --test simulation -- --nocapture
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::{stream::BoxStream, TryStreamExt};
use object_store::{memory::InMemory, path::Path, *};
use rand::{rngs::StdRng, Rng, SeedableRng};
use s3wal::open;
use s3wal::Writer;
use s3wal::{LogPosition, Record};
use tokio::sync::Notify;

#[path = "common/receipts.rs"]
mod receipts;
use receipts::live_receipts;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Write {
    Claim,
    Fragment,
    Manifest,
    Commit,
}

#[derive(Clone, Copy, Debug)]
struct Cut {
    write: Write,
    after: bool,
    timeout: bool,
}

impl Cut {
    fn uploaded(self) -> bool {
        matches!(self.write, Write::Manifest | Write::Commit)
            || (self.write == Write::Fragment && self.after)
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Request {
    Get,
    Put(Write),
    ListCursors,
}

#[derive(Debug, Default)]
struct Network {
    disk: Arc<InMemory>,
    offline_reads: AtomicBool,
    offline_writes: AtomicBool,
    hold_gets: AtomicBool,
    held: std::sync::atomic::AtomicUsize,
    requests: Mutex<Vec<Request>>,
    cut: Mutex<Option<Cut>>,
    paused: Notify,
    resume: Notify,
    pause_receipt: AtomicBool,
    receipt_read: Notify,
    release_receipt: Notify,
    unchanged_pages: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Display for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("simulated network")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Network {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if self.offline_writes.load(Ordering::Relaxed) {
            return Err(disconnected());
        }
        let write = if path.as_ref().contains("/idempotency/") {
            if matches!(opts.mode, PutMode::Create) {
                Write::Claim
            } else {
                Write::Commit
            }
        } else if path.as_ref().ends_with(".s3wal") {
            Write::Fragment
        } else if path.as_ref().ends_with("/MANIFEST") {
            Write::Manifest
        } else {
            return self.disk.put_opts(path, payload, opts).await;
        };
        self.requests.lock().unwrap().push(Request::Put(write));
        let cut = {
            let mut scheduled = self.cut.lock().unwrap();
            scheduled.take_if(|cut| cut.write == write)
        };
        let Some(cut) = cut else {
            return self.disk.put_opts(path, payload, opts).await;
        };
        let mut put = self.disk.put_opts(path, payload, opts);
        let stored = if cut.after {
            Some((&mut put).await?)
        } else {
            None
        };
        self.paused.notify_one();
        self.resume.notified().await;
        if cut.timeout {
            return Err(Error::Generic {
                store: "simulated network",
                source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
            });
        }
        match stored {
            Some(result) => Ok(result),
            None => put.await,
        }
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        if self.offline_reads.load(Ordering::Relaxed) {
            return Err(disconnected());
        }
        if self.hold_gets.load(Ordering::Relaxed) && path.as_ref().ends_with(".s3wal") {
            self.held.fetch_add(1, Ordering::Relaxed);
            self.resume.notified().await;
        }
        self.requests.lock().unwrap().push(Request::Get);
        let result = self.disk.get_opts(path, opts).await;
        if path.as_ref().contains("/idempotency/claims/")
            && matches!(&result, Err(Error::NotModified { .. }))
        {
            self.unchanged_pages.fetch_add(1, Ordering::Relaxed);
        }
        let result = result?;
        if path.as_ref().contains("/idempotency/")
            && self.pause_receipt.swap(false, Ordering::Relaxed)
        {
            self.receipt_read.notify_one();
            self.release_receipt.notified().await;
        }
        Ok(result)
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
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        if prefix.is_some_and(|p| p.as_ref().ends_with("/cursor")) {
            self.requests.lock().unwrap().push(Request::ListCursors);
        }
        self.disk.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.disk.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.disk.copy_opts(from, to, opts).await
    }
}

fn disconnected() -> Error {
    Error::Generic {
        store: "partitioned client",
        source: std::io::Error::from(std::io::ErrorKind::NotConnected).into(),
    }
}

fn pos(offset: usize) -> LogPosition {
    LogPosition::from_offset(offset as u64)
}

async fn collect(log: &Writer, from: usize) {
    log.reader()
        .into_low_level()
        .update_intrinsic_cursor(pos(from), from as u64, "model", false)
        .await
        .unwrap();
    log.garbage_collect().await.unwrap();
}

#[tokio::test]
async fn info_reads_one_fresh_manifest_for_format_and_both_positions() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    let reader = s3wal::open_reader(store.clone(), "log").await.unwrap();
    writer.append(vec![1]).await.unwrap();
    writer.append(vec![2]).await.unwrap();
    collect(&writer, 2).await;
    store.requests.lock().unwrap().clear();

    let info = reader.info().await.unwrap();
    assert_eq!(info.oldest_position, pos(2));
    assert_eq!(info.next_position, pos(3));
    assert_eq!(info.storage_format, s3wal::StorageFormat::V6);
    assert_eq!(*store.requests.lock().unwrap(), [Request::Get]);
}

#[tokio::test]
async fn collection_reads_the_registry_without_listing_cursors() {
    let store = Arc::new(Network::default());
    let log = open(store.clone(), "log").await.unwrap();
    for i in 1..=4 {
        log.append(vec![i]).await.unwrap();
    }
    store.requests.lock().unwrap().clear();
    collect(&log, 3).await;
    assert!(!store
        .requests
        .lock()
        .unwrap()
        .contains(&Request::ListCursors));
    let reader = log.reader();
    assert_eq!(reader.oldest_position().await.unwrap(), pos(3));
}

async fn simulate(seed: u64) {
    let store = Arc::new(Network::default());
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model = Vec::new();
    let mut first = 1;
    let mut keys = Vec::new();
    // Visit every side of every PUT, varying the other writer and failure mode.
    for step in 0..8 {
        let cut = Cut {
            write: [
                Write::Claim,
                Write::Fragment,
                Write::Manifest,
                Write::Commit,
            ][step / 2],
            after: step % 2 == 1,
            timeout: rng.gen(),
        };
        let crash = rng.gen_bool(0.33);
        let same = rng.gen_bool(0.4);
        let key = format!("k{step}");
        let data = vec![step as u8];
        let peer = if same {
            key.clone()
        } else {
            format!("other{step}")
        };
        let peer_data = if same {
            data.clone()
        } else {
            vec![step as u8 + 100]
        };
        let before = model.len() + 1;
        let expected = pos(before + usize::from(!same && !cut.uploaded()));
        let peer_position = pos(before + usize::from(!same && cut.uploaded()));

        let writer = open(store.clone(), "log").await.unwrap();
        *store.cut.lock().unwrap() = Some(cut);
        let mut delayed = Box::pin(writer.append_once(&key, data.clone()));
        tokio::select! {
            biased;
            result = &mut delayed => panic!("seed={seed} step={step} missed {cut:?}: {result:?}"),
            _ = store.paused.notified() => {}
        }
        // Opening another writer can recover an uploaded but unpublished slot.
        let other = open(store.clone(), "log").await.unwrap();
        let observed = other.append_once(&peer, peer_data.clone()).await.unwrap();
        assert_eq!(observed, peer_position, "seed={seed} step={step} {cut:?}");
        if crash {
            drop(delayed);
        } else {
            store.resume.notify_one();
            match delayed.await {
                Ok(actual) => assert_eq!(actual, expected, "seed={seed} step={step}"),
                Err(s3wal::Error::StorageError(_)) if cut.timeout => {}
                Err(err) => panic!("seed={seed} step={step} {cut:?}: {err:?}"),
            }
        }
        drop(writer);
        drop(other);
        let recovered = open(store.clone(), "log").await.unwrap();
        assert_eq!(
            recovered.append_once(&key, data.clone()).await.unwrap(),
            expected
        );
        if !same {
            model.push(Record {
                position: peer_position,
                data: peer_data,
            });
        }
        model.push(Record {
            position: expected,
            data: data.clone(),
        });
        model.sort_by_key(|r| r.position);
        keys.push((key, data, expected));
        if rng.gen_bool(0.5) && first < model.len() {
            first = rng.gen_range(first + 1..=model.len());
            collect(&recovered, first).await;
        }
        let (key, data, expected) = &keys[rng.gen_range(0..keys.len())];
        assert_eq!(
            recovered.append_once(key, data.clone()).await.unwrap(),
            *expected
        );
        let replay = recovered
            .replay_from(pos(first))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            replay,
            model[first - 1..],
            "seed={seed} step={step} {cut:?}"
        );
        recovered.close().await.unwrap();
        if rng.gen_bool(0.35) {
            s3wal::low_level::compact_receipts(
                &s3wal::low_level::Storage::new(store.clone()),
                "log",
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn seeded_recovery() {
    let seeds = match std::env::var("S3WAL_SEED") {
        Ok(value) => vec![value.parse().expect("S3WAL_SEED must be a u64")],
        Err(_) => {
            (0..std::env::var("S3WAL_SEEDS").map_or(16, |v| v.parse::<u64>().unwrap())).collect()
        }
    };
    assert!(!seeds.is_empty());
    for seed in seeds {
        eprintln!("S3WAL_SEED={seed}");
        simulate(seed).await;
    }
}

async fn crash_before_receipt_completion() -> Arc<Network> {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let mut pending = Box::pin(writer.append_once("lost", vec![42]));
    tokio::select! {
        result = &mut pending => panic!("missed cut: {result:?}"),
        _ = store.paused.notified() => {}
    }
    drop(pending);
    drop(writer);
    store
}

#[tokio::test]
async fn unresolved_key_is_never_reissued_after_gc() {
    let store = crash_before_receipt_completion().await;
    let recovered = open(store, "log").await.unwrap();
    recovered.append(vec![2]).await.unwrap();
    collect(&recovered, 2).await;
    assert_eq!(
        recovered.append_once("lost", vec![42]).await.unwrap(),
        pos(1)
    );
    assert_eq!(
        recovered
            .replay_from(pos(2))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn low_level_collection_completes_the_last_pending_receipt() {
    use s3wal::low_level::{Garbage, ManifestManager, ManifestPublisher, Storage};

    let store = crash_before_receipt_completion().await;
    let collector = open(store.clone(), "log").await.unwrap();
    collector
        .reader()
        .into_low_level()
        .update_intrinsic_cursor(pos(2), 2, "model", false)
        .await
        .unwrap();
    let prepared = collector.prepare_collection(None).await.unwrap().unwrap();

    // An independent publisher must repair the receipt even when the
    // planned manifest will contain no remaining fragments.
    let manager = ManifestManager::new(
        Default::default(),
        Default::default(),
        Arc::new(Storage::new(store.clone())),
        "log".into(),
        "publisher".into(),
        Arc::new(()),
        Arc::new(()),
    )
    .await
    .unwrap();
    let plan = Garbage::new(&manager.latest().manifest, &(), &manager, pos(2))
        .await
        .unwrap()
        .unwrap();
    manager.apply_garbage(plan).await.unwrap();
    collector.finish_collection(&prepared).await.unwrap();
    collector.close().await.unwrap();

    let recovered = open(store, "log").await.unwrap();
    assert_eq!(recovered.reader().oldest_position().await.unwrap(), pos(2));
    assert_eq!(
        recovered.append_once("lost", vec![42]).await.unwrap(),
        pos(1)
    );
    assert_eq!(recovered.reader().next_position().await.unwrap(), pos(2));
}

#[tokio::test]
async fn delayed_create_after_collection_cannot_resurrect_a_slot() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Fragment,
        after: false,
        timeout: false,
    });
    let mut delayed = Box::pin(writer.append_once("late", vec![42]));
    tokio::select! {
        result = &mut delayed => panic!("missed cut: {result:?}"),
        _ = store.paused.notified() => {}
    }
    let peer = open(store.clone(), "log").await.unwrap();
    peer.append(vec![42]).await.unwrap();
    peer.append(vec![7]).await.unwrap();
    collect(&peer, 2).await;
    store.resume.notify_one();
    assert_eq!(delayed.await.unwrap(), pos(3));
    let restarted = open(store, "log").await.unwrap();
    assert_eq!(
        restarted.append_once("late", vec![42]).await.unwrap(),
        pos(3)
    );
    restarted.cleanup_retired_fragments().await.unwrap();
    assert_eq!(restarted.append(vec![8]).await.unwrap(), pos(4));
    let records = restarted
        .replay_from(pos(2))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        records,
        [
            Record {
                position: pos(2),
                data: vec![7]
            },
            Record {
                position: pos(3),
                data: vec![42]
            },
            Record {
                position: pos(4),
                data: vec![8]
            }
        ]
    );
}

const NEW_KEY_REQUESTS: [Request; 6] = [
    Request::Get,
    Request::Put(Write::Claim),
    Request::Get,
    Request::Put(Write::Fragment),
    Request::Put(Write::Manifest),
    Request::Put(Write::Commit),
];

#[tokio::test]
async fn uncontended_claims_need_four_puts_and_recent_retries_only_read() {
    use Request::{Get, Put};
    use Write::Claim;
    let store = Arc::new(Network::default());
    let take = || std::mem::take(&mut *store.requests.lock().unwrap());
    let writer = open(store.clone(), "log").await.unwrap();
    take();
    for i in 1..=3 {
        let key = format!("order-{i}");
        let at = writer.append_once(&key, vec![i as u8]).await.unwrap();
        assert_eq!(at, pos(i));
        assert_eq!(take(), NEW_KEY_REQUESTS);
        assert_eq!(writer.append_once(&key, vec![i as u8]).await.unwrap(), at);
        assert_eq!(take(), [Get]);
    }
    writer.close().await.unwrap();
    let reopened = open(store.clone(), "log").await.unwrap();
    take();
    assert_eq!(
        reopened.append_once("order-1", vec![1]).await.unwrap(),
        pos(1)
    );
    assert_eq!(take(), [Get, Put(Claim), Get]);
    assert!(matches!(
        reopened.append_once("order-1", vec![4]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(take(), [Get]);
    assert_eq!(reopened.append_once("next", vec![4]).await.unwrap(), pos(4));
    assert_eq!(take(), NEW_KEY_REQUESTS);
}

#[tokio::test]
async fn retries_revalidate_shared_pages_and_follow_changes() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    let entries = vec![("order-10", vec![1]), ("order-19", vec![2])];
    let positions = writer.append_keyed(entries.clone()).await.unwrap();
    let reads = || std::mem::take(&mut *store.requests.lock().unwrap());
    let reused = || store.unchanged_pages.load(Ordering::Relaxed);
    reads();
    assert_eq!(writer.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(reads(), [Request::Get]);
    assert_eq!(reused(), 1);

    // A neighbor changes the page ETag. A single conditional GET must
    // fetch and cache the new version before it can serve another retry.
    let peer = open(store.clone(), "log").await.unwrap();
    assert_eq!(peer.append_once("order-12", vec![3]).await.unwrap(), pos(3));
    reads();
    assert_eq!(
        writer.append_once("order-10", vec![1]).await.unwrap(),
        pos(1)
    );
    assert_eq!(reads(), [Request::Get]);
    assert_eq!(reused(), 1);
    assert!(matches!(
        writer.append_once("order-19", vec![9]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(reads(), [Request::Get]);
    assert_eq!(reused(), 2);

    store.offline_reads.store(true, Ordering::Relaxed);
    assert!(writer.append_once("order-10", vec![1]).await.is_err());
    store.offline_reads.store(false, Ordering::Relaxed);
    assert_eq!(peer.compact_receipts().await.unwrap(), 3);
    assert_eq!(
        writer.append_once("order-10", vec![1]).await.unwrap(),
        pos(1)
    );
    assert_eq!(reused(), 2);
}

#[tokio::test]
async fn stale_view_reconciles_with_published_batch_and_refreshes_for_next_key() {
    let store = Arc::new(Network::default());
    let stale = open(store.clone(), "log").await.unwrap();
    let other = open(store.clone(), "log").await.unwrap();
    other.append_many(vec![vec![42], vec![7]]).await.unwrap();
    assert_eq!(stale.append_once("fresh", vec![42]).await.unwrap(), pos(3));
    store.requests.lock().unwrap().clear();
    assert_eq!(stale.append_once("other", vec![8]).await.unwrap(), pos(4));
    assert_eq!(*store.requests.lock().unwrap(), NEW_KEY_REQUESTS);
    let records = stale
        .replay_from(pos(1))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        records.into_iter().map(|r| r.data).collect::<Vec<_>>(),
        [vec![42], vec![7], vec![42], vec![8]]
    );
}

#[tokio::test]
async fn every_profile_refreshes_before_claiming_new_keys_after_gc() {
    use s3wal::Profile::{Latency, MultiWriter, Throughput};

    for profile in [Latency, Throughput, MultiWriter] {
        let store = Arc::new(Network::default());
        let client = || {
            s3wal::builder(store.clone(), "log")
                .writer_id("peer")
                .profile(profile)
                .open()
        };
        let single = client().await.unwrap();
        let atomic = client().await.unwrap();
        let batch = client().await.unwrap();
        let other = open(store.clone(), "log").await.unwrap();
        other.append(vec![42]).await.unwrap();
        other.append(vec![7]).await.unwrap();
        collect(&other, 2).await;
        store.requests.lock().unwrap().clear();

        assert_eq!(single.append_once("new", vec![42]).await.unwrap(), pos(3));
        assert_eq!(
            *store.requests.lock().unwrap(),
            NEW_KEY_REQUESTS,
            "{profile:?}"
        );
        let records = vec![vec![3], vec![4]];
        let entries = vec![("a", vec![5]), ("b", vec![6])];
        assert_eq!(
            atomic
                .append_many_once("pair", records.clone())
                .await
                .unwrap(),
            pos(4)
        );
        assert_eq!(
            batch.append_keyed(entries.clone()).await.unwrap(),
            [pos(6), pos(7)]
        );
        let audit = open(store, "log").await.unwrap();
        assert_eq!(audit.append_once("new", vec![42]).await.unwrap(), pos(3));
        assert_eq!(
            audit.append_many_once("pair", records).await.unwrap(),
            pos(4)
        );
        assert_eq!(audit.append_keyed(entries).await.unwrap(), [pos(6), pos(7)]);
        assert_eq!(audit.append(vec![8]).await.unwrap(), pos(8));
        assert_eq!(audit.cleanup_retired_fragments().await.unwrap(), 0);
        let retained = audit
            .replay_from(pos(2))
            .map_ok(|r| r.data[0])
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(retained, [7, 42, 3, 4, 5, 6, 8]);
    }
}

#[tokio::test]
async fn losing_every_fragment_race_is_still_retryable() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    let peer = open(store.disk.clone(), "log").await.unwrap();
    let mut append = Box::pin(writer.append(vec![4]));
    for n in 1..=3 {
        *store.cut.lock().unwrap() = Some(Cut {
            write: Write::Fragment,
            after: false,
            timeout: false,
        });
        tokio::select! {
            result = &mut append => panic!("missed race {n}: {result:?}"),
            _ = store.paused.notified() => {}
        }
        assert_eq!(peer.append(vec![n]).await.unwrap(), pos(n as usize));
        store.resume.notify_one();
    }
    assert_eq!(
        append.await.unwrap_err().retry_advice(),
        s3wal::RetryAdvice::Retry
    );
    assert_eq!(writer.append(vec![4]).await.unwrap(), pos(4));
}

#[tokio::test]
async fn evicted_key_still_uses_the_durable_receipt() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    for i in 0..257 {
        writer.append_once(&i.to_string(), vec![1]).await.unwrap();
        store.requests.lock().unwrap().clear();
    }
    assert_eq!(writer.append_once("0", vec![1]).await.unwrap(), pos(1));
    assert_eq!(
        *store.requests.lock().unwrap(),
        [Request::Get, Request::Get]
    );
}

#[tokio::test]
async fn atomic_and_independent_batches_have_distinct_request_costs() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    let take = || std::mem::take(&mut *store.requests.lock().unwrap());
    take();
    let data: Vec<_> = (0..16).map(|i| vec![i]).collect();
    assert_eq!(
        writer
            .append_many_once("batch", data.clone())
            .await
            .unwrap(),
        pos(1)
    );
    use Request::{Get, Put};
    use Write::{Claim, Commit, Fragment, Manifest};
    assert_eq!(take(), NEW_KEY_REQUESTS);
    let entries: Vec<_> = data
        .into_iter()
        .enumerate()
        .map(|(i, d)| (format!("{i}"), d))
        .collect();
    let positions = writer.append_keyed(entries.clone()).await.unwrap();
    assert_eq!(positions, (17..33).map(pos).collect::<Vec<_>>());
    let ops = take();
    // The sixteen keys occupy twelve distinct digest pages.
    assert_eq!(ops.len(), 28);
    assert_eq!(ops[0], Get);
    // One claim updates the page already occupied by the atomic batch.
    assert_eq!(
        ops[1..13].iter().filter(|op| **op == Put(Claim)).count(),
        11
    );
    assert_eq!(
        ops[1..13].iter().filter(|op| **op == Put(Commit)).count(),
        1
    );
    assert_eq!(ops[13..16], [Get, Put(Fragment), Put(Manifest)]);
    assert!(ops[16..].iter().all(|op| *op == Put(Commit)));
    assert_eq!(writer.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(take().len(), 12);
}

#[tokio::test]
async fn interrupt_every_stage_of_atomic_and_independent_batches() {
    for write in [
        Write::Claim,
        Write::Fragment,
        Write::Manifest,
        Write::Commit,
    ] {
        for after in [false, true] {
            for (crash, timeout) in [(false, false), (true, false), (false, true)] {
                for atomic in [false, true] {
                    let cut = Cut {
                        write,
                        after,
                        timeout,
                    };
                    exercise_batch_race(cut, crash, atomic).await;
                }
            }
        }
    }
}

async fn exercise_batch_race(cut: Cut, crash: bool, atomic: bool) {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    let entries = vec![("a", vec![1]), ("b", vec![1]), ("c", vec![2])];
    let data = vec![vec![1], vec![1], vec![2]];
    *store.cut.lock().unwrap() = Some(cut);
    let mut delayed = Box::pin(async {
        if atomic {
            let at = writer.append_many_once("batch", data.clone()).await?;
            Ok(vec![at, at + 1u64, at + 2u64])
        } else {
            writer.append_keyed(entries.clone()).await
        }
    });
    tokio::select! {
        result = &mut delayed => panic!("missed cut {cut:?}: {result:?}"),
        _ = store.paused.notified() => {}
    }
    let other = open(store.clone(), "log").await.unwrap();
    let b = if atomic {
        other.append_many_once("batch", data.clone()).await.unwrap() + 1u64
    } else {
        other.append_once("b", vec![1]).await.unwrap()
    };
    assert_eq!(
        b,
        if atomic || cut.uploaded() {
            pos(2)
        } else {
            pos(1)
        }
    );
    let observed = if crash {
        drop(delayed);
        None
    } else {
        store.resume.notify_one();
        match delayed.await {
            Ok(positions) => Some(positions),
            Err(s3wal::Error::StorageError(_)) if cut.timeout => None,
            Err(err) => panic!("atomic={atomic} {cut:?}: {err:?}"),
        }
    };
    drop(writer);
    drop(other);
    let recovered = open(store, "log").await.unwrap();
    let positions = if atomic {
        let start = recovered
            .append_many_once("batch", data.clone())
            .await
            .unwrap();
        vec![start, start + 1u64, start + 2u64]
    } else {
        recovered.append_keyed(entries.clone()).await.unwrap()
    };
    assert_eq!(positions[1], b);
    if let Some(observed) = observed {
        assert_eq!(observed, positions);
    }
    let mut sorted = positions.clone();
    sorted.sort();
    assert_eq!(sorted, [pos(1), pos(2), pos(3)]);
    let replay = recovered
        .replay_from(pos(1))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(replay.len(), 3);
    for (i, (key, bytes)) in entries.into_iter().enumerate() {
        let at = positions[i];
        assert_eq!(replay[(at.offset() - 1) as usize].data, bytes);
        if !atomic {
            assert_eq!(recovered.append_once(key, bytes).await.unwrap(), at);
        }
    }
    assert_eq!(recovered.append(vec![99]).await.unwrap(), pos(4));
}

#[tokio::test]
async fn overlapping_groups_resolve_partial_claims_after_restart() {
    let store = Arc::new(Network::default());
    let left = open(store.clone(), "log").await.unwrap();
    let right = open(store.clone(), "log").await.unwrap();
    let group = |start: u8| {
        (start..start + 20)
            .map(|i| (format!("key-{i}"), vec![i]))
            .collect::<Vec<_>>()
    };
    // Pause after the first group owns all 20 claims. The other group
    // encounters a mix of existing and new claims in its first 16 PUTs.
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Fragment,
        after: false,
        timeout: false,
    });
    let mut a = tokio::spawn(async move { left.append_keyed(group(0)).await.unwrap() });
    tokio::select! {
        result = &mut a => panic!("missed fragment upload: {result:?}"),
        _ = store.paused.notified() => {}
    }
    let b = right.append_keyed(group(10)).await.unwrap();
    store.resume.notify_one();
    let a = a.await.unwrap();
    drop(right);
    assert_eq!(a[10..], b[..10]);
    let reopened = open(store, "log").await.unwrap();
    let replay = reopened
        .replay_from(pos(1))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(replay.len(), 30);
    for (i, at) in a.iter().chain(&b[10..]).enumerate() {
        assert_eq!(replay[(at.offset() - 1) as usize].data, vec![i as u8]);
    }
}

#[tokio::test]
async fn collection_completes_unresolved_members_of_a_shared_fragment() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Manifest,
        after: true,
        timeout: false,
    });
    let entries = vec![("pending", vec![42]), ("resolved", vec![42])];
    let mut delayed = Box::pin(writer.append_keyed(entries));
    tokio::select! {
        result = &mut delayed => panic!("missed manifest publication: {result:?}"),
        _ = store.paused.notified() => {}
    }
    drop(delayed);
    drop(writer);
    let peer = open(store.clone(), "log").await.unwrap();
    assert_eq!(
        peer.append_once("resolved", vec![42]).await.unwrap(),
        pos(2)
    );
    assert_eq!(peer.append(vec![3]).await.unwrap(), pos(3));
    collect(&peer, 3).await;
    drop(peer);
    let reopened = open(store, "log").await.unwrap();
    assert_eq!(
        reopened.append_once("resolved", vec![42]).await.unwrap(),
        pos(2)
    );
    assert_eq!(
        reopened.append_once("pending", vec![42]).await.unwrap(),
        pos(1)
    );
    assert_eq!(reopened.append(vec![4]).await.unwrap(), pos(4));
}

#[tokio::test]
async fn mixed_batches_only_publish_fresh_distinct_keys() {
    use Request::{Get, Put};
    use Write::{Claim, Commit, Fragment, Manifest};
    for reopen in [false, true] {
        let store = Arc::new(Network::default());
        let mut writer = open(store.clone(), "log").await.unwrap();
        let old: Vec<_> = (0..8).map(|i| (format!("old-{i}"), vec![i])).collect();
        writer.append_keyed(old.clone()).await.unwrap();
        if reopen {
            drop(writer);
            writer = open(store.clone(), "log").await.unwrap();
        }
        let mut mixed = Vec::new();
        let mut expected = Vec::new();
        for (i, entry) in old.iter().enumerate() {
            mixed.push(entry.clone());
            mixed.push((format!("new-{i}"), vec![i as u8]));
            expected.extend([pos(i + 1), pos(i + 9)]);
        }
        mixed.extend_from_within(0..4);
        expected.extend_from_within(0..4);
        let take = || std::mem::take(&mut *store.requests.lock().unwrap());
        take();
        assert_eq!(writer.append_keyed(mixed.clone()).await.unwrap(), expected);
        let ops = take();
        let count = |op| ops.iter().filter(|o| **o == op).count();
        // Seven old pages, eight new pages, one shared by both sets.
        assert_eq!(count(Get), 9);
        assert_eq!(count(Put(Claim)), if reopen { 14 } else { 7 });
        // After reopening, each new key follows an unexpected existing key.
        // Each shifted index must be persisted before the fragment PUT.
        assert_eq!(count(Put(Commit)), if reopen { 17 } else { 9 });
        assert_eq!(count(Put(Fragment)), 1);
        assert_eq!(count(Put(Manifest)), 1);
        assert_eq!(ops.len(), if reopen { 42 } else { 27 });

        assert_eq!(writer.append_keyed(mixed).await.unwrap(), expected);
        let reads = take();
        assert_eq!(reads.len(), 14);
        assert!(reads.iter().all(|op| *op == Get));
        assert!(matches!(
            writer
                .append_keyed(vec![("new-0", vec![99]), ("free", vec![4])])
                .await,
            Err(s3wal::Error::IdempotencyConflict)
        ));
        assert_eq!(take(), [Get]);
        assert_eq!(writer.append_once("free", vec![5]).await.unwrap(), pos(17));
    }
}

#[tokio::test]
async fn interrupted_mixed_batch_preserves_shifted_indices() {
    // The first conditional receipt update (Commit) in this cold batch
    // corrects a member index, before there is any group upload.
    for write in [Write::Commit, Write::Fragment, Write::Manifest] {
        for after in [false, true] {
            for (crash, timeout) in [(true, false), (false, false), (false, true)] {
                let store = Arc::new(Network::default());
                let seed = open(store.clone(), "log").await.unwrap();
                seed.append_once("old", vec![7]).await.unwrap();
                drop(seed);
                let writer = open(store.clone(), "log").await.unwrap();
                let entries = vec![
                    ("old", vec![7]),
                    ("a", vec![7]),
                    ("b", vec![7]),
                    ("a", vec![7]),
                ];
                let cut = Cut {
                    write,
                    after,
                    timeout,
                };
                *store.cut.lock().unwrap() = Some(cut);
                let mut delayed = Box::pin(writer.append_keyed(entries.clone()));
                tokio::select! {
                    result = &mut delayed => panic!("missed cut {cut:?}: {result:?}"),
                    _ = store.paused.notified() => {}
                }
                let peer = open(store.clone(), "log").await.unwrap();
                // Race the same member during index correction. After upload,
                // retry the second member to check its nonzero compacted index.
                let key = if write == Write::Commit { "a" } else { "b" };
                let observed = peer.append_once(key, vec![7]).await.unwrap();
                let uploaded = write == Write::Manifest || (write == Write::Fragment && after);
                let (a, b) = if uploaded || key == "a" {
                    (pos(2), pos(3))
                } else {
                    (pos(3), pos(2))
                };
                assert_eq!(observed, if key == "a" { a } else { b }, "{cut:?}");
                let expected = [pos(1), a, b, a];
                if crash {
                    drop(delayed);
                } else {
                    store.resume.notify_one();
                    match delayed.await {
                        Ok(positions) => assert_eq!(positions, expected, "{cut:?}"),
                        Err(s3wal::Error::StorageError(_)) if timeout => {}
                        Err(e) => panic!("{cut:?}: {e:?}"),
                    }
                }
                drop(writer);
                drop(peer);
                let log = open(store, "log").await.unwrap();
                assert_eq!(
                    log.append_keyed(entries).await.unwrap(),
                    expected,
                    "{cut:?}"
                );
                assert_eq!(log.append_once("a", vec![7]).await.unwrap(), a);
                assert_eq!(log.append(vec![9]).await.unwrap(), pos(4));
            }
        }
    }
}

#[tokio::test]
async fn individual_retry_can_hold_a_provisional_index_across_publication() {
    let store = Arc::new(Network::default());
    let seed = open(store.clone(), "log").await.unwrap();
    seed.append_once("old", vec![1]).await.unwrap();
    drop(seed);
    let writer = open(store.clone(), "log").await.unwrap();
    let peer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let mut batch = Box::pin(writer.append_keyed(vec![("old", vec![1]), ("new", vec![2])]));
    tokio::select! {
        result = &mut batch => panic!("missed index correction: {result:?}"),
        _ = store.paused.notified() => {}
    }
    // Hold the original receipt (index 1) while the writer corrects it to
    // index 0 and publishes a one-record fragment.
    store.pause_receipt.store(true, Ordering::Relaxed);
    let mut retry = Box::pin(peer.append_once("new", vec![2]));
    tokio::select! {
        result = &mut retry => panic!("missed receipt read: {result:?}"),
        _ = store.receipt_read.notified() => {}
    }
    store.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(1), pos(2)]);
    store.release_receipt.notify_one();
    assert_eq!(retry.await.unwrap(), pos(2));
    assert_eq!(writer.append(vec![3]).await.unwrap(), pos(3));
}

#[tokio::test]
async fn frequent_retries_stay_recent_as_new_keys_arrive() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    writer.append_once("hot", vec![42]).await.unwrap();
    // Insert more than the history's 256 keys while reusing one in every batch.
    for i in 0..34 {
        let mut entries = vec![("hot".to_owned(), vec![42])];
        entries.extend((0..8).map(|j| (format!("{i}-{j}"), vec![j])));
        store.requests.lock().unwrap().clear();
        let positions = writer.append_keyed(entries).await.unwrap();
        assert_eq!(positions[0], pos(1));
        let requests = store.requests.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|r| **r == Request::Get).count(),
            3,
            "batch {i}"
        );
        assert!(requests.len() <= 21, "batch {i}");
    }
}

#[tokio::test]
async fn interrupted_compaction_can_resume_on_both_sides_of_the_manifest_cas() {
    for after in [false, true] {
        let network = Arc::new(Network::default());
        let store = s3wal::low_level::Storage::new(network.clone());
        let log = open(network.clone(), "log").await.unwrap();
        log.append_once("a", vec![1]).await.unwrap();
        log.close().await.unwrap();
        *network.cut.lock().unwrap() = Some(Cut {
            write: Write::Manifest,
            after,
            timeout: true,
        });
        let mut merge = Box::pin(s3wal::low_level::compact_receipts(&store, "log"));
        tokio::select! {
            result=&mut merge=>panic!("missed manifest write {result:?}"),
            _=network.paused.notified()=>{}
        }
        network.resume.notify_one();
        assert!(merge.await.is_err());
        assert_eq!(live_receipts(&store, "log").await, 1);
        let audit = open(network.clone(), "log").await.unwrap();
        assert_eq!(audit.append_once("a", vec![1]).await.unwrap(), pos(1));
        assert_eq!(audit.append_once("b", vec![2]).await.unwrap(), pos(2));
        audit.close().await.unwrap();
        assert_eq!(
            s3wal::low_level::compact_receipts(&store, "log")
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            s3wal::low_level::compact_receipts(&store, "log")
                .await
                .unwrap(),
            0
        );
        let audit = open(network.clone(), "log").await.unwrap();
        assert_eq!(audit.append_once("a", vec![1]).await.unwrap(), pos(1));
        assert_eq!(audit.append_once("b", vec![2]).await.unwrap(), pos(2));
        audit.close().await.unwrap();
        // Sweep any ambiguous proposal, then corrupt each live object in
        // turn without depending on the archive's wire format.
        s3wal::low_level::cleanup_receipt_archive(&store, "log")
            .await
            .unwrap();
        let objects = store.list_prefix("log/idempotency/archive").await.unwrap();
        assert_eq!(objects.len(), 2);
        for key in objects {
            let path = Path::from(key);
            let original = network
                .disk
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            network.disk.put(&path, "corrupt".into()).await.unwrap();
            let log = open(network.clone(), "log").await.unwrap();
            assert!(matches!(
                log.append_once("a", vec![1]).await,
                Err(s3wal::Error::InvalidReceipt)
            ));
            assert_eq!(log.reader().next_position().await.unwrap(), pos(3));
            network.disk.put(&path, original.into()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn archive_merges_multiple_pages_and_retains_pending_claims() {
    let network = Arc::new(Network::default());
    let storage = s3wal::low_level::Storage::new(network.clone());
    for (from, to) in [(0, 4100usize), (4100, 4150)] {
        let log = open(network.clone(), "log").await.unwrap();
        let entries = (from..to)
            .map(|i| (i.to_string(), i.to_be_bytes().to_vec()))
            .collect();
        log.append_keyed(entries).await.unwrap();
        if from != 0 {
            *network.cut.lock().unwrap() = Some(Cut {
                write: Write::Fragment,
                after: false,
                timeout: false,
            });
            let mut pending = Box::pin(log.append_once("pending", vec![1]));
            tokio::select! {
                result=&mut pending=>panic!("missed pending {result:?}"),
                _=network.paused.notified()=>{}
            }
        }
        log.close().await.unwrap();
        assert_eq!(
            s3wal::low_level::compact_receipts(&storage, "log")
                .await
                .unwrap(),
            to - from
        );
    }
    assert_eq!(live_receipts(&storage, "log").await, 1);
    assert_eq!(
        storage
            .list_prefix("log/idempotency/archive")
            .await
            .unwrap()
            .len(),
        3
    );
    let audit = open(network, "log").await.unwrap();
    assert_eq!(
        audit.append_once("pending", vec![1]).await.unwrap(),
        pos(4151)
    );
    for i in (0..4150usize).step_by(23) {
        assert_eq!(
            audit
                .append_once(&i.to_string(), i.to_be_bytes().to_vec())
                .await
                .unwrap(),
            pos(i + 1)
        );
    }
}

#[tokio::test]
async fn paused_replay_consumers_leave_capacity_for_appends() {
    let network = Arc::new(Network::default());
    let log = open(network.clone(), "log").await.unwrap();
    for i in 0..4 {
        log.append(vec![i]).await.unwrap();
    }

    // Let one GET finish first in each wave, then stop polling each stream
    // at its first record. Three suspended GETs per stream would exhaust
    // the 64 shared permits and prevent the append from ever completing.
    let mut streams = Vec::new();
    for _ in 0..22 {
        let mut stream = log.replay_from(pos(1));
        network.hold_gets.store(true, Ordering::Relaxed);
        assert!(futures::poll!(stream.try_next()).is_pending());
        network.resume.notify_one();
        let first = futures::poll!(stream.try_next());
        network.hold_gets.store(false, Ordering::Relaxed);
        network.resume.notify_waiters();
        let row = match first {
            std::task::Poll::Ready(row) => row,
            std::task::Poll::Pending => stream.try_next().await,
        };
        assert_eq!(row.unwrap().unwrap().position, pos(1));
        streams.push(stream);
    }
    let at = tokio::time::timeout(std::time::Duration::from_secs(2), log.append(vec![4]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(at, pos(5));
    drop(streams);
}

#[tokio::test]
async fn slow_replay_bounds_prefetch_and_releases_capacity_on_drop() {
    let network = Arc::new(Network::default());
    let log = open(network.clone(), "log").await.unwrap();
    for i in 0..12u8 {
        log.append(vec![i]).await.unwrap();
    }
    network.hold_gets.store(true, Ordering::Relaxed);
    let mut streams = Vec::new();
    for i in 1..=24 {
        let mut stream = log.replay_from(pos(1));
        assert!(futures::poll!(stream.try_next()).is_pending());
        assert_eq!(network.held.load(Ordering::Relaxed), (i * 4).min(64));
        streams.push(stream);
    }
    drop(streams);
    network.hold_gets.store(false, Ordering::Relaxed);
    let rows = log
        .replay_from(pos(4))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.len(), 9);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.data, [i as u8 + 3]);
    }
}

#[tokio::test]
async fn asymmetric_partition_keeps_one_durable_history() {
    let isolated = Arc::new(Network::default());
    let log = open(isolated.clone(), "log").await.unwrap();
    let peer = open(isolated.disk.clone(), "log").await.unwrap();
    isolated.offline_writes.store(true, Ordering::Relaxed);
    assert!(log.append_once("shared", vec![1]).await.is_err());
    assert_eq!(peer.append_once("shared", vec![1]).await.unwrap(), pos(1));
    isolated.offline_writes.store(false, Ordering::Relaxed);
    isolated.offline_reads.store(true, Ordering::Relaxed);
    assert!(log.append_once("shared", vec![1]).await.is_err());
    assert_eq!(peer.append_once("peer", vec![2]).await.unwrap(), pos(2));
    isolated.offline_reads.store(false, Ordering::Relaxed);
    assert_eq!(log.append_once("shared", vec![1]).await.unwrap(), pos(1));
    assert_eq!(log.append_once("peer", vec![2]).await.unwrap(), pos(2));
    assert_eq!(
        log.replay_from(pos(1))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn displaced_claim_moves_once_after_many_collection_generations() {
    let network = Arc::new(Network::default());
    let delayed = open(network.clone(), "log").await.unwrap();
    *network.cut.lock().unwrap() = Some(Cut {
        write: Write::Fragment,
        after: false,
        timeout: false,
    });
    let mut pending = Box::pin(delayed.append_once("late", vec![42]));
    tokio::select! {
        result=&mut pending=>panic!("missed delayed PUT {result:?}"),
        _=network.paused.notified()=>{}
    }
    let peer = open(network.clone(), "log").await.unwrap();
    for i in 1..=12 {
        assert_eq!(
            peer.append_once(&format!("peer-{i}"), vec![i as u8])
                .await
                .unwrap(),
            pos(i)
        );
        collect(&peer, i + 1).await;
    }
    network.resume.notify_one();
    assert_eq!(pending.await.unwrap(), pos(13));
    peer.cleanup_retired_fragments().await.unwrap();
    assert_eq!(peer.append(vec![13]).await.unwrap(), pos(14));
    let audit = open(network, "log").await.unwrap();
    assert_eq!(audit.append_once("late", vec![42]).await.unwrap(), pos(13));
    assert_eq!(
        audit
            .replay_from(pos(13))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
        [
            Record {
                position: pos(13),
                data: vec![42]
            },
            Record {
                position: pos(14),
                data: vec![13]
            }
        ]
    );
}

#[tokio::test]
async fn conflicting_batch_detects_archived_keys_before_claiming() {
    let store = Arc::new(InMemory::new());
    let storage = s3wal::low_level::Storage::new(store.clone());
    let stale = open(store.clone(), "log").await.unwrap();
    let writer = open(store.clone(), "log").await.unwrap();
    let keys = vec![("a", vec![1]), ("b", vec![2])];
    let at = writer.append_keyed(keys.clone()).await.unwrap();
    assert_eq!(
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap(),
        2
    );
    assert!(matches!(
        stale
            .append_keyed(vec![("a", vec![0]), ("b", vec![2])])
            .await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(live_receipts(&storage, "log").await, 0);
    let audit = open(store, "log").await.unwrap();
    assert_eq!(audit.append_keyed(keys).await.unwrap(), at);
}

#[tokio::test]
async fn compaction_removes_interrupted_claims_only_for_archived_keys() {
    let network = Arc::new(Network::default());
    let storage = s3wal::low_level::Storage::new(network.clone());
    let stale = open(network.clone(), "log").await.unwrap();
    let writer = open(network.clone(), "log").await.unwrap();
    let at = writer.append_once("old", vec![1]).await.unwrap();
    // Pause after the pre-claim manifest read. Compaction retires the old
    // row while this writer still believes the archive is empty.
    *network.cut.lock().unwrap() = Some(Cut {
        write: Write::Claim,
        after: false,
        timeout: false,
    });
    let mut delayed = Box::pin(stale.append_once("old", vec![2]));
    tokio::select! {
        _ = network.paused.notified() => (),
        result = &mut delayed => panic!("missed initial claim {result:?}"),
    }
    assert_eq!(
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap(),
        1
    );
    // The failed create reloads the retired page and uses an ETag update.
    *network.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: true,
        timeout: false,
    });
    network.resume.notify_one();
    tokio::select! {
        _ = network.paused.notified() => (),
        result = &mut delayed => panic!("missed recreated claim {result:?}"),
    }
    drop(delayed);
    *network.cut.lock().unwrap() = Some(Cut {
        write: Write::Claim,
        after: true,
        timeout: false,
    });
    tokio::select! {
        _ = network.paused.notified() => (),
        result = stale.append_once("new", vec![2]) => panic!("missed new claim {result:?}"),
    }
    assert_eq!(live_receipts(&storage, "log").await, 2);
    assert_eq!(
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap(),
        1
    );
    assert_eq!(live_receipts(&storage, "log").await, 1);
    let audit = open(network, "log").await.unwrap();
    assert_eq!(audit.append_once("old", vec![1]).await.unwrap(), at);
    assert!(matches!(
        audit.append_once("new", vec![3]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(audit.append_once("new", vec![2]).await.unwrap(), pos(2));
}

#[tokio::test]
async fn delayed_claim_across_compaction_and_collection() {
    for grouped in [false, true] {
        let store = Arc::new(Network::default());
        let storage = s3wal::low_level::Storage::new(store.clone());
        let delayed = open(store.clone(), "log").await.unwrap();
        let other = open(store.clone(), "log").await.unwrap();
        *store.cut.lock().unwrap() = Some(Cut {
            write: Write::Claim,
            after: false,
            timeout: false,
        });
        let mut pending = Box::pin(async {
            if grouped {
                delayed
                    .append_keyed(vec![("a", vec![1]), ("b", vec![2])])
                    .await
            } else {
                delayed.append_once("a", vec![1]).await.map(|p| vec![p])
            }
        });
        tokio::select! { _=store.paused.notified()=>(),result=&mut pending=>panic!("{result:?}") }
        assert_eq!(other.append_once("a", vec![1]).await.unwrap(), pos(1));
        assert_eq!(
            s3wal::low_level::compact_receipts(&storage, "log")
                .await
                .unwrap(),
            1
        );
        assert_eq!(other.append_once("b", vec![2]).await.unwrap(), pos(2));
        collect(&other, 3).await;
        assert_eq!(
            s3wal::low_level::compact_receipts(&storage, "log")
                .await
                .unwrap(),
            1
        );
        store.resume.notify_one();
        let positions = pending.await.unwrap();
        assert_eq!(
            positions,
            if grouped {
                vec![pos(1), pos(2)]
            } else {
                vec![pos(1)]
            }
        );
        assert!(matches!(
            delayed.append_once("a", vec![99]).await,
            Err(s3wal::Error::IdempotencyConflict)
        ));
        assert_eq!(other.append_once("next", vec![4]).await.unwrap(), pos(3));
    }
}

#[tokio::test]
async fn compaction_rebases_over_peer_gc_and_append() {
    for competing in [false, true] {
        let store = Arc::new(Network::default());
        let storage = s3wal::low_level::Storage::new(store.clone());
        let log = open(store.clone(), "log").await.unwrap();
        log.append_once("a", vec![1]).await.unwrap();
        *store.cut.lock().unwrap() = Some(Cut {
            write: Write::Manifest,
            after: false,
            timeout: false,
        });
        let mut merge = Box::pin(s3wal::low_level::compact_receipts(&storage, "log"));
        tokio::select! { _=store.paused.notified()=>(),result=&mut merge=>panic!("{result:?}") }
        log.append_once("b", vec![2]).await.unwrap();
        collect(&log, 3).await;
        if competing {
            s3wal::low_level::compact_receipts(&storage, "log")
                .await
                .unwrap();
        }
        store.resume.notify_one();
        merge.await.unwrap();
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap();
        let reader = open(store.clone(), "log").await.unwrap();
        assert_eq!(
            reader
                .append_keyed(vec![("b", vec![2]), ("a", vec![1])])
                .await
                .unwrap(),
            [pos(2), pos(1)]
        );
        assert_eq!(reader.append_once("c", vec![3]).await.unwrap(), pos(3));
    }
}

fn cancellation_points(writes: impl IntoIterator<Item = Write>) -> impl Iterator<Item = Cut> {
    writes.into_iter().flat_map(|write| {
        [false, true].map(|after| Cut {
            write,
            after,
            timeout: false,
        })
    })
}

async fn cancel_at(
    store: &Network,
    cut: Cut,
    append: impl std::future::Future<Output = Result<LogPosition, s3wal::Error>>,
) {
    *store.cut.lock().unwrap() = Some(cut);
    tokio::select! {
        result = append => panic!("missed {cut:?}: {result:?}"),
        _ = store.paused.notified() => {}
    }
}

// A cancelled ordinary append has an independent uploader. Closing must wait
// for it, even when the object was stored but its reply has not arrived.
#[tokio::test]
async fn close_drains_both_sides_of_fragment_and_manifest_writes() {
    use s3wal::Profile::{Latency, MultiWriter, Throughput};
    for profile in [Latency, Throughput, MultiWriter] {
        for cut in cancellation_points([Write::Fragment, Write::Manifest]) {
            let store = Arc::new(Network::default());
            let log = s3wal::builder(store.clone(), "log")
                .profile(profile)
                .open()
                .await
                .unwrap();
            let reader = log.reader();
            cancel_at(&store, cut, log.append(vec![42])).await;
            let mut close = Box::pin(log.close());
            assert!(
                futures::poll!(&mut close).is_pending(),
                "{profile:?} {cut:?}"
            );
            store.resume.notify_one();
            tokio::time::timeout(std::time::Duration::from_secs(5), close)
                .await
                .expect("close did not drain")
                .unwrap();

            // Check before reopening a writer, which could recover an orphan.
            let records = reader
                .replay_from(pos(1))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                records,
                [Record {
                    position: pos(1),
                    data: vec![42]
                }],
                "{profile:?} {cut:?}"
            );
        }
    }
}

// A keyed caller can disappear before publishing or completing its receipt.
// Recover, retire the contested slot and only then retry the original key.
#[tokio::test]
async fn cancelled_key_reconciles_after_close_recovery_and_retirement() {
    use s3wal::Profile::{Latency, MultiWriter, Throughput};
    for profile in [Latency, Throughput, MultiWriter] {
        for cut in cancellation_points([
            Write::Claim,
            Write::Fragment,
            Write::Manifest,
            Write::Commit,
        ]) {
            let store = Arc::new(Network::default());
            let config = s3wal::builder(store.clone(), "log").profile(profile);
            let log = config.clone().open().await.unwrap();
            cancel_at(&store, cut, log.append_once("lost", vec![42])).await;
            tokio::time::timeout(std::time::Duration::from_secs(5), log.close())
                .await
                .expect("close blocked on a cancelled keyed write")
                .unwrap();

            let peer = config.clone().open_existing().await.unwrap();
            let marker = peer.append(vec![7]).await.unwrap();
            assert_eq!(
                marker,
                pos(1 + usize::from(cut.uploaded())),
                "{profile:?} {cut:?}"
            );
            // When the upload was cancelled early, the marker displaced
            // the claim. In either case slot 1 is gone before retry.
            collect(&peer, 2).await;
            peer.compact_receipts().await.unwrap();
            peer.close().await.unwrap();

            let audit = config.open_existing().await.unwrap();
            let expected = if cut.uploaded() { pos(1) } else { pos(2) };
            for _ in 0..2 {
                assert_eq!(
                    audit.append_once("lost", vec![42]).await.unwrap(),
                    expected,
                    "{profile:?} {cut:?}"
                );
            }
            assert!(matches!(
                audit.append_once("lost", vec![99]).await,
                Err(s3wal::Error::IdempotencyConflict)
            ));
            let retained = audit
                .replay_from(pos(2))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let data = if cut.uploaded() { vec![7] } else { vec![42] };
            assert_eq!(
                retained,
                [Record {
                    position: pos(2),
                    data
                }],
                "{profile:?} {cut:?}"
            );
            audit.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn flush_waits_for_detached_upload_and_shutdown_closes_all_references() {
    let store = Arc::new(Network::default());
    let log = Arc::new(open(store.clone(), "log").await.unwrap().into_low_level());
    let shared = log.clone();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Fragment,
        after: false,
        timeout: false,
    });
    let mut append = Box::pin(log.append(vec![42]));
    tokio::select! { _=store.paused.notified()=>(),result=&mut append=>panic!("{result:?}") }
    drop(append);
    let mut flush = Box::pin(shared.flush());
    assert!(futures::poll!(&mut flush).is_pending());
    store.resume.notify_one();
    flush.await.unwrap();
    let reader = s3wal::open_reader(store, "log").await.unwrap();
    let first = reader
        .replay_from(pos(1))
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.data, [42]);
    assert_eq!(first.checkpoint(), pos(2));

    let pin = shared.acquire_fragment_pin(1).await.unwrap();
    let mut shutdown = Box::pin(log.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    // An admitted pin can still submit even though shutdown is waiting.
    assert_eq!(
        shared
            .append_many_with_options(vec![vec![7]], None, Some(pin))
            .await
            .unwrap(),
        pos(2)
    );
    shutdown.await.unwrap();
    shared.shutdown().await.unwrap();
    assert!(matches!(
        shared.append(vec![8]).await,
        Err(s3wal::Error::LogClosed)
    ));
    assert!(matches!(
        shared.append_once("k", vec![8]).await,
        Err(s3wal::Error::LogClosed)
    ));
    assert_eq!(
        reader
            .replay_from(first.checkpoint())
            .try_next()
            .await
            .unwrap()
            .unwrap()
            .data,
        [7]
    );
}

#[tokio::test]
async fn shutdown_drains_keyed_writes_and_prevents_late_admission() {
    let store = Arc::new(Network::default());
    assert!(matches!(
        s3wal::open_reader(store.clone(), "log").await,
        Err(s3wal::Error::UninitializedLog)
    ));
    assert!(store.disk.list(None).try_next().await.unwrap().is_none());
    let log = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let mut append = Box::pin(log.append_once("key", vec![8]));
    tokio::select! { _=store.paused.notified()=>(),result=&mut append=>panic!("{result:?}") }
    let mut shutdown = Box::pin(log.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    let mut late = Box::pin(log.append_keyed(vec![("late", vec![9])]));
    assert!(futures::poll!(&mut late).is_pending());
    store.resume.notify_one();
    assert_eq!(append.await.unwrap(), pos(1));
    shutdown.await.unwrap();
    assert!(matches!(late.await, Err(s3wal::Error::LogClosed)));
    assert_eq!(
        open(store, "log")
            .await
            .unwrap()
            .append_once("key", vec![8])
            .await
            .unwrap(),
        pos(1)
    );
}

#[test]
fn retry_advice_is_conservative_about_ambiguous_appends() {
    use s3wal::{Error, RetryAdvice};
    assert_eq!(Error::Backoff.retry_advice(), RetryAdvice::Retry);
    assert_eq!(Error::LogContentionRetry.retry_advice(), RetryAdvice::Retry);
    assert_eq!(
        Error::LogContentionFailure.retry_advice(),
        RetryAdvice::Reconcile
    );
    assert_eq!(
        Error::LogContentionDurable.retry_advice(),
        RetryAdvice::Durable
    );
    assert_eq!(Error::IdempotencyExpired.retry_advice(), RetryAdvice::Stop);
    assert_eq!(Error::IdempotencyConflict.retry_advice(), RetryAdvice::Stop);
}

const ARCHIVE: &str = "log/idempotency/archive";

fn pause_publication(network: &Network) {
    *network.cut.lock().unwrap() = Some(Cut {
        write: Write::Manifest,
        after: false,
        timeout: false,
    });
}

#[tokio::test]
async fn sweep_and_compaction_publish_in_either_order() {
    for sweep_wins in [false, true] {
        let network = Arc::new(Network::default());
        let storage = s3wal::low_level::Storage::new(network.clone());
        let writer = open(network.clone(), "log").await.unwrap();
        writer.append_once("a", vec![1]).await.unwrap();
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap();
        let stale = open(network.clone(), "log").await.unwrap();
        writer.append_once("b", vec![2]).await.unwrap();
        pause_publication(&network);
        let mut merge = Box::pin(s3wal::low_level::compact_receipts(&storage, "log"));
        tokio::select! { _=network.paused.notified()=>(),result=&mut merge=>panic!("missed merge {result:?}") }
        assert_eq!(storage.list_prefix(ARCHIVE).await.unwrap().len(), 4);
        pause_publication(&network);
        let mut sweep = Box::pin(s3wal::low_level::cleanup_receipt_archive(&storage, "log"));
        tokio::select! { _=network.paused.notified()=>(),result=&mut sweep=>panic!("missed sweep {result:?}") }
        // Both candidates are ready. Advance the manifest under both
        // operations, then poll only the chosen winner through its CAS.
        writer.append_once("c", vec![3]).await.unwrap();
        collect(&writer, 4).await;
        network.resume.notify_waiters();
        if sweep_wins {
            assert_eq!(sweep.await.unwrap(), 2);
            merge.await.unwrap();
        } else {
            merge.await.unwrap();
            sweep.await.unwrap();
        }
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap();
        s3wal::low_level::cleanup_receipt_archive(&storage, "log")
            .await
            .unwrap();
        let stable = storage
            .get_with_e_tag("log/manifest/MANIFEST")
            .await
            .unwrap();
        assert_eq!(
            s3wal::low_level::cleanup_receipt_archive(&storage, "log")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            storage
                .get_with_e_tag("log/manifest/MANIFEST")
                .await
                .unwrap(),
            stable
        );
        assert_eq!(storage.list_prefix(ARCHIVE).await.unwrap().len(), 2);
        for log in [stale, open(network.clone(), "log").await.unwrap()] {
            assert_eq!(
                log.append_keyed(vec![("a", vec![1]), ("b", vec![2]), ("c", vec![3])])
                    .await
                    .unwrap(),
                [pos(1), pos(2), pos(3)]
            );
        }
        assert_eq!(writer.append_once("next", vec![4]).await.unwrap(), pos(4));
    }
}

#[tokio::test]
async fn sweep_retries_ambiguous_publication_and_rejects_foreign_paths() {
    for after in [false, true] {
        let network = Arc::new(Network::default());
        let storage = s3wal::low_level::Storage::new(network.clone());
        let log = open(network.clone(), "log").await.unwrap();
        log.append_once("a", vec![1]).await.unwrap();
        s3wal::low_level::compact_receipts(&storage, "log")
            .await
            .unwrap();
        let orphan = format!("{ARCHIVE}/{}", "0".repeat(64));
        storage
            .put_bytes(&orphan, vec![42], Default::default())
            .await
            .unwrap();
        *network.cut.lock().unwrap() = Some(Cut {
            write: Write::Manifest,
            after,
            timeout: true,
        });
        let mut sweep = Box::pin(s3wal::low_level::cleanup_receipt_archive(&storage, "log"));
        tokio::select! { _=network.paused.notified()=>(),result=&mut sweep=>panic!("missed sweep {result:?}") }
        network.resume.notify_one();
        assert!(sweep.await.is_err());
        assert_eq!(storage.get(&orphan).await.unwrap().as_slice(), [42]);
        assert_eq!(
            s3wal::low_level::cleanup_receipt_archive(&storage, "log")
                .await
                .unwrap(),
            2
        );
        assert_eq!(storage.list_prefix(ARCHIVE).await.unwrap().len(), 2);
        assert_eq!(
            open(network.clone(), "log")
                .await
                .unwrap()
                .append_once("a", vec![1])
                .await
                .unwrap(),
            pos(1)
        );
        let foreign = format!("{ARCHIVE}/unexpected");
        storage
            .put_bytes(&foreign, vec![9], Default::default())
            .await
            .unwrap();
        assert!(matches!(
            s3wal::low_level::cleanup_receipt_archive(&storage, "log").await,
            Err(s3wal::Error::InvalidReceipt)
        ));
        assert_eq!(storage.get(&foreign).await.unwrap().as_slice(), [9]);
    }
}

// Both hashes start with the same six bits. A late commit must finish
// the second member even after another writer archived the first.
#[tokio::test]
async fn shared_page_survives_solo_retry_retirement_and_late_commit() {
    let store = Arc::new(Network::default());
    let storage = s3wal::low_level::Storage::new(store.clone());
    let writer = open(store.clone(), "log").await.unwrap();
    let peer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let entries = vec![("order-10", vec![42]), ("order-19", vec![42])];
    let mut batch = Box::pin(writer.append_keyed(entries.clone()));
    tokio::select! {
        result=&mut batch=>panic!("missed commit {result:?}"),
        _=store.paused.notified()=>{}
    }
    assert_eq!(
        storage
            .list_prefix("log/idempotency/claims")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        peer.append_once("order-10", vec![42]).await.unwrap(),
        pos(1)
    );
    assert_eq!(peer.compact_receipts().await.unwrap(), 1);
    assert_eq!(live_receipts(&storage, "log").await, 1);
    collect(&peer, 3).await;
    store.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(1), pos(2)]);
    let audit = open(store, "log").await.unwrap();
    assert_eq!(audit.append_keyed(entries).await.unwrap(), [pos(1), pos(2)]);
    assert!(matches!(
        audit.append_once("order-19", vec![8]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(audit.compact_receipts().await.unwrap(), 1);
    assert_eq!(live_receipts(&storage, "log").await, 0);
}

#[tokio::test]
async fn retirement_rebases_over_a_neighbor_added_after_publication() {
    let store = Arc::new(Network::default());
    let storage = s3wal::low_level::Storage::new(store.clone());
    let writer = open(store.clone(), "log").await.unwrap();
    writer.append_once("order-10", vec![1]).await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let mut retire = Box::pin(writer.compact_receipts());
    tokio::select! {
        result=&mut retire=>panic!("missed retirement {result:?}"),
        _=store.paused.notified()=>{}
    }
    let peer = open(store.clone(), "log").await.unwrap();
    assert_eq!(peer.append_once("order-19", vec![2]).await.unwrap(), pos(2));
    assert_eq!(live_receipts(&storage, "log").await, 2);
    store.resume.notify_one();
    assert_eq!(retire.await.unwrap(), 1);
    assert_eq!(live_receipts(&storage, "log").await, 1);
    let audit = open(store, "log").await.unwrap();
    assert_eq!(
        audit.append_once("order-10", vec![1]).await.unwrap(),
        pos(1)
    );
    assert_eq!(
        audit.append_once("order-19", vec![2]).await.unwrap(),
        pos(2)
    );
    assert_eq!(audit.append(vec![3]).await.unwrap(), pos(3));
}

#[tokio::test]
async fn full_page_routes_new_claims_after_its_rows_are_archived() {
    use aws_lc_rs::digest::{digest, SHA256};
    let store = Arc::new(Network::default());
    let storage = s3wal::low_level::Storage::new(store.clone());
    let writer = open(store.clone(), "log").await.unwrap();
    let stale = open(store.clone(), "log").await.unwrap();
    let keys: Vec<_> = (0..)
        .map(|i| format!("bulk-{i}"))
        .filter(|k| digest(&SHA256, k.as_bytes()).as_ref()[0] < 4)
        .take(131)
        .collect();
    let entries: Vec<_> = keys[..130].iter().map(|k| (k, vec![4])).collect();
    let at = writer.append_keyed(entries.clone()).await.unwrap();
    assert!(
        storage
            .list_prefix("log/idempotency/claims")
            .await
            .unwrap()
            .len()
            >= 2
    );
    assert_eq!(writer.compact_receipts().await.unwrap(), 130);
    assert_eq!(live_receipts(&storage, "log").await, 0);
    assert_eq!(
        stale.append_once(&keys[129], vec![4]).await.unwrap(),
        pos(130)
    );
    assert_eq!(
        writer.append_once(&keys[130], vec![9]).await.unwrap(),
        pos(131)
    );
    let audit = open(store, "log").await.unwrap();
    assert_eq!(audit.append_keyed(entries).await.unwrap(), at);
    assert_eq!(
        audit.append_once(&keys[130], vec![9]).await.unwrap(),
        pos(131)
    );
}
