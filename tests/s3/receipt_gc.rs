//! Hold an actual retry across collection, on either InMemory or RustFS.
mod groups;
mod idle;
mod refresh;

use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use futures::{stream::BoxStream, StreamExt};
use object_store::{path::Path, *};
use s3wal::low_level::{
    prefixed_fragment_path, AppendContention, AppendOutcome, FragmentSeqNo,
    GarbageCollectionOptions, ManifestManager, ManifestPublisher, S3LogWriter, Snapshot, Storage,
};
use s3wal::LogPosition;
use tokio::sync::{Barrier, Notify};

use crate::gc_recovery::{open, replay, PREFIX};

#[derive(Debug, Clone, Copy, PartialEq)]
enum At {
    BeforeClaim,
    BeforeGroup,
    GroupStored,
    BeforeGroupRead,
    GroupRead,
    Claimed,
    Updated,
    Published,
    ReceiptRead,
    ReceiptConflict,
    BeforeSnapshot,
    BeforeSnapshotPut,
    BeforeManifest,
    ManifestRead,
    BeforeRegistry,
    PlanStored,
    BeforeReceiptUpdate,
    BeforeTicketHead,
    BeforeCreate,
    BeforeFragment,
    FragmentRead,
}

#[derive(Debug)]
pub(super) struct Gate {
    disk: Arc<dyn ObjectStore>,
    at: Mutex<Option<At>>,
    puts: AtomicUsize,
    manifest_conflicts: AtomicUsize,
    reads: AtomicUsize,
    manifest_puts: AtomicUsize,
    maintenance_reads: AtomicUsize,
    ticket_lists: AtomicUsize,
    ticket_puts: AtomicUsize,
    fail_next_ticket_list: AtomicBool,
    fail_next_snapshot: AtomicBool,
    snapshot_puts: AtomicUsize,
    snapshot_creates: AtomicUsize,
    paused: Notify,
    resume: Notify,
    handoff: Mutex<Option<Arc<Barrier>>>,
}

impl Gate {
    // Let a peer run while the caller owns a ticket but has not yet
    // attempted its fragment. Await the returned future to resume.
    pub(super) async fn hold_before_create<'a, F>(
        &'a self,
        work: F,
    ) -> impl Future<Output = F::Output> + 'a
    where
        F: Future + 'a,
        F::Output: std::fmt::Debug,
    {
        let held = self.hold(At::BeforeCreate, work).await;
        async move {
            self.resume.notify_one();
            held.await
        }
    }

    pub(super) fn report(clients: &[Arc<Gate>]) {
        let total = |counter: fn(&Gate) -> &AtomicUsize| {
            clients
                .iter()
                .map(|g| counter(g).load(Ordering::Relaxed))
                .sum::<usize>()
        };
        eprintln!(
            "clients={} snapshot_puts={} snapshot_creates={} manifest_puts={} manifest_conflicts={} puts={} reads={}",
            clients.len(), total(|g| &g.snapshot_puts), total(|g| &g.snapshot_creates),
            total(|g| &g.manifest_puts), total(|g| &g.manifest_conflicts),
            total(|g| &g.puts), total(|g| &g.reads)
        );
    }

    // Drop the returned future to simulate a crash, or resume and await
    // it after the collector has changed the manifest.
    async fn hold<F: Future>(&self, at: At, operation: F) -> Pin<Box<F>>
    where
        F::Output: std::fmt::Debug,
    {
        assert!(self.at.lock().unwrap().replace(at).is_none());
        let mut operation = Box::pin(operation);
        tokio::select! {
            result = &mut operation => panic!("missed {at:?}: {result:?}"),
            _ = self.paused.notified() => operation,
        }
    }

    async fn pause(&self, at: At) {
        let hit = self
            .at
            .lock()
            .unwrap()
            .take_if(|point| *point == at)
            .is_some();
        if hit {
            self.paused.notify_one();
            self.resume.notified().await;
        }
    }
}

impl std::fmt::Display for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("receipt race")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Gate {
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        if path.as_ref().contains("/admission/") {
            self.ticket_puts.fetch_add(1, Ordering::Relaxed);
        }
        if path.as_ref().ends_with("/MANIFEST") {
            self.manifest_puts.fetch_add(1, Ordering::Relaxed);
            self.pause(At::BeforeManifest).await;
        }
        if path.as_ref().ends_with("/cursor/REGISTRY") {
            self.pause(At::BeforeRegistry).await;
        }
        if path.as_ref().ends_with(".s3wal") {
            self.pause(At::BeforeCreate).await;
        }
        let create = matches!(opts.mode, PutMode::Create);
        if path.as_ref().contains("/idempotency/groups/") {
            self.pause(At::BeforeGroup).await;
        }
        if create && path.as_ref().contains("/idempotency/claims/") {
            self.pause(At::BeforeClaim).await;
        }
        if !create && path.as_ref().contains("/idempotency/") {
            self.pause(At::BeforeReceiptUpdate).await;
        }
        if path.as_ref().contains("/snapshot/") {
            self.snapshot_puts.fetch_add(1, Ordering::Relaxed);
            self.pause(At::BeforeSnapshotPut).await;
            if self.fail_next_snapshot.swap(false, Ordering::Relaxed) {
                return Err(Error::Generic {
                    store: "gate",
                    source: "injected snapshot failure".into(),
                });
            }
            let result = self.disk.put_opts(path, data, opts).await?;
            self.snapshot_creates.fetch_add(1, Ordering::Relaxed);
            return Ok(result);
        }
        let result = self.disk.put_opts(path, data, opts).await;
        if matches!(
            &result,
            Err(Error::Precondition { .. } | Error::AlreadyExists { .. })
        ) {
            if path.as_ref().ends_with("/MANIFEST") {
                self.manifest_conflicts.fetch_add(1, Ordering::Relaxed);
            } else if !create && path.as_ref().contains("/idempotency/claims/") {
                self.pause(At::ReceiptConflict).await;
            }
        }
        let result = result?;
        if path.as_ref().contains("/idempotency/groups/") {
            self.pause(At::GroupStored).await;
        }
        if path.as_ref().ends_with("/gc/GARBAGE") {
            self.pause(At::PlanStored).await;
        }
        if path.as_ref().contains("/idempotency/") {
            self.pause(if create { At::Claimed } else { At::Updated })
                .await;
        }
        if path.as_ref().ends_with("/MANIFEST") {
            self.pause(At::Published).await;
        }
        Ok(result)
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let key = path.as_ref();
        if key.contains("/admission/") && opts.head {
            self.pause(At::BeforeTicketHead).await;
        }
        if key.ends_with("/manifest/MANIFEST") {
            let handoff = self.handoff.lock().unwrap().clone();
            if let Some(barrier) = handoff {
                barrier.wait().await;
                self.handoff.lock().unwrap().take();
            }
        }
        if key.ends_with("/gc/GARBAGE") || key.ends_with("/manifest/MANIFEST") {
            self.maintenance_reads.fetch_add(1, Ordering::Relaxed);
        }
        if key.contains("/snapshot/") {
            self.pause(At::BeforeSnapshot).await;
        } else if key.ends_with(".s3wal") {
            self.pause(At::BeforeFragment).await;
        }
        let group = key.contains("/idempotency/groups/");
        if group {
            self.pause(At::BeforeGroupRead).await;
        }
        let result = self.disk.get_opts(path, opts).await?;
        if key.ends_with("/manifest/MANIFEST") {
            self.pause(At::ManifestRead).await;
        } else if group {
            self.pause(At::GroupRead).await;
        } else if key.contains("/idempotency/") {
            self.pause(At::ReceiptRead).await;
        } else if key.ends_with(".s3wal") {
            self.pause(At::FragmentRead).await;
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
    fn list(&self, path: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let entries = self.disk.list(path);
        if path.is_some_and(|p| p.as_ref().ends_with("/admission")) {
            self.ticket_lists.fetch_add(1, Ordering::Relaxed);
            if self.fail_next_ticket_list.swap(false, Ordering::Relaxed) {
                return futures::stream::once(async {
                    Err(Error::Generic {
                        store: "gate",
                        source: "injected ticket LIST failure".into(),
                    })
                })
                .boxed();
            }
            if let Some(barrier) = self.handoff.lock().unwrap().clone() {
                return futures::stream::once(async move {
                    barrier.wait().await;
                    entries
                })
                .flatten()
                .boxed();
            }
        }
        entries
    }
    async fn list_with_delimiter(&self, path: Option<&Path>) -> Result<ListResult> {
        self.disk.list_with_delimiter(path).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.disk.copy_opts(from, to, opts).await
    }
}

fn pos(n: u64) -> LogPosition {
    LogPosition::from_offset(n)
}

async fn advance_cursor(log: &S3LogWriter, cutoff: u64) {
    log.reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(pos(cutoff), 1, "collector", false)
        .await
        .unwrap();
}

async fn collect(log: &S3LogWriter, cutoff: u64) {
    advance_cursor(log, cutoff).await;
    log.garbage_collect(&Default::default(), None)
        .await
        .unwrap();
}

fn network() -> (Arc<Gate>, Arc<Storage>) {
    measured(crate::support::store())
}

#[tokio::test]
async fn limited_compaction_leaves_the_writer_available() {
    let (gate, store) = network();
    let writer = open(&store, "compact").await;
    let records = vec![("a", vec![1]), ("b", vec![2]), ("c", vec![3])];
    let positions = writer.append_keyed(records.clone()).await.unwrap();
    let reads = gate.reads.load(Ordering::Relaxed);
    let options = s3wal::ReceiptCompactionOptions::default()
        .with_page_concurrency(std::num::NonZeroUsize::MIN);
    let compact = gate
        .hold(
            At::ReceiptRead,
            writer.compact_receipts_with_options(options),
        )
        .await;
    // With a single slot, no other receipt can start while this one is held.
    assert_eq!(gate.reads.load(Ordering::Relaxed), reads + 1);
    assert_eq!(writer.append(vec![4]).await.unwrap(), pos(4));
    gate.resume.notify_one();
    assert_eq!(compact.await.unwrap(), records.len());
    assert_eq!(writer.append_keyed(records).await.unwrap(), positions);
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn shared_receipt_pages_bound_claims_and_retire_by_conditional_put() {
    let requests = crate::requests::Requests::default();
    let (disk, counts) =
        crate::meter::metered(crate::support::store_with_connector(requests.clone()));
    let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
    let store = Storage::new(disk.clone());
    for round in 0..2 {
        let records: Vec<_> = (0..513usize)
            .map(|i| (format!("group-{round}-{i}"), i.to_be_bytes().to_vec()))
            .collect();
        counts.puts.store(0, Ordering::Relaxed);
        counts.claim_gets.store(0, Ordering::Relaxed);
        counts.claim_puts.store(0, Ordering::Relaxed);
        counts.claim_bytes.store(0, Ordering::Relaxed);
        requests.take();
        let positions = writer.append_keyed(records.clone()).await.unwrap();
        let [_, _, _, writes] = requests.take();
        let gets = counts.claim_gets.load(Ordering::Relaxed);
        let puts = counts.claim_puts.load(Ordering::Relaxed);
        let bytes = counts.claim_bytes.load(Ordering::Relaxed);
        eprintln!(
            "claims phase=cycle start={} batches=1 width=513 gets={gets} puts={puts} bytes={bytes}",
            round * 513
        );
        assert_eq!(gets, 0);
        assert!(puts <= 64);
        let pages = store
            .list_prefix(&format!("{PREFIX}/idempotency/claims"))
            .await
            .unwrap()
            .len();
        assert_eq!(puts, pages);
        assert_eq!(counts.puts.load(Ordering::Relaxed), pages + 3);
        assert!(writes <= 64 + 3);
        assert_eq!(
            crate::receipts::live_receipts(&store, PREFIX).await,
            records.len()
        );
        requests.take();
        assert_eq!(writer.compact_receipts().await.unwrap(), records.len());
        let [_, _, deletes, _] = requests.take();
        if std::env::var_os("S3WAL_TEST_ENDPOINT").is_some() {
            // Both retire one group. Only the second also replaces an archive.
            assert_eq!(deletes, round + 1);
        }
        assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
        // Verify from a separate handle so the retry cannot refresh the
        // producer's cached pages before its next append.
        let audit = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
        assert_eq!(audit.append_keyed(records).await.unwrap(), positions);
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn compacted_overflow_pages_can_be_reused_without_a_failed_create() {
    use aws_lc_rs::digest::{digest, SHA256};
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let writer = crate::handles::open(disk.clone(), PREFIX).await.unwrap();
    // All keys route to primary 00 and then child 000 once 00 seals.
    let mut keys = (0..)
        .map(|n| n.to_string())
        .filter(|key| digest(&SHA256, key.as_bytes()).as_ref()[0] == 0);
    let first = keys.by_ref().take(129).map(|key| (key, vec![1])).collect();
    writer.append_keyed(first).await.unwrap();
    assert_eq!(writer.compact_receipts().await.unwrap(), 129);

    counts.claim_gets.store(0, Ordering::Relaxed);
    counts.claim_puts.store(0, Ordering::Relaxed);
    let second: Vec<_> = keys.take(17).map(|key| (key, vec![2])).collect();
    let positions = writer.append_keyed(second.clone()).await.unwrap();
    assert_eq!(counts.claim_gets.load(Ordering::Relaxed), 0);
    assert_eq!(counts.claim_puts.load(Ordering::Relaxed), 2);
    assert_eq!(positions, (130..147).map(pos).collect::<Vec<_>>());
    let audit = crate::handles::open(disk, PREFIX).await.unwrap();
    assert_eq!(audit.append_keyed(second).await.unwrap(), positions);
}

#[tokio::test]
async fn compaction_preserves_the_page_versions_of_an_active_batch() {
    use aws_lc_rs::digest::{digest, SHA256};
    let (gate, store, owner, peer) = competing_writers().await;
    // The last page is claimed after the first 16 parallel writes.
    let mut keys = std::collections::BTreeMap::new();
    for i in 0.. {
        let key = i.to_string();
        let shard = digest(&SHA256, key.as_bytes()).as_ref()[0] >> 2;
        keys.entry(shard).or_insert(key);
        if keys.len() == 17 {
            break;
        }
    }
    let last = keys.last_key_value().unwrap().1.clone();
    owner.append_once(&last, vec![1]).await.unwrap();
    let entries = keys.into_values().map(|key| (key, vec![2])).collect();
    let batch = gate.hold(At::BeforeClaim, peer.append_keyed(entries)).await;
    // The batch already read the manifest. Installing a new ETag on the
    // same handle now would let it miss the newly archived last key.
    assert_eq!(peer.compact_receipts().await.unwrap(), 1);
    gate.resume.notify_one();
    assert!(matches!(
        batch.await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(replay(&store, 1).await, [1]);
}

#[tokio::test]
async fn stale_batch_retires_only_archived_rows_on_a_shared_page() {
    let (gate, store) = network();
    let stale = open(&store, "stale").await;
    let writer = open(&store, "writer").await;
    // These three keys all route to primary page 00.
    let entries = vec![("51", vec![1]), ("55", vec![2])];
    let positions = writer.append_keyed(entries.clone()).await.unwrap();
    // A conflicting first key must not strand the other archived key
    // or remove the new pending key in between them.
    let retry = vec![("51", vec![9]), ("178", vec![3]), ("55", vec![2])];
    let retry = gate.hold(At::BeforeClaim, stale.append_keyed(retry)).await;
    assert_eq!(writer.compact_receipts().await.unwrap(), 2);
    gate.resume.notify_one();
    assert!(matches!(
        retry.await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 1);
    assert!(matches!(
        stale.append_once("178", vec![4]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(stale.append_once("178", vec![3]).await.unwrap(), pos(3));
    assert_eq!(writer.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(replay(&store, 1).await, [1, 2, 3]);
}

fn same_page_keys() -> impl Iterator<Item = String> {
    use aws_lc_rs::digest::{digest, SHA256};
    (0..)
        .map(|n| n.to_string())
        .filter(|key| digest(&SHA256, key.as_bytes()).as_ref()[0] < 4)
}

#[tokio::test]
async fn wide_retry_rechecks_compaction_after_the_first_manifest_read() {
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let (gate, store) = measured(disk);
    let writer = open(&store, "writer").await;
    let entries: Vec<_> = same_page_keys()
        .take(32)
        .map(|key| (key, vec![23]))
        .collect();
    let positions = writer.append_keyed(entries.clone()).await.unwrap();
    let stale = open(&store, "retry").await;
    let retry = gate
        .hold(At::BeforeClaim, stale.append_keyed(entries))
        .await;
    assert_eq!(writer.compact_receipts().await.unwrap(), 32);
    counts.claim_puts.store(0, Ordering::Relaxed);
    counts.claim_gets.store(0, Ordering::Relaxed);
    counts.manifest_gets.store(0, Ordering::Relaxed);
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), positions);
    assert_eq!(counts.manifest_gets.load(Ordering::Relaxed), 1);
    // The paused create loses. One read, one claim and one retirement
    // suffice even though compaction raced the pre-claim lookup.
    assert_eq!(counts.claim_gets.load(Ordering::Relaxed), 1);
    assert_eq!(counts.claim_puts.load(Ordering::Relaxed), 3);
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    assert_eq!(replay(&store, 1).await, [23; 32]);
}

#[tokio::test]
async fn wide_batch_rechecks_the_manifest_on_overflow() {
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let writer = crate::handles::open(disk.clone(), "overflow")
        .await
        .unwrap();
    // Reach enough primaries for a shared receipt, but force one child.
    let entries = same_page_keys()
        .take(129)
        .chain((0..64).map(|i| format!("other-{i}")))
        .map(|key| (key, vec![1]))
        .collect();
    counts.manifest_gets.store(0, Ordering::Relaxed);
    assert_eq!(writer.append_keyed(entries).await.unwrap().len(), 193);
    assert_eq!(counts.manifest_gets.load(Ordering::Relaxed), 2);
    assert!(Storage::new(disk)
        .list_prefix("overflow/idempotency/groups")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn retiring_a_key_cannot_restore_a_cached_claim_page() {
    let (gate, store, owner, peer) = competing_writers().await;
    let mut keys = same_page_keys();
    let neighbor = keys.next().unwrap();
    // Keep an unrelated pending row on the page and its ETag in the peer's cache.
    drop(
        gate.hold(At::BeforeCreate, peer.append_once(&neighbor, vec![1]))
            .await,
    );
    let path = format!("{PREFIX}/idempotency/claims/00");
    let cached = store.get(&path).await.unwrap();
    let entries: Vec<_> = keys.take(32).map(|key| (key, vec![2])).collect();
    let key = entries[0].0.clone();
    assert_eq!(owner.append_once(&key, vec![3]).await.unwrap(), pos(1));
    let paused = gate
        .hold(At::BeforeReceiptUpdate, peer.append_keyed(entries))
        .await;
    assert_eq!(owner.compact_receipts().await.unwrap(), 1);
    // A content-based ETag must change even when the remaining rows are identical.
    assert_ne!(store.get(&path).await.unwrap(), cached);
    gate.resume.notify_one();
    assert!(matches!(
        paused.await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(owner.append_once(&key, vec![3]).await.unwrap(), pos(1));
    assert_eq!(replay(&store, 1).await, [3]);
}

#[tokio::test]
async fn compaction_refills_reads_while_a_receipt_is_slow() {
    let (gate, store) = network();
    let writer = open(&store, "compact").await;
    let records: Vec<_> = (0..128).map(|i| (format!("order-{i}"), vec![i])).collect();
    let positions = writer.append_keyed(records.clone()).await.unwrap();
    let pages = store
        .list_prefix(&format!("{PREFIX}/idempotency/claims"))
        .await
        .unwrap()
        .len();
    assert!(pages > 32);
    let reads = gate.reads.load(Ordering::Relaxed);
    let puts = gate.manifest_puts.load(Ordering::Relaxed);
    let mut compact = gate.hold(At::ReceiptRead, writer.compact_receipts()).await;
    // Keep one GET outstanding. The second window must start before
    // this read finishes, but the manifest must remain unchanged.
    tokio::select! {
        result = &mut compact => panic!("published before the last read: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while gate.reads.load(Ordering::Relaxed) < reads + pages {
                tokio::task::yield_now().await;
            }
        }) => result.expect("a slow GET blocked the rest of the group"),
    }
    assert_eq!(gate.manifest_puts.load(Ordering::Relaxed), puts);
    gate.resume.notify_one();
    assert_eq!(compact.await.unwrap(), records.len());
    assert_eq!(writer.append_keyed(records).await.unwrap(), positions);
}

pub(super) fn measured(disk: Arc<dyn ObjectStore>) -> (Arc<Gate>, Arc<Storage>) {
    let gate = Arc::new(Gate {
        disk,
        at: Mutex::new(None),
        puts: AtomicUsize::new(0),
        manifest_conflicts: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
        manifest_puts: AtomicUsize::new(0),
        maintenance_reads: AtomicUsize::new(0),
        ticket_lists: AtomicUsize::new(0),
        ticket_puts: AtomicUsize::new(0),
        fail_next_ticket_list: AtomicBool::new(false),
        fail_next_snapshot: AtomicBool::new(false),
        snapshot_puts: AtomicUsize::new(0),
        snapshot_creates: AtomicUsize::new(0),
        paused: Notify::new(),
        resume: Notify::new(),
        handoff: Mutex::new(None),
    });
    let store = Arc::new(Storage::new(gate.clone()));
    (gate, store)
}

// Fragment 1 contains the prefix. Fragment 2 holds two identical records
// with distinct pending keys, at 2 and 3. Appending 4 puts 1 and 2 under
// one snapshot so a collector can either split or retire it.
async fn setup() -> (Arc<Gate>, Arc<Storage>, S3LogWriter) {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    assert_eq!(writer.append(vec![1]).await.unwrap(), pos(1));
    drop(
        gate.hold(
            At::Published,
            writer.append_keyed(vec![("a", vec![7]), ("b", vec![7])]),
        )
        .await,
    );
    drop(writer);
    let peer = open(&store, "peer").await;
    assert_eq!(peer.append(vec![4]).await.unwrap(), pos(4));
    let manifest = peer.manifest_and_witness().await.unwrap().manifest;
    assert_eq!(manifest.snapshots.len(), 1);
    (gate, store, peer)
}

async fn race(at: At, complete: bool, cutoff: u64) {
    let (gate, store, peer) = setup().await;
    let client = open(&store, "retry").await;
    let retry = gate.hold(at, client.append_once("b", vec![7])).await;
    if complete {
        assert_eq!(peer.append_once("b", vec![7]).await.unwrap(), pos(3));
    }
    collect(&peer, cutoff).await;
    let retired = cutoff == 4;
    let path = prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(2));
    if retired {
        assert!(matches!(
            store.get(&path).await,
            Err(Error::NotFound { .. })
        ));
    }
    let before = store
        .get_with_e_tag(&format!("{PREFIX}/manifest/MANIFEST"))
        .await
        .unwrap();
    gate.resume.notify_one();
    let result = retry.await;
    let audit = open(&store, "audit").await;
    let reopened = audit.append_once("b", vec![7]).await;
    for result in [result, reopened] {
        assert_eq!(result.unwrap(), pos(3), "{at:?}");
    }
    assert!(matches!(
        audit.append_once("b", vec![9]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(
        store
            .get_with_e_tag(&format!("{PREFIX}/manifest/MANIFEST"))
            .await
            .unwrap(),
        before
    );
    assert_eq!(audit.append(vec![5]).await.unwrap(), pos(5));
    if retired {
        assert_eq!(replay(&store, 4).await, [4, 5]);
    } else {
        assert_eq!(replay(&store, 2).await, [7, 7, 4, 5]);
    }
}

#[tokio::test]
async fn completed_while_retry_holds_pending_receipt() {
    race(At::ReceiptRead, true, 4).await;
}

#[tokio::test]
async fn collection_between_manifest_and_fragment_read() {
    for complete in [false, true] {
        race(At::BeforeFragment, complete, 4).await;
    }
}

#[tokio::test]
async fn collection_after_fragment_read() {
    for complete in [false, true] {
        race(At::FragmentRead, complete, 4).await;
    }
}

#[tokio::test]
async fn recreated_fragment_with_matching_setsum_cannot_displace_a_key() {
    let (gate, store, peer) = setup().await;
    let client = open(&store, "retry").await;
    let reader = peer.reader(Default::default()).await.unwrap();
    let fragments = reader
        .scan(pos(2), s3wal::low_level::Limits::UNLIMITED)
        .await
        .unwrap();
    let original = &fragments[0];
    let (_, rows, _, timestamp) = reader.read_records(original).await.unwrap();
    let retry = gate
        .hold(At::BeforeFragment, client.append_once("b", vec![7]))
        .await;
    collect(&peer, 4).await;

    // A delayed PUT has the same logical records but a different upload ID.
    // Trusting this object as the winner would move b to the free tail.
    let (_, sum, _) = s3wal::low_level::upload_fragment(
        &store,
        PREFIX,
        original.seq_no,
        original.start,
        rows.into_iter().map(|(_, data)| data).collect(),
        None,
        timestamp,
    )
    .await
    .unwrap();
    assert_eq!(sum, original.setsum);
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(3));
    assert_eq!(peer.append(vec![5]).await.unwrap(), pos(5));
    assert_eq!(replay(&store, 4).await, [4, 5]);
}

#[tokio::test]
async fn archived_key_cannot_claim_a_free_tail() {
    let (gate, store) = network();
    let peer = open(&store, "original").await;
    assert_eq!(peer.append_once("paid", vec![7]).await.unwrap(), pos(1));
    let client = open(&store, "retry").await;
    // The retry already knows position 2 is available. Only the archive
    // check after receipt creation can tell it that this key is complete.
    let retry = gate
        .hold(At::BeforeClaim, client.append_once("paid", vec![7]))
        .await;
    assert_eq!(
        s3wal::low_level::compact_receipts(&store, PREFIX)
            .await
            .unwrap(),
        1
    );
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(1));
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append(vec![8]).await.unwrap(), pos(2));
    assert_eq!(replay(&store, 1).await, [7, 8]);
}

#[tokio::test]
async fn retry_follows_a_receipt_compacted_during_fragment_read() {
    let (gate, store, peer) = setup().await;
    let client = open(&store, "retry").await;
    let retry = gate
        .hold(At::FragmentRead, client.append_once("b", vec![7]))
        .await;
    assert_eq!(peer.append_once("b", vec![7]).await.unwrap(), pos(3));
    collect(&peer, 4).await;
    // The peer completed b and collection completed a.
    assert_eq!(
        s3wal::low_level::compact_receipts(&store, PREFIX)
            .await
            .unwrap(),
        2
    );
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(3));
    assert_eq!(client.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(replay(&store, 4).await, [4]);
}

#[tokio::test]
async fn collection_replaces_snapshot_but_retains_pending_batch() {
    // The cursor is inside the batch. GC must keep the entire fragment.
    race(At::BeforeSnapshot, false, 3).await;
}

#[tokio::test]
async fn collection_retires_snapshot_under_retry() {
    for complete in [false, true] {
        race(At::BeforeSnapshot, complete, 4).await;
    }
}

#[tokio::test]
async fn stale_retry_follows_an_atomic_claim_moved_before_collection() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    let batch = || vec![vec![7], vec![8]];
    drop(
        gate.hold(At::Claimed, writer.append_many_once("batch", batch()))
            .await,
    );
    let retrying = open(&store, "retry").await;
    let retry = gate
        .hold(At::ReceiptRead, retrying.append_many_once("batch", batch()))
        .await;

    // Another upload wins slot 1. Leave a new pending claim at slot 2.
    let peer = open(&store, "peer").await;
    assert_eq!(peer.append(vec![7]).await.unwrap(), pos(1));
    drop(
        gate.hold(At::Updated, peer.append_many_once("batch", batch()))
            .await,
    );
    collect(&peer, 2).await;
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(2));
    let audit = open(&store, "audit").await;
    assert_eq!(
        audit.append_many_once("batch", batch()).await.unwrap(),
        pos(2)
    );
    assert_eq!(replay(&store, 2).await, [7, 8]);
}

#[tokio::test]
async fn late_acknowledgement_follows_gc_completion() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    let append = gate
        .hold(At::Published, writer.append_once("paid", vec![7]))
        .await;
    let peer = open(&store, "peer").await;
    assert_eq!(peer.append(vec![8]).await.unwrap(), pos(2));
    collect(&peer, 2).await;
    assert_eq!(peer.append_once("paid", vec![7]).await.unwrap(), pos(1));
    gate.resume.notify_one();
    assert_eq!(append.await.unwrap(), pos(1));
    assert_eq!(peer.append_once("paid", vec![7]).await.unwrap(), pos(1));
    assert_eq!(replay(&store, 2).await, [8]);
}

#[tokio::test]
async fn pending_atomic_batch_requires_the_full_published_range() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    let records = vec![vec![1], vec![2]];
    // Interrupt after the manifest PUT but before completing the receipt.
    drop(
        gate.hold(At::Published, writer.append_many_once("a", records.clone()))
            .await,
    );
    check_pending_fragment(&store, "a", records, false).await;
    let retry = open(&store, "restored").await;
    assert_eq!(
        retry
            .append_many_once("a", vec![vec![1], vec![2]])
            .await
            .unwrap(),
        pos(1)
    );
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn pending_batch_member_requires_the_published_byte_length() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    let batch = writer.append_keyed(vec![("a", vec![1]), ("b", vec![2])]);
    drop(gate.hold(At::Published, batch).await);
    check_pending_fragment(&store, "b", vec![vec![2]], true).await;
    let retry = open(&store, "restored").await;
    assert_eq!(retry.append_once("b", vec![2]).await.unwrap(), pos(2));
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn matching_upload_with_a_different_timestamp_cannot_move_the_claim() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    drop(
        gate.hold(At::Published, writer.append_once("a", vec![7]))
            .await,
    );

    // Keep the upload ID and page checksum valid, but contradict the
    // timestamp in the published fragment.
    let path = store
        .list_prefix(&format!("{PREFIX}/idempotency/claims"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let saved = store.get(&path).await.unwrap();
    let mut page: serde_json::Value = serde_json::from_slice(&saved[..saved.len() - 4]).unwrap();
    let row = page["rows"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    let timestamp = &mut row["pending"]["timestamp"];
    *timestamp = serde_json::json!(timestamp.as_u64().unwrap() ^ 1);
    let mut bytes = serde_json::to_vec(&page).unwrap();
    bytes.extend(crc32fast::hash(&bytes).to_be_bytes());
    store
        .put_bytes(&path, bytes, Default::default())
        .await
        .unwrap();

    let retry = open(&store, "retry").await;
    let before = store.get_with_e_tag(&path).await.unwrap();
    let result = retry.append_once("a", vec![7]).await;
    assert!(
        matches!(result, Err(s3wal::Error::InvalidReceipt)),
        "{result:?}"
    );
    advance_cursor(&retry, 2).await;
    assert!(matches!(
        retry.garbage_collect(&Default::default(), None).await,
        Err(s3wal::Error::InvalidReceipt)
    ));
    assert_eq!(store.get_with_e_tag(&path).await.unwrap(), before);
    assert_eq!(replay(&store, 1).await, [7]);
}

#[tokio::test]
async fn pending_receipt_cannot_move_past_an_inconsistent_winner() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    // A competing append wins the slot after the key is claimed.
    drop(
        gate.hold(At::Claimed, writer.append_once("a", vec![3]))
            .await,
    );
    writer.append_many(vec![vec![1], vec![2]]).await.unwrap();
    check_pending_fragment(&store, "a", vec![vec![3]], false).await;
    let retry = open(&store, "restored").await;
    assert_eq!(retry.append_once("a", vec![3]).await.unwrap(), pos(3));
    assert_eq!(replay(&store, 1).await, [1, 2, 3]);
}

async fn check_pending_fragment(
    store: &Arc<Storage>,
    key: &str,
    records: Vec<Vec<u8>>,
    wrong_size: bool,
) {
    let mut pending = Vec::new();
    for path in store
        .list_prefix(&format!("{PREFIX}/idempotency/claims"))
        .await
        .unwrap()
    {
        pending.push((path.clone(), store.get_with_e_tag(&path).await.unwrap()));
    }
    assert!(!pending.is_empty());
    let root = format!("{PREFIX}/manifest/MANIFEST");
    let saved = store.get(&root).await.unwrap();
    let mut manifest = s3wal::low_level::Manifest::decode(&saved).unwrap();
    let entry = &mut manifest.fragments[0];
    // Both changes keep the fragment, its CRC and the logical checksum intact.
    if wrong_size {
        entry.num_bytes -= 1;
    } else {
        entry.limit = pos(2);
    }
    store
        .put_bytes(&root, manifest.encode().unwrap(), Default::default())
        .await
        .unwrap();
    let retry = open(store, "retry").await;
    let reader = retry.reader(Default::default()).await.unwrap();
    let fragment = &reader.manifest().await.unwrap().unwrap().fragments[0];
    assert!(matches!(
        reader.read_records(fragment).await,
        Err(s3wal::Error::CorruptFragment(_))
    ));
    let result = retry.append_many_once(key, records).await;
    assert!(
        matches!(result, Err(s3wal::Error::CorruptFragment(_))),
        "{result:?}"
    );
    for (path, before) in pending {
        assert_eq!(store.get_with_e_tag(&path).await.unwrap(), before);
    }
    store
        .put_bytes(&root, saved.as_ref().clone(), Default::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn live_missing_or_damaged_objects_are_not_expired_claims() {
    let (_, store, peer) = setup().await;
    let path = prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(2));
    let manifest = peer.manifest_and_witness().await.unwrap().manifest;
    store
        .put_bytes(&path, vec![1], Default::default())
        .await
        .unwrap();
    assert!(matches!(
        peer.append_once("b", vec![7]).await,
        Err(s3wal::Error::CorruptFragment(_))
    ));
    store.delete(&path).await.unwrap();
    assert!(
        matches!(peer.append_once("b", vec![7]).await, Err(s3wal::Error::StorageError(e)) if matches!(e.as_ref(), Error::NotFound { .. }))
    );
    store
        .delete(&format!(
            "{PREFIX}/{}",
            manifest.snapshots[0].path_to_snapshot
        ))
        .await
        .unwrap();
    assert!(matches!(
        peer.append_once("b", vec![7]).await,
        Err(s3wal::Error::CorruptManifest(_))
    ));
    assert_eq!(
        peer.manifest_and_witness().await.unwrap().manifest,
        manifest
    );
}

#[tokio::test]
async fn receipts_are_durable_before_the_retention_boundary_advances() {
    let (gate, store, peer) = setup().await;
    let client = open(&store, "retry").await;
    let retry = gate
        .hold(At::BeforeFragment, client.append_once("b", vec![7]))
        .await;
    let gc = Default::default();
    advance_cursor(&peer, 4).await;
    let prepared = peer
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .expect("expected a collection plan");
    // While only the plan exists, the first member can still be resolved.
    assert_eq!(peer.append_once("a", vec![7]).await.unwrap(), pos(2));
    peer.garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    let path = prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(2));
    store.get(&path).await.unwrap();
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(3));
    peer.garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert!(matches!(
        store.get(&path).await,
        Err(Error::NotFound { .. })
    ));
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(audit.append_once("b", vec![7]).await.unwrap(), pos(3));
    assert_eq!(replay(&store, 4).await, [4]);
}

#[tokio::test]
async fn delayed_upload_must_be_published_even_if_the_writer_reopened() {
    for replaced in [false, true] {
        let (gate, store) = network();
        let writer = open(&store, "writer").await;
        writer.append(vec![1]).await.unwrap();
        let peer = open(&store, "peer").await;
        let delayed = gate
            .hold(
                At::BeforeCreate,
                writer.append_with_options_outcome(vec![42], None),
            )
            .await;
        collect(&peer, 2).await;
        if replaced {
            // Losing the GC update retires the epoch with our outstanding PUT.
            assert!(matches!(
                writer.garbage_collect(&Default::default(), None).await,
                Err(s3wal::Error::LogContentionFailure)
            ));
            drop(writer.acquire_fragment_pin(1).await.unwrap());
        }
        gate.resume.notify_one();
        let result = delayed.await.unwrap();
        let reader = crate::handles::open_reader(gate.clone(), PREFIX)
            .await
            .unwrap();
        let tail = reader.next_position().await.unwrap();
        if replaced {
            assert_eq!(tail, pos(2));
            assert_eq!(
                result,
                AppendOutcome::Contended(AppendContention::Indeterminate)
            );
        } else {
            assert_eq!(tail, pos(3));
            assert_eq!(result, AppendOutcome::Contended(AppendContention::Durable));
        }
        // A new writer can still recover an unpublished upload exactly once.
        assert_eq!(replay(&store, 2).await, [42]);
    }
}

#[tokio::test]
async fn delayed_upload_cannot_resurrect_a_slot_retired_after_reopen() {
    let (gate, store) = network();
    let writer = open(&store, "writer").await;
    writer.append(vec![1]).await.unwrap();
    let peer = open(&store, "peer").await;
    let delayed = gate
        .hold(
            At::BeforeCreate,
            writer.append_with_options_outcome(vec![42], None),
        )
        .await;
    collect(&peer, 2).await;
    assert!(matches!(
        writer.garbage_collect(&Default::default(), None).await,
        Err(s3wal::Error::LogContentionFailure)
    ));
    let pin = writer.acquire_fragment_pin(1).await.unwrap();
    // The replacement still sees slot 2 as next, even after the peer
    // fills it, finishes the stale plan and collects that slot too.
    assert_eq!(peer.append(vec![31]).await.unwrap(), pos(2));
    collect(&peer, 3).await;
    collect(&peer, 3).await;
    assert_eq!(peer.append(vec![32]).await.unwrap(), pos(3));
    let slot = prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(2));
    assert!(matches!(
        store.get(&slot).await,
        Err(Error::NotFound { .. })
    ));
    gate.resume.notify_one();
    assert_eq!(
        delayed.await.unwrap(),
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    drop(pin);
    assert!(matches!(
        store.get(&slot).await,
        Err(Error::NotFound { .. })
    ));
    assert_eq!(replay(&store, 3).await, [32]);
}

#[tokio::test]
async fn replanning_cannot_lose_cleanup_during_manifest_publication() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeManifest,
            writer.garbage_collect(&gc, Some(pos(6))),
        )
        .await;
    let peer = open(&store, "peer").await;
    let result = peer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(3)))
        .await;
    assert!(matches!(result, Err(s3wal::Error::Backoff)), "{result:?}");
    // The first collector commits, then crashes before any physical deletes.
    gate.resume.notify_one();
    drop(gate.hold(At::Published, pending).await);
    drop(writer);
    drop(peer);
    let plan: s3wal::low_level::Garbage = serde_json::from_slice(
        &store
            .get(&s3wal::low_level::Garbage::path(PREFIX))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!plan.snapshots_to_drop.is_empty());
    for path in plan.prefixed_paths_to_delete(PREFIX) {
        store.get(&path).await.unwrap();
    }
    let resumed = open(&store, "resumed").await;
    resumed.garbage_collect(&gc, Some(pos(3))).await.unwrap();
    assert_eq!(replay(&store, 6).await, [6, 7, 8]);
    for path in plan.prefixed_paths_to_delete(PREFIX) {
        assert!(
            matches!(
                store.get(&path).await,
                Err(s3wal::low_level::StorageError::NotFound { .. })
            ),
            "{path}"
        );
    }
}

#[tokio::test]
async fn delayed_reservation_cannot_publish_a_replaced_plan() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeRegistry,
            writer.garbage_collect(&gc, Some(pos(6))),
        )
        .await;
    let peer = open(&store, "peer").await;
    assert!(peer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(3)))
        .await
        .unwrap()
        .is_some());
    gate.resume.notify_one();
    assert!(matches!(
        pending.await,
        Err(s3wal::Error::LogContentionFailure)
    ));
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4, 5, 6, 7, 8]);
    peer.garbage_collect(&gc, Some(pos(3))).await.unwrap();
    assert_eq!(replay(&store, 3).await, [3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn cancelled_plan_reset_keeps_the_deletion_list_recoverable() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    assert!(writer
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .is_some());
    let peer = open(&store, "peer").await;
    drop(
        gate.hold(
            At::PlanStored,
            peer.garbage_collect_phase1_compute_garbage(&gc, Some(pos(3))),
        )
        .await,
    );
    drop(peer);
    drop(writer);
    let resumed = open(&store, "resumed").await;
    resumed.garbage_collect(&gc, Some(pos(6))).await.unwrap();
    assert_eq!(replay(&store, 6).await, [6, 7, 8]);
    let retired = prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN);
    assert!(matches!(
        store.get(&retired).await,
        Err(s3wal::low_level::StorageError::NotFound { .. })
    ));
}

#[tokio::test]
async fn registration_wins_against_a_delayed_gc_reservation() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeRegistry,
            writer.garbage_collect(&gc, Some(pos(4))),
        )
        .await;
    advance_cursor(&writer, 2).await;
    gate.resume.notify_one();
    assert!(matches!(
        pending.await,
        Err(s3wal::Error::LogContentionFailure)
    ));
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4, 5, 6, 7, 8]);
    writer.garbage_collect(&gc, None).await.unwrap();
    assert_eq!(replay(&store, 2).await, [2, 3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn cursor_removal_rechecks_the_witness_and_preserves_other_readers() {
    use s3wal::{Cursor, CursorName, CursorStore};
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 4).await;
    let cursors = CursorStore::new(
        Default::default(),
        store.clone(),
        PREFIX.into(),
        "test".into(),
    );
    let name = CursorName::new("slow").unwrap();
    let first = cursors.init(&name, Cursor::default()).await.unwrap();
    let delayed = gate
        .hold(At::BeforeRegistry, cursors.remove(&name, &first))
        .await;
    let next = Cursor {
        position: pos(2),
        ..Default::default()
    };
    let saved = cursors.save(&name, &next, &first).await.unwrap();
    gate.resume.notify_one();
    assert!(matches!(delayed.await,
        Err(s3wal::Error::StorageError(e)) if matches!(&*e, Error::Precondition { .. })
    ));
    assert_eq!(cursors.load(&name).await.unwrap(), Some(saved.clone()));
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert_eq!(replay(&store, 2).await, [2, 3, 4]);

    // An unrelated cursor changes the registry ETag. Retry the removal
    // against that revision without losing the new reader's protection.
    let delayed = gate
        .hold(At::BeforeRegistry, cursors.remove(&name, &saved))
        .await;
    advance_cursor(&writer, 3).await;
    gate.resume.notify_one();
    delayed.await.unwrap();
    assert_eq!(cursors.load(&name).await.unwrap(), None);
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert_eq!(replay(&store, 3).await, [3, 4]);
}

#[tokio::test]
async fn cursor_removal_cannot_restore_an_earlier_registry_etag() {
    use s3wal::{Cursor, CursorName, CursorStore};
    let (_, store) = network();
    let cursors = CursorStore::new(
        Default::default(),
        store.clone(),
        PREFIX.into(),
        "test".into(),
    );
    let name = CursorName::new("temporary").unwrap();
    let path = format!("{PREFIX}/cursor/REGISTRY");
    let mut previous = None;
    for _ in 0..2 {
        let witness = cursors.init(&name, Cursor::default()).await.unwrap();
        cursors.remove(&name, &witness).await.unwrap();
        assert!(matches!(cursors.remove(&name, &witness).await,
            Err(s3wal::Error::StorageError(e)) if matches!(&*e, Error::Precondition { .. })
        ));
        // InMemory assigns unique ETags. Compare bytes for stores that derive
        // their ETags from the contents of the otherwise empty registry.
        let bytes = store.get(&path).await.unwrap();
        assert_ne!(previous.as_ref(), Some(&bytes));
        previous = Some(bytes);
    }
}

#[tokio::test]
async fn removing_the_last_cursor_preserves_the_gc_reservation() {
    use s3wal::{Cursor, CursorName, CursorStore};
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 4).await;
    let cursors = CursorStore::new(
        Default::default(),
        store.clone(),
        PREFIX.into(),
        "test".into(),
    );
    let name = CursorName::new("reader").unwrap();
    let old = cursors.load(&name).await.unwrap().unwrap();
    let gc = Default::default();
    let pending = gate
        .hold(At::BeforeManifest, writer.garbage_collect(&gc, None))
        .await;
    cursors.remove(&name, &old).await.unwrap();
    assert!(cursors.list().await.unwrap().is_empty());
    assert!(matches!(
        cursors.init(&name, Cursor::default()).await,
        Err(s3wal::Error::Backoff)
    ));
    gate.resume.notify_one();
    pending.await.unwrap();
    assert!(matches!(
        writer.garbage_collect(&gc, None).await,
        Err(s3wal::Error::NoSuchCursor(_))
    ));
    assert!(matches!(
        cursors.init(&name, Cursor::default()).await,
        Err(s3wal::Error::GarbageCollected)
    ));
    let registered = cursors.init(&name, old.cursor().clone()).await.unwrap();
    assert!(matches!(cursors.remove(&name, &old).await,
        Err(s3wal::Error::StorageError(e)) if matches!(&*e, Error::Precondition { .. })
    ));
    assert_eq!(cursors.load(&name).await.unwrap(), Some(registered));
}

#[tokio::test]
async fn delayed_registration_rechecks_the_committed_boundary() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let reader = writer.reader(Default::default()).await.unwrap();
    let pending = gate
        .hold(
            At::BeforeRegistry,
            reader.update_intrinsic_cursor(pos(2), 1, "late", false),
        )
        .await;
    writer
        .garbage_collect(&Default::default(), Some(pos(4)))
        .await
        .unwrap();
    gate.resume.notify_one();
    assert!(matches!(pending.await, Err(s3wal::Error::GarbageCollected)));
    assert_eq!(reader.load_intrinsic_cursor().await.unwrap(), None);
}

#[tokio::test]
async fn gc_rechecks_registration_after_receipt_compaction() {
    let (gate, store) = network();
    let writer = open(&store, "collector").await;
    writer.append_once("a", vec![1]).await.unwrap();
    advance_cursor(&writer, 2).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(At::BeforeManifest, writer.garbage_collect(&gc, None))
        .await;
    assert_eq!(
        s3wal::low_level::compact_receipts(&store, PREFIX)
            .await
            .unwrap(),
        1
    );
    let reader = writer.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(pos(1), 2, "late", true)
        .await
        .unwrap()
        .unwrap();
    gate.resume.notify_one();
    assert!(matches!(
        pending.await,
        Err(s3wal::Error::LogContentionFailure)
    ));
    assert_eq!(replay(&store, 1).await, [1]);
}

#[tokio::test]
async fn abandoned_gc_reservation_expires_when_the_manifest_advances() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeManifest,
            writer.garbage_collect(&gc, Some(pos(4))),
        )
        .await;
    drop(pending);
    let peer = open(&store, "peer").await;
    let reader = peer.reader(Default::default()).await.unwrap();
    assert!(matches!(
        reader
            .update_intrinsic_cursor(pos(2), 1, "late", false)
            .await,
        Err(s3wal::Error::Backoff)
    ));
    peer.append(vec![9]).await.unwrap();
    advance_cursor(&peer, 2).await;
    peer.garbage_collect(&gc, None).await.unwrap();
    assert_eq!(replay(&store, 2).await, [2, 3, 4, 5, 6, 7, 8, 9]);
}

#[tokio::test]
async fn cursor_registration_cannot_race_the_final_manifest_put() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let reader = writer.reader(Default::default()).await.unwrap();
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeManifest,
            writer.garbage_collect(&gc, Some(pos(4))),
        )
        .await;
    let result = reader
        .update_intrinsic_cursor(pos(2), 1, "late", false)
        .await;
    assert!(matches!(result, Err(s3wal::Error::Backoff)), "{result:?}");
    assert_eq!(reader.load_intrinsic_cursor().await.unwrap(), None);
    // Registering at the boundary is safe, but rolling back across it isn't.
    advance_cursor(&writer, 4).await;
    let result = reader
        .update_intrinsic_cursor(pos(2), 2, "late", true)
        .await;
    assert!(matches!(result, Err(s3wal::Error::Backoff)), "{result:?}");
    gate.resume.notify_one();
    pending.await.unwrap();
    let result = reader
        .update_intrinsic_cursor(pos(2), 3, "late", true)
        .await;
    assert!(
        matches!(result, Err(s3wal::Error::GarbageCollected)),
        "{result:?}"
    );
    assert_eq!(reader.load_intrinsic_cursor().await.unwrap(), Some(pos(4)));
    assert_eq!(replay(&store, 4).await, [4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn collection_honors_an_intrinsic_cursor_created_during_planning() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeSnapshotPut,
            writer.garbage_collect(&gc, Some(pos(2))),
        )
        .await;
    advance_cursor(&writer, 1).await;
    gate.resume.notify_one();
    let result = pending.await;
    assert!(
        matches!(result, Err(s3wal::Error::GarbageCollectionPrecondition(_))),
        "{result:?}"
    );
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4, 5, 6, 7, 8]);
}

#[tokio::test]
async fn gc_retries_a_rejected_manifest_write_once_against_the_new_tail() {
    for collide_again in [false, true] {
        let (gate, store) = network();
        let writer = crate::gc_recovery::seed(&store, 3).await;
        let collector = open(&store, "collector").await;
        let gc = GarbageCollectionOptions::default();
        let pending = gate
            .hold(
                At::BeforeManifest,
                collector.garbage_collect(&gc, Some(pos(2))),
            )
            .await;
        // The fourth append leaves the planned snapshot split intact.
        writer.append(vec![4]).await.unwrap();
        gate.resume.notify_one();
        let retry = gate.hold(At::BeforeManifest, pending).await;
        assert_eq!(gate.manifest_conflicts.load(Ordering::Relaxed), 1);
        assert_eq!(replay(&store, 1).await, [1, 2, 3, 4]);
        if collide_again {
            writer.append(vec![5]).await.unwrap();
            gate.resume.notify_one();
            assert!(matches!(
                retry.await,
                Err(s3wal::Error::LogContentionFailure)
            ));
            assert_eq!(gate.manifest_conflicts.load(Ordering::Relaxed), 2);
            assert_eq!(replay(&store, 1).await, [1, 2, 3, 4, 5]);
        } else {
            gate.resume.notify_one();
            retry.await.unwrap();
            assert_eq!(replay(&store, 2).await, [2, 3, 4]);
            assert_eq!(collector.append(vec![5]).await.unwrap(), pos(5));
        }
    }
}

#[tokio::test]
async fn gc_retry_honors_a_reader_registered_after_the_conflict() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 3).await;
    let collector = open(&store, "collector").await;
    let gc = GarbageCollectionOptions::default();
    let pending = gate
        .hold(
            At::BeforeManifest,
            collector.garbage_collect(&gc, Some(pos(2))),
        )
        .await;
    writer.append(vec![4]).await.unwrap();
    gate.resume.notify_one();
    // The failed PUT's reservation expired. Register a reader between
    // the retry's registry read and its conditional reservation.
    let retry = gate.hold(At::BeforeRegistry, pending).await;
    advance_cursor(&writer, 1).await;
    gate.resume.notify_one();
    assert!(matches!(
        retry.await,
        Err(s3wal::Error::LogContentionFailure)
    ));
    assert_eq!(gate.manifest_conflicts.load(Ordering::Relaxed), 1);
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn delayed_cleanup_cannot_reset_a_successors_plan() {
    use crate::gc_recovery::{replay, seed};
    let (gate, store) = network();
    let writer = seed(&store, 8).await;
    let gc = GarbageCollectionOptions::default();
    // Hold the acknowledgement of the first collector's manifest PUT.
    let pending = gate
        .hold(At::Published, writer.garbage_collect(&gc, Some(pos(3))))
        .await;
    let next = open(&store, "next").await;
    let original = next
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(3)))
        .await
        .unwrap()
        .unwrap();
    next.garbage_collect_phase3_delete_garbage(&gc, &original)
        .await
        .unwrap();
    let prepared = next
        .garbage_collect_phase1_compute_garbage(&gc, Some(pos(6)))
        .await
        .unwrap()
        .expect("expected a collection plan");
    let before = gate.maintenance_reads.load(Ordering::Relaxed);
    gate.resume.notify_one();
    pending.await.unwrap();
    // The original collector has both the committed plan and the
    // manifest that acknowledged it. It must not reload either one.
    assert_eq!(gate.maintenance_reads.load(Ordering::Relaxed), before);
    assert_eq!(replay(&store, 3).await, [3, 4, 5, 6, 7, 8]);
    next.garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();
    next.garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert_eq!(replay(&store, 6).await, [6, 7, 8]);
}

#[tokio::test]
async fn snapshot_rollover_with_a_moving_cursor() {
    let (gate, store) = network();
    let writer = open(&store, "writer").await;
    // Keep nine records at each cutoff. The cutoff repeatedly
    // splits a leaf as the writer rolls up pairs of snapshots.
    for i in 1..=64u8 {
        assert_eq!(writer.append(vec![i]).await.unwrap(), pos(i.into()));
        if i >= 16 && i % 4 == 0 {
            collect(&writer, u64::from(i - 8)).await;
        }
    }
    assert_eq!(replay(&store, 56).await, (56..=64).collect::<Vec<_>>());
    collect(&writer, 65).await;
    let puts = gate.snapshot_puts.load(Ordering::Relaxed);
    let creates = gate.snapshot_creates.load(Ordering::Relaxed);
    eprintln!("64 appends, {puts} snapshot PUT attempts, {creates} snapshots created");
    assert!(creates > 0);
    assert_eq!(
        puts, creates,
        "a single writer attempted duplicate snapshots"
    );
    assert!(store
        .list_prefix(&format!("{PREFIX}/snapshot"))
        .await
        .unwrap()
        .is_empty());
}

async fn publisher(gate: &Arc<Gate>, prefix: &str) -> ManifestManager {
    // Match independent open calls that wrap the same bucket client.
    ManifestManager::new(
        Default::default(),
        crate::gc_recovery::SMALL_SNAPSHOTS,
        Arc::new(Storage::new(gate.clone())),
        prefix.into(),
        "publisher".into(),
        Arc::new(()),
        Arc::new(()),
    )
    .await
    .unwrap()
}

async fn pending_snapshot() -> (Arc<Gate>, ManifestManager, ManifestManager, Snapshot) {
    let (gate, store) = network();
    let writer = open(&store, "seed").await;
    writer.append(vec![1]).await.unwrap();
    writer.append(vec![2]).await.unwrap();
    let manifest = writer.manifest_and_witness().await.unwrap().manifest;
    let snapshot = manifest
        .generate_snapshot(
            s3wal::low_level::SnapshotOptions {
                fragment_rollover_threshold: 1,
                ..Default::default()
            },
            "owner",
        )
        .unwrap();
    let owner = publisher(&gate, PREFIX).await;
    let peer = publisher(&gate, PREFIX).await;
    (gate, owner, peer, snapshot)
}

#[tokio::test]
async fn overlapping_snapshot_creates_share_only_the_current_put() {
    let (gate, owner, peer, snapshot) = pending_snapshot().await;
    let blocked = gate
        .hold(At::BeforeSnapshotPut, owner.snapshot_install(&snapshot))
        .await;
    let mut copy = snapshot.clone();
    copy.writer = "helper".into();
    let mut helper = std::pin::pin!(peer.snapshot_install(&copy));
    assert!(futures::poll!(&mut helper).is_pending());
    assert_eq!(gate.snapshot_puts.load(Ordering::Relaxed), 1);
    gate.resume.notify_one();
    let (first, second) = tokio::join!(blocked, helper);
    assert_eq!(first.unwrap(), snapshot.to_pointer());
    assert_eq!(second.unwrap(), snapshot.to_pointer());
    assert_eq!(gate.snapshot_puts.load(Ordering::Relaxed), 1);

    // Collection can retire this key before it is needed again.
    let path = Path::from(format!("{PREFIX}/{}", snapshot.path));
    gate.disk.delete(&path).await.unwrap();
    peer.snapshot_install(&copy).await.unwrap();
    assert_eq!(gate.snapshot_creates.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn cancelled_snapshot_upload_releases_waiters() {
    check_takeover(false).await;
}

#[tokio::test]
async fn failed_snapshot_upload_releases_waiters_before_backoff() {
    check_takeover(true).await;
}

async fn check_takeover(fail: bool) {
    let (gate, owner, peer, snapshot) = pending_snapshot().await;
    let mut blocked = gate
        .hold(At::BeforeSnapshotPut, owner.snapshot_install(&snapshot))
        .await;
    let mut helper = std::pin::pin!(peer.snapshot_install(&snapshot));
    assert!(futures::poll!(&mut helper).is_pending());
    assert_eq!(gate.snapshot_puts.load(Ordering::Relaxed), 1);
    if fail {
        gate.fail_next_snapshot.store(true, Ordering::Relaxed);
        gate.resume.notify_one();
        // Keep the owner alive but stop polling it during retry backoff.
        assert!(futures::poll!(&mut blocked).is_pending());
    } else {
        drop(blocked);
    }
    let pointer = tokio::time::timeout(std::time::Duration::from_secs(10), helper)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pointer, snapshot.to_pointer());
    assert_eq!(gate.snapshot_puts.load(Ordering::Relaxed), 2);
    assert_eq!(gate.snapshot_creates.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn snapshot_uploads_are_isolated_by_client_and_prefix() {
    let (gate, owner, _, snapshot) = pending_snapshot().await;
    let blocked = gate
        .hold(At::BeforeSnapshotPut, owner.snapshot_install(&snapshot))
        .await;
    let (other, _) = network();
    for (client, prefix) in [(&other, PREFIX), (&gate, "another")] {
        let store = Storage::new(client.clone());
        ManifestManager::initialize(&Default::default(), &store, prefix, "seed")
            .await
            .unwrap();
        let writer = publisher(client, prefix).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            writer.snapshot_install(&snapshot),
        )
        .await
        .unwrap()
        .unwrap();
        store
            .get(&format!("{prefix}/{}", snapshot.path))
            .await
            .unwrap();
    }
    drop(blocked);
}

async fn competing_writers() -> (Arc<Gate>, Arc<Storage>, S3LogWriter, S3LogWriter) {
    competing_on(crate::support::store()).await
}

async fn competing_on(
    disk: Arc<dyn ObjectStore>,
) -> (Arc<Gate>, Arc<Storage>, S3LogWriter, S3LogWriter) {
    let (gate, store) = measured(disk);
    let owner = open(&store, "owner").await;
    let peer = crate::gc_recovery::open_with_profile(
        &store,
        "peer",
        s3wal::Profile::MultiWriter,
        crate::gc_recovery::SMALL_SNAPSHOTS,
    )
    .await;
    (gate, store, owner, peer)
}

#[tokio::test]
async fn pending_shared_key_keeps_private_claims_together() {
    let (gate, store, owner, peer) = competing_writers().await;
    drop(
        gate.hold(At::Claimed, owner.append_once("shared", vec![1]))
            .await,
    );
    let before = gate.manifest_puts.load(Ordering::Relaxed);
    let batch = vec![("shared", vec![1]), ("a", vec![2]), ("b", vec![3])];
    let positions = peer.append_keyed(batch.clone()).await.unwrap();
    assert_eq!(positions, [pos(1), pos(2), pos(3)]);
    assert_eq!(gate.manifest_puts.load(Ordering::Relaxed), before + 2);
    assert_eq!(replay(&store, 1).await, [1, 2, 3]);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(batch).await.unwrap(), positions);
}

#[tokio::test]
async fn displaced_batch_moves_as_one_fragment_and_keeps_member_positions() {
    let (gate, store, owner, peer) = competing_writers().await;
    let mut batch = Box::pin(peer.append_keyed(vec![("a", vec![7]), ("b", vec![7])]));
    // Repeatedly displace both keys with unrelated uploads of identical bytes.
    for index in 1..=5 {
        let paused = gate.hold(At::BeforeCreate, batch.as_mut()).await;
        assert_eq!(
            owner
                .append_once(&format!("other-{index}"), vec![7])
                .await
                .unwrap(),
            pos(index)
        );
        gate.resume.notify_one();
        drop(paused);
    }
    let before = gate.manifest_puts.load(Ordering::Relaxed);
    assert_eq!(batch.await.unwrap(), [pos(6), pos(7)]);
    assert_eq!(gate.manifest_puts.load(Ordering::Relaxed), before + 1);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("b", vec![7]).await.unwrap(), pos(7));
    assert_eq!(audit.append_once("a", vec![7]).await.unwrap(), pos(6));
    assert_eq!(replay(&store, 1).await, [7; 7]);
}

#[tokio::test]
async fn displaced_batch_never_moves_a_member_that_won_alone() {
    let (gate, store, owner, peer) = competing_writers().await;
    let batch = gate
        .hold(
            At::BeforeCreate,
            peer.append_keyed(vec![("a", vec![1]), ("b", vec![2])]),
        )
        .await;
    // Leave the winning member pending, so its receipt ETag still matches.
    drop(
        gate.hold(At::Published, owner.append_once("b", vec![2]))
            .await,
    );
    gate.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(2), pos(1)]);
    assert_eq!(replay(&store, 1).await, [2, 1]);
}

#[tokio::test]
async fn losing_one_member_update_prevents_the_entire_batch_upload() {
    let (gate, store, owner, peer) = competing_writers().await;
    let batch = gate
        .hold(
            At::BeforeCreate,
            peer.append_keyed(vec![("a", vec![1]), ("b", vec![2])]),
        )
        .await;
    assert_eq!(owner.append_once("other", vec![0]).await.unwrap(), pos(1));
    gate.resume.notify_one();
    // Between checking the winning fragment and moving both receipts,
    // a solo retry moves and commits b. Its old ETag can no longer match.
    let batch = gate.hold(At::FragmentRead, batch).await;
    assert_eq!(owner.append_once("b", vec![2]).await.unwrap(), pos(2));
    gate.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(3), pos(2)]);
    assert_eq!(replay(&store, 1).await, [0, 2, 1]);
}

#[tokio::test]
async fn partial_move_with_a_free_slot_requires_individual_recovery() {
    let (gate, store, owner, peer) = competing_writers().await;
    let entries = vec![("a", vec![7]), ("b", vec![7])];
    let batch = gate
        .hold(At::BeforeCreate, peer.append_keyed(entries))
        .await;
    assert_eq!(owner.append(vec![7]).await.unwrap(), pos(1));
    gate.resume.notify_one();
    let batch = gate.hold(At::FragmentRead, batch).await;

    // A standalone retry moves a to slot 2 without a group ID, then
    // crashes before uploading. The group can move only b. Both receipts
    // now name the same free slot, but only b belongs to the new group.
    drop(
        gate.hold(At::BeforeCreate, owner.append_once("a", vec![7]))
            .await,
    );
    gate.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(2), pos(3)]);
    let audit = open(&store, "audit").await;
    let reader = audit.reader(Default::default()).await.unwrap();
    let fragments = reader
        .scan(pos(2), s3wal::low_level::Limits::UNLIMITED)
        .await
        .unwrap();
    assert_eq!(fragments.len(), 2);
    assert_eq!(audit.append_once("b", vec![7]).await.unwrap(), pos(3));
    assert_eq!(audit.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(audit.append(vec![4]).await.unwrap(), pos(4));
    assert_eq!(replay(&store, 1).await, [7, 7, 7, 4]);
}

#[tokio::test]
async fn stale_member_index_cannot_complete_an_identical_neighbor() {
    let (gate, store) = network();
    let seed = open(&store, "seed").await;
    assert_eq!(seed.append_once("earlier", vec![7]).await.unwrap(), pos(1));
    let writer = open(&store, "batch").await;
    let peer = open(&store, "retry").await;

    // Both new keys share a page. Removing "earlier" shifts their
    // indices together, from 1 and 2 to 0 and 1.
    // Hold a retry with the provisional receipt.
    let entries = vec![
        ("earlier", vec![7]),
        ("order-10", vec![7]),
        ("order-19", vec![7]),
    ];
    let batch = gate
        .hold(At::BeforeReceiptUpdate, writer.append_keyed(entries))
        .await;
    let retry = gate
        .hold(At::ReceiptRead, peer.append_once("order-10", vec![7]))
        .await;
    gate.resume.notify_one();
    // Crash the batch writer after publication. Both records have the
    // expected payload, so only the receipt ETag rejects the stale index.
    drop(gate.hold(At::Published, batch).await);
    gate.resume.notify_one();
    let retry = gate.hold(At::ReceiptConflict, retry).await;
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), pos(2));
    let audit = open(&store, "audit").await;
    assert_eq!(
        audit.append_once("order-19", vec![7]).await.unwrap(),
        pos(3)
    );
    assert_eq!(
        audit.append_once("order-10", vec![7]).await.unwrap(),
        pos(2)
    );
    assert_eq!(audit.append(vec![4]).await.unwrap(), pos(4));
    assert_eq!(replay(&store, 1).await, [7, 7, 7, 4]);
}

#[tokio::test]
async fn half_completed_batch_survives_compaction_and_collection() {
    let (gate, store) = network();
    let writer = open(&store, "batch").await;
    let batch = gate
        .hold(
            At::Published,
            writer.append_keyed(vec![("a", vec![7]), ("b", vec![7])]),
        )
        .await;
    let peer = open(&store, "retry").await;
    assert_eq!(peer.append_once("b", vec![7]).await.unwrap(), pos(2));
    assert_eq!(
        s3wal::low_level::compact_receipts(&store, PREFIX)
            .await
            .unwrap(),
        1
    );
    collect(&peer, 3).await;
    assert_eq!(peer.append_once("b", vec![7]).await.unwrap(), pos(2));
    assert_eq!(peer.append_once("a", vec![7]).await.unwrap(), pos(1));

    // The original writer must follow the GC completion of a and the
    // archived answer for b after losing its receipt update.
    gate.resume.notify_one();
    assert_eq!(batch.await.unwrap(), [pos(1), pos(2)]);
    let audit = open(&store, "audit").await;
    assert_eq!(
        audit
            .append_keyed(vec![("b", vec![7]), ("a", vec![7])])
            .await
            .unwrap(),
        [pos(2), pos(1)]
    );
    assert_eq!(audit.append(vec![3]).await.unwrap(), pos(3));
    assert_eq!(replay(&store, 3).await, [3]);
}

#[tokio::test]
async fn interrupted_batch_move_is_recoverable_by_individual_keys() {
    let (gate, store, owner, peer) = competing_writers().await;
    // Force a second chunk so that the last member is still at slot 1
    // when the first move is interrupted.
    let entries: Vec<_> = (1..=17u8).map(|id| (id.to_string(), vec![id])).collect();
    let batch = gate
        .hold(At::BeforeCreate, peer.append_keyed(entries.clone()))
        .await;
    assert_eq!(owner.append_once("other", vec![0]).await.unwrap(), pos(1));
    gate.resume.notify_one();
    drop(gate.hold(At::Updated, batch).await);
    drop(peer);
    let audit = open(&store, "audit").await;
    for (key, data) in entries {
        let expected = pos(u64::from(data[0]) + 1);
        assert_eq!(audit.append_once(&key, data).await.unwrap(), expected);
    }
    assert_eq!(replay(&store, 1).await, (0..=17).collect::<Vec<_>>());
}

#[tokio::test]
async fn moved_claim_can_publish_without_rereading_the_receipt_or_manifest() {
    let (gate, store, owner, peer) = competing_writers().await;
    drop(
        gate.hold(At::Claimed, peer.append_once("peer", vec![2]))
            .await,
    );
    assert_eq!(owner.append_once("owner", vec![1]).await.unwrap(), pos(1));
    let moved = gate
        .hold(At::Updated, peer.append_once("peer", vec![2]))
        .await;
    let before = gate.reads.load(Ordering::Relaxed);
    gate.resume.notify_one();
    assert_eq!(moved.await.unwrap(), pos(2));
    assert_eq!(gate.reads.load(Ordering::Relaxed), before);
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn delayed_move_cannot_replace_a_newer_claim_after_collection() {
    let (gate, store, owner, peer) = competing_writers().await;
    drop(
        gate.hold(At::Claimed, peer.append_once("peer", vec![3]))
            .await,
    );
    assert_eq!(owner.append_once("first", vec![1]).await.unwrap(), pos(1));
    // The move to slot 2 is durable but the response is delayed. Another
    // writer wins that slot and finishes the pending key at slot 3.
    let moved = gate
        .hold(At::Updated, peer.append_once("peer", vec![3]))
        .await;
    assert_eq!(owner.append_once("second", vec![2]).await.unwrap(), pos(2));
    assert_eq!(owner.append_once("peer", vec![3]).await.unwrap(), pos(3));
    collect(&owner, 3).await;
    let stable = owner.manifest_and_witness().await.unwrap();
    gate.resume.notify_one();
    assert_eq!(moved.await.unwrap(), pos(3));
    assert_eq!(owner.manifest_and_witness().await.unwrap(), stable);
    assert_eq!(owner.cleanup_retired_fragments().await.unwrap(), 0);
    assert_eq!(replay(&store, 3).await, [3]);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("peer", vec![3]).await.unwrap(), pos(3));
}

#[tokio::test]
async fn wide_batch_reconciles_a_member_published_during_the_claim() {
    let (gate, store, owner, peer) = competing_writers().await;
    let entries: Vec<_> = same_page_keys()
        .take(17)
        .zip(1..)
        .map(|(key, n)| (key, vec![n]))
        .collect();
    let batch = gate
        .hold(At::Claimed, peer.append_keyed(entries.clone()))
        .await;
    // The last member wins the slot alone before the batch sees its PUT succeed.
    let (key, bytes) = entries.last().unwrap();
    assert_eq!(owner.append_once(key, bytes.clone()).await.unwrap(), pos(1));
    assert_eq!(owner.compact_receipts().await.unwrap(), 1);
    gate.resume.notify_one();
    let positions = batch.await.unwrap();
    assert_eq!(positions, (2..=17).chain([1]).map(pos).collect::<Vec<_>>());
    assert_eq!(owner.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(
        replay(&store, 1).await,
        [17].into_iter().chain(1..=16).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn delayed_keyed_writes_leave_no_retired_fragments() {
    for (pause, width) in [
        (At::BeforeClaim, None),
        (At::Claimed, None),
        (At::Claimed, Some(2)),
        (At::Claimed, Some(17)),
        (At::BeforeCreate, None),
        (At::BeforeCreate, Some(2)),
    ] {
        let (gate, store, owner, peer) = competing_writers().await;
        let pending = gate
            .hold(pause, async {
                if let Some(width) = width {
                    let entries = (2..2 + width).map(|n| (n.to_string(), vec![n])).collect();
                    peer.append_keyed(entries).await
                } else {
                    peer.append_many_once("batch", vec![vec![2], vec![3]])
                        .await
                        .map(|p| vec![p])
                }
            })
            .await;
        owner.append(vec![1]).await.unwrap();
        collect(&owner, 2).await;
        gate.resume.notify_one();
        let result = pending.await.unwrap();
        let count = width.unwrap_or(2);
        let expected = (2..2 + width.unwrap_or(1))
            .map(|n| pos(n.into()))
            .collect::<Vec<_>>();
        assert_eq!(result, expected);
        assert_eq!(
            owner.cleanup_retired_fragments().await.unwrap(),
            0,
            "{pause:?} width={width:?}"
        );
        assert_eq!(
            peer.append_once("next", vec![4]).await.unwrap(),
            pos((2 + count).into())
        );
        let mut records: Vec<_> = (2..2 + count).collect();
        records.push(4);
        assert_eq!(replay(&store, 2).await, records);
    }
}

#[tokio::test]
async fn claim_refresh_follows_a_peer_completion_after_collection() {
    let (gate, store, owner, peer) = competing_writers().await;
    let pending = gate
        .hold(At::Claimed, peer.append_once("shared", vec![1]))
        .await;
    assert_eq!(owner.append_once("shared", vec![1]).await.unwrap(), pos(1));
    collect(&owner, 2).await;
    gate.resume.notify_one();
    assert_eq!(pending.await.unwrap(), pos(1));
    assert_eq!(owner.cleanup_retired_fragments().await.unwrap(), 0);
    assert_eq!(replay(&store, 2).await, Vec::<u8>::new());
}

#[tokio::test]
async fn claim_refresh_does_not_replace_a_missing_published_fragment() {
    let (gate, store, owner, peer) = competing_writers().await;
    let pending = gate
        .hold(At::Claimed, peer.append_once("peer", vec![2]))
        .await;
    owner.append(vec![1]).await.unwrap();
    let path = prefixed_fragment_path(PREFIX, FragmentSeqNo::BEGIN);
    let saved = store.get(&path).await.unwrap();
    store.delete(&path).await.unwrap();
    gate.resume.notify_one();
    let result = pending.await;
    assert!(matches!(
        store.get(&path).await,
        Err(Error::NotFound { .. })
    ));
    assert!(
        matches!(result, Err(s3wal::Error::StorageError(e)) if matches!(e.as_ref(), Error::NotFound { .. }))
    );
    store
        .put_bytes(&path, saved.as_ref().clone(), PutMode::Create.into())
        .await
        .unwrap();
    assert_eq!(peer.append_once("peer", vec![2]).await.unwrap(), pos(2));
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn published_slot_skips_stale_recovery_write() {
    let (gate, store, owner, peer) = competing_writers().await;
    let delayed = gate
        .hold(At::Claimed, peer.append_once("peer", vec![2]))
        .await;
    assert_eq!(owner.append_once("owner", vec![1]).await.unwrap(), pos(1));
    let before = gate.manifest_puts.load(Ordering::Relaxed);
    let reads = gate.reads.load(Ordering::Relaxed);
    gate.resume.notify_one();
    assert_eq!(delayed.await.unwrap(), pos(2));
    // The generation check already located the winner. Only the fragment
    // read and retention check are needed after it.
    assert_eq!(gate.reads.load(Ordering::Relaxed) - reads, 3);
    assert_eq!(gate.manifest_puts.load(Ordering::Relaxed), before + 1);
    assert_eq!(gate.manifest_conflicts.load(Ordering::Relaxed), 0);
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn unchanged_manifest_still_recovers_an_interrupted_writer() {
    let (gate, store, owner, peer) = competing_writers().await;
    drop(
        gate.hold(At::BeforeManifest, owner.append_once("owner", vec![1]))
            .await,
    );
    drop(owner);
    assert_eq!(peer.append_once("peer", vec![2]).await.unwrap(), pos(2));
    assert_eq!(peer.append_once("owner", vec![1]).await.unwrap(), pos(1));
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

async fn queued_writers() -> (Arc<Gate>, Arc<Storage>, S3LogWriter, S3LogWriter) {
    queued_on(crate::support::store()).await
}

pub(super) async fn queued_on(
    disk: Arc<dyn ObjectStore>,
) -> (Arc<Gate>, Arc<Storage>, S3LogWriter, S3LogWriter) {
    queued_pair(disk, 1, ["owner", "first"]).await
}

pub(super) async fn queued_pair(
    disk: Arc<dyn ObjectStore>,
    offset: u8,
    [winner, loser]: [&str; 2],
) -> (Arc<Gate>, Arc<Storage>, S3LogWriter, S3LogWriter) {
    let (gate, store, owner, peer) = competing_on(disk).await;
    // Lose the first slot to put the independent writer into the queue.
    let first = gate
        .hold(At::Claimed, peer.append_once(loser, vec![offset + 1]))
        .await;
    assert_eq!(
        owner.append_once(winner, vec![offset]).await.unwrap(),
        pos(offset.into())
    );
    gate.resume.notify_one();
    assert_eq!(first.await.unwrap(), pos((offset + 1).into()));
    (gate, store, owner, peer)
}

#[tokio::test]
async fn idle_small_batches_and_latency_writers_skip_tickets() {
    let (gate, _, owner, peer) = competing_writers().await;
    let entries = |n: u8| (0..n).map(|i| (format!("{n}-{i}"), vec![i])).collect();
    peer.append_keyed(entries(16)).await.unwrap();
    owner.append_keyed(entries(17)).await.unwrap();
    assert_eq!(gate.ticket_lists.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn wide_writer_waits_before_claiming_its_first_batch() {
    let (gate, store, owner, peer) = competing_writers().await;
    let queue = format!("{PREFIX}/admission");
    let predecessor = format!("{queue}/{:048x}", 0);
    store
        .put_bytes(&predecessor, vec![], PutMode::Create.into())
        .await
        .unwrap();
    let entries = (0..17).map(|i| (i.to_string(), vec![i])).collect();
    let batch = gate
        .hold(At::BeforeTicketHead, peer.append_keyed(entries))
        .await;
    assert_eq!(store.list_prefix(&queue).await.unwrap().len(), 2);
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    // The head advances the log. The waiting writer must use the new tail.
    assert_eq!(owner.append(vec![42]).await.unwrap(), pos(1));
    store.delete(&predecessor).await.unwrap();
    gate.resume.notify_one();
    assert_eq!(batch.await.unwrap(), (2..19).map(pos).collect::<Vec<_>>());
    assert!(store.list_prefix(&queue).await.unwrap().is_empty());
}

#[tokio::test]
async fn stalled_ticket_head_rechecks_order_before_advancing() {
    let (gate, store, _owner, peer) = queued_writers().await;
    let ticket = |id| format!("{PREFIX}/admission/{id:048x}");
    store
        .put_bytes(&ticket(0), vec![], PutMode::Create.into())
        .await
        .unwrap();
    let waiting = gate
        .hold(
            At::BeforeTicketHead,
            peer.append_keyed(vec![("a", vec![3]), ("b", vec![4])]),
        )
        .await;
    let lists = gate.ticket_lists.load(Ordering::Relaxed);
    let reads = gate.maintenance_reads.load(Ordering::Relaxed);

    // Replace the predecessor while the first HEAD is stuck. Never resume
    // that request. The next HEAD must follow a LIST, without a prefetch.
    store
        .put_bytes(&ticket(1), vec![], PutMode::Create.into())
        .await
        .unwrap();
    store.delete(&ticket(0)).await.unwrap();
    let waiting = tokio::time::timeout(
        std::time::Duration::from_secs(8),
        gate.hold(At::BeforeTicketHead, waiting),
    )
    .await
    .expect("stalled HEAD prevented a fresh ticket listing");
    assert!(gate.ticket_lists.load(Ordering::Relaxed) > lists);
    assert_eq!(gate.maintenance_reads.load(Ordering::Relaxed), reads);
    store.delete(&ticket(1)).await.unwrap();
    gate.resume.notify_one();
    assert_eq!(waiting.await.unwrap(), [pos(3), pos(4)]);
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn final_ticket_list_overlaps_the_manifest_read() {
    let (gate, store, _owner, peer) = queued_writers().await;
    let predecessor = format!("{PREFIX}/admission/{:048x}", 0);
    store
        .put_bytes(&predecessor, vec![], PutMode::Create.into())
        .await
        .unwrap();
    let waiting = gate
        .hold(
            At::BeforeTicketHead,
            peer.append_keyed(vec![("a", vec![3]), ("b", vec![4])]),
        )
        .await;
    store.delete(&predecessor).await.unwrap();

    // Neither request can complete before the other starts.
    *gate.handoff.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    gate.resume.notify_one();
    let positions = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
        .await
        .expect("serialized LIST and manifest GET")
        .unwrap();
    assert!(gate.handoff.lock().unwrap().is_none());
    assert_eq!(positions, [pos(3), pos(4)]);
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4]);
}

#[tokio::test]
async fn released_ticket_allows_a_peer_to_finish_the_receipt() {
    let (gate, store, owner, peer) = queued_writers().await;
    let queue = format!("{PREFIX}/admission");
    let publishing = gate
        .hold(At::BeforeManifest, peer.append_once("last", vec![3]))
        .await;
    assert_eq!(store.list_prefix(&queue).await.unwrap().len(), 1);
    gate.resume.notify_one();
    let mut committing = gate.hold(At::BeforeReceiptUpdate, publishing).await;
    // Drive the real DELETE even while the receipt PUT is paused.
    tokio::select! {
        result = &mut committing => panic!("acknowledged before receipt update: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !store.list_prefix(&queue).await.unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }) => result.expect("ticket held during receipt update"),
    }
    assert_eq!(owner.append_once("last", vec![3]).await.unwrap(), pos(3));
    gate.resume.notify_one();
    assert_eq!(committing.await.unwrap(), pos(3));
    assert_eq!(replay(&store, 1).await, [1, 2, 3]);
}

#[tokio::test]
async fn displaced_writer_still_recovers_an_orphan_at_the_next_slot() {
    let (gate, store, owner, peer) = competing_writers().await;
    drop(
        gate.hold(At::Claimed, peer.append_once("peer", vec![3]))
            .await,
    );
    assert_eq!(owner.append_once("one", vec![1]).await.unwrap(), pos(1));

    // The peer has moved to slot 2. Crash the owner between its fragment
    // and manifest PUTs so the peer must recover it before moving again.
    let moved = gate
        .hold(At::BeforeCreate, peer.append_once("peer", vec![3]))
        .await;
    drop(
        gate.hold(At::BeforeManifest, owner.append_once("two", vec![2]))
            .await,
    );
    gate.resume.notify_one();
    assert_eq!(moved.await.unwrap(), pos(3));
    assert_eq!(peer.append_once("two", vec![2]).await.unwrap(), pos(2));
    assert_eq!(replay(&store, 1).await, [1, 2, 3]);
}

#[tokio::test]
async fn publication_after_etag_check_still_fences_recovery() {
    let (gate, store, owner, peer) = competing_writers().await;
    let original = gate
        .hold(At::BeforeManifest, owner.append_once("owner", vec![1]))
        .await;
    // The conditional GET finds an unchanged manifest. Stop the helper
    // as it reads the unpublished fragment and let the owner win.
    let helper = gate
        .hold(At::BeforeFragment, peer.append_once("peer", vec![2]))
        .await;
    gate.resume.notify_one();
    assert_eq!(original.await.unwrap(), pos(1));
    gate.resume.notify_one();
    assert_eq!(helper.await.unwrap(), pos(2));
    assert_eq!(gate.manifest_conflicts.load(Ordering::Relaxed), 1);
    assert_eq!(replay(&store, 1).await, [1, 2]);
}

#[tokio::test]
async fn cancelled_coalescing_leader_does_not_strand_its_followers() {
    let (gate, store) = network();
    let writer = crate::gc_recovery::open_with_profile(
        &store,
        "shared",
        s3wal::Profile::Throughput,
        crate::gc_recovery::SMALL_SNAPSHOTS,
    )
    .await;
    let mut leader = Box::pin(writer.append_once("leader", vec![1]));
    assert!(futures::poll!(&mut leader).is_pending());
    let mut follower = Box::pin(writer.append_once("follower", vec![2]));
    assert!(futures::poll!(&mut follower).is_pending());
    drop(gate.hold(At::BeforeCreate, leader).await);
    let at = tokio::time::timeout(std::time::Duration::from_secs(10), follower)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(writer.append_once("follower", vec![2]).await.unwrap(), at);
    let other = writer.append_once("leader", vec![1]).await.unwrap();
    assert_ne!(other, at);
    assert_eq!(
        writer
            .reader(Default::default())
            .await
            .unwrap()
            .next_position()
            .await
            .unwrap(),
        pos(3)
    );
}

#[tokio::test]
async fn collector_replans_when_a_peer_splits_a_snapshot_during_traversal() {
    let (gate, store, first) = setup().await;
    let second = open(&store, "collector").await;
    advance_cursor(&first, 4).await;
    let options = Default::default();
    let blocked = gate
        .hold(At::BeforeSnapshot, second.garbage_collect(&options, None))
        .await;
    first.garbage_collect(&options, Some(pos(3))).await.unwrap();
    gate.resume.notify_one();
    blocked.await.unwrap();
    assert_eq!(replay(&store, 4).await, [4]);
}

#[tokio::test]
async fn replay_survives_a_snapshot_split_without_extending_its_range() {
    use futures::TryStreamExt;
    let (gate, store, writer) = setup().await;
    let reader = open(&store, "reader").await;
    let mut stream = reader.replay_from(pos(3));
    let blocked = gate.hold(At::BeforeSnapshot, stream.try_next()).await;
    collect(&writer, 3).await;
    assert_eq!(writer.append(vec![5]).await.unwrap(), pos(5));
    gate.resume.notify_one();
    assert_eq!(blocked.await.unwrap().unwrap().position, pos(3));
    assert_eq!(stream.try_next().await.unwrap().unwrap().position, pos(4));
    assert!(stream.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn replay_reports_a_missing_snapshot_when_retention_is_unchanged() {
    use futures::TryStreamExt;
    let (gate, store, writer) = setup().await;
    let reader = open(&store, "reader").await;
    let mut stream = reader.replay_from(pos(3));
    let blocked = gate.hold(At::BeforeSnapshot, stream.try_next()).await;
    let view = writer.manifest_and_witness().await.unwrap();
    let snapshot = &view.manifest.snapshots[0].path_to_snapshot;
    store.delete(&format!("{PREFIX}/{snapshot}")).await.unwrap();
    writer.append(vec![5]).await.unwrap();
    gate.resume.notify_one();
    assert!(matches!(
        blocked.await,
        Err(s3wal::Error::CorruptManifest(_))
    ));
}

#[tokio::test]
async fn slow_prefetched_reader_cannot_skip_a_collected_range() {
    use futures::TryStreamExt;
    let (gate, store) = network();
    let writer = crate::gc_recovery::seed(&store, 12).await;
    let mut stream = writer.replay_from(pos(1));
    let blocked = gate.hold(At::BeforeFragment, stream.try_next()).await;
    collect(&writer, 9).await;
    gate.resume.notify_one();
    assert!(matches!(blocked.await, Err(s3wal::Error::GarbageCollected)));
    assert_eq!(replay(&store, 9).await, [9, 10, 11, 12]);
}

#[tokio::test]
async fn scale_recovery_requests() {
    for cut in [At::Claimed, At::BeforeManifest, At::Published, At::Updated] {
        let requests = crate::requests::Requests::default();
        let (gate, store) = measured(crate::support::store_with_connector(requests.clone()));
        let log = open(&store, "writer").await;
        requests.take();
        drop(gate.hold(cut, log.append_once("key", vec![42])).await);
        log.close().await.unwrap();
        let interrupted = requests.take();
        let peer = open(&store, "peer").await;
        let reopen = requests.take();
        assert_eq!(peer.append_once("key", vec![42]).await.unwrap(), pos(1));
        eprintln!(
            "recovery cut={cut:?} interrupted={interrupted:?} reopen={reopen:?} retry={:?}",
            requests.take()
        );
        assert_eq!(replay(&store, 1).await, [42]);
    }
}

#[tokio::test]
async fn gc_completes_an_orphaned_atomic_batch_after_collector_restart() {
    let (gate, store) = network();
    let writer = open(&store, "original").await;
    let batch = || vec![vec![1], vec![2]];
    // Lose the publisher before it installs the descriptor. Recovery must
    // cover every shard since the fragment does not identify its keys.
    drop(
        gate.hold(At::BeforeManifest, writer.append_many_once("pair", batch()))
            .await,
    );
    drop(writer);
    let helper = open(&store, "recover").await;
    assert_eq!(helper.append(vec![3]).await.unwrap(), pos(3));
    assert_eq!(
        s3wal::testing::coverage(&helper.manifest_and_witness().await.unwrap().manifest),
        s3wal::testing::ReceiptCoverage::Range(u64::MAX)
    );
    // Stop the collector after the receipt PUT, before the manifest CAS.
    drop(gate.hold(At::Updated, collect(&helper, 3)).await);
    drop(helper);
    let peer = open(&store, "resume").await;
    assert_eq!(peer.compact_receipts().await.unwrap(), 1);
    peer.garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    let audit = open(&store, "audit").await;
    assert_eq!(
        audit.append_many_once("pair", batch()).await.unwrap(),
        pos(1)
    );
    assert!(matches!(
        audit.append_once("pair", vec![1]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(replay(&store, 3).await, [3]);
}

#[tokio::test]
async fn bad_pending_fragment_stops_gc_before_retirement_and_repair_can_resume() {
    let (_, store, peer) = setup().await;
    let path = prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(2));
    let bytes = store.get(&path).await.unwrap();
    let mut broken = (*bytes).clone();
    broken[48] ^= 1;
    let n = broken.len() - 4;
    let crc = crc32fast::hash(&broken[..n]);
    broken[n..].copy_from_slice(&crc.to_be_bytes());
    store
        .put_bytes(&path, broken, Default::default())
        .await
        .unwrap();
    advance_cursor(&peer, 4).await;
    assert!(matches!(
        peer.garbage_collect(&Default::default(), None).await,
        Err(s3wal::Error::CorruptFragment(_))
    ));
    assert_eq!(
        peer.reader(Default::default())
            .await
            .unwrap()
            .oldest_position()
            .await
            .unwrap(),
        pos(1)
    );
    store
        .put_bytes(&path, bytes.as_ref().clone(), Default::default())
        .await
        .unwrap();
    let helper = open(&store, "resume").await;
    helper
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert_eq!(helper.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(helper.append_once("b", vec![7]).await.unwrap(), pos(3));
}

#[tokio::test]
async fn gc_rechecks_a_winning_row_archived_during_its_completion() {
    let (gate, store, peer) = setup().await;
    let helper = open(&store, "helper").await;
    let pending = gate.hold(At::BeforeReceiptUpdate, collect(&peer, 4)).await;
    assert_eq!(helper.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(helper.append_once("b", vec![7]).await.unwrap(), pos(3));
    helper.compact_receipts().await.unwrap();
    gate.resume.notify_one();
    pending.await;
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("a", vec![7]).await.unwrap(), pos(2));
    assert_eq!(audit.append_once("b", vec![7]).await.unwrap(), pos(3));
    assert_eq!(replay(&store, 4).await, [4]);
}

#[tokio::test]
async fn wrong_fragment_size_in_a_snapshot_stops_retirement() {
    let (_, store, peer) = setup().await;
    let manifest = peer.manifest_and_witness().await.unwrap().manifest;
    let path = format!("{PREFIX}/{}", manifest.snapshots[0].path_to_snapshot);
    let mut snapshot: Snapshot = serde_json::from_slice(&store.get(&path).await.unwrap()).unwrap();
    snapshot.fragments[1].num_bytes += 1;
    store
        .put_bytes(
            &path,
            serde_json::to_vec(&snapshot).unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    advance_cursor(&peer, 4).await;
    assert!(peer
        .garbage_collect(&Default::default(), None)
        .await
        .is_err());
    assert_eq!(
        peer.reader(Default::default())
            .await
            .unwrap()
            .oldest_position()
            .await
            .unwrap(),
        pos(1)
    );
}

#[tokio::test]
async fn partial_collection_preserves_coverage_for_pending_overflow_claims() {
    use aws_lc_rs::digest::{digest, SHA256};
    let (gate, store) = network();
    let owner = open(&store, "owner").await;
    owner.append(vec![0]).await.unwrap();
    let keys: Vec<_> = (0..)
        .map(|i| i.to_string())
        .filter(|key| digest(&SHA256, key.as_bytes()).as_ref()[0] >> 2 == 0)
        .take(129)
        .map(|key| (key, vec![1]))
        .collect();
    drop(
        gate.hold(At::Published, owner.append_keyed(keys.clone()))
            .await,
    );
    drop(owner);
    let helper = open(&store, "helper").await;
    helper.append(vec![2]).await.unwrap();
    collect(&helper, 2).await;
    assert_eq!(
        s3wal::testing::coverage(&helper.manifest_and_witness().await.unwrap().manifest),
        s3wal::testing::ReceiptCoverage::Range(1)
    );
    collect(&helper, 131).await;
    let audit = open(&store, "audit").await;
    assert_eq!(
        audit.append_keyed(keys).await.unwrap(),
        (2..131).map(pos).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn a_previous_completion_and_one_helped_member_cannot_certify_a_crashed_batch() {
    let (gate, store) = network();
    let owner = open(&store, "owner").await;
    owner.append_once("previous", vec![0]).await.unwrap();
    drop(
        gate.hold(
            At::Published,
            owner.append_keyed(vec![("a", vec![1]), ("b", vec![2])]),
        )
        .await,
    );
    // The local proof still names the previous manifest. Resolving just
    // "a" must not suppress checks for "b" in this or any later root.
    let helper = open(&store, "helper").await;
    assert_eq!(helper.append_once("a", vec![1]).await.unwrap(), pos(2));
    assert_eq!(helper.append_once("next", vec![3]).await.unwrap(), pos(4));
    let root = helper
        .reader(Default::default())
        .await
        .unwrap()
        .manifest()
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        s3wal::testing::coverage(&root),
        s3wal::testing::ReceiptCoverage::Range(_)
    ));
    collect(&helper, 5).await;
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("b", vec![2]).await.unwrap(), pos(3));
    assert_eq!(audit.append(vec![4]).await.unwrap(), pos(5));
}

#[tokio::test]
async fn partial_gc_narrows_a_range_only_with_a_proven_remaining_tail() {
    for completed in [false, true] {
        let (gate, store) = network();
        let owner = open(&store, "first").await;
        owner.append_once("old", vec![0]).await.unwrap();
        // Keep Storage shared across writers. The new handle has no local
        // proof of the first publication even when its manifest is unchanged.
        let writer = open(&store, "second").await;
        let batch = writer.append_keyed(vec![("a", vec![1]), ("b", vec![2])]);
        if completed {
            batch.await.unwrap();
        } else {
            drop(gate.hold(At::Published, batch).await);
        }
        let reader = writer.reader(Default::default()).await.unwrap();
        let root = reader.manifest().await.unwrap().unwrap();
        let s3wal::testing::ReceiptCoverage::Range(mask) = s3wal::testing::coverage(&root) else {
            panic!("expected coverage for both fragments")
        };
        collect(&writer, 2).await;
        let rest = reader.manifest().await.unwrap().unwrap();
        assert_eq!(
            s3wal::testing::coverage(&rest),
            if completed {
                s3wal::testing::ReceiptCoverage::Clean
            } else {
                s3wal::testing::ReceiptCoverage::Tail(mask)
            }
        );
        collect(&writer, 4).await;
        let audit = open(&store, "audit").await;
        assert_eq!(audit.append_once("a", vec![1]).await.unwrap(), pos(2));
        assert_eq!(audit.append_once("b", vec![2]).await.unwrap(), pos(3));
        assert_eq!(audit.append_once("old", vec![0]).await.unwrap(), pos(1));
    }
}

#[tokio::test]
async fn gc_reserves_the_new_tail_when_a_writer_publishes_during_repair() {
    let (gate, store) = network();
    let owner = open(&store, "owner").await;
    owner.append(vec![1]).await.unwrap();
    collect(&owner, 2).await; // Leave an expired reservation in the registry.
    drop(
        gate.hold(At::Published, owner.append_once("old", vec![2]))
            .await,
    );
    let collector = open(&store, "collector").await;
    advance_cursor(&collector, 3).await;
    let gc = Default::default();
    let repair = gate
        .hold(
            At::BeforeReceiptUpdate,
            collector.garbage_collect(&gc, None),
        )
        .await;

    // The old plan would empty the log. Interrupt a new publication so
    // the collector must keep both its fragment and its pending coverage.
    let peer = open(&store, "peer").await;
    drop(
        gate.hold(At::Published, peer.append_once("new", vec![3]))
            .await,
    );
    gate.resume.notify_one();
    let publish = gate.hold(At::BeforeManifest, repair).await;
    let reader = peer.reader(Default::default()).await.unwrap();
    assert!(matches!(
        reader
            .update_intrinsic_cursor(pos(2), 2, "late", true)
            .await,
        Err(s3wal::Error::Backoff)
    ));
    gate.resume.notify_one();
    publish.await.unwrap();
    assert_eq!(replay(&store, 3).await, [3]);
    assert!(matches!(
        s3wal::testing::coverage(&reader.manifest().await.unwrap().unwrap()),
        s3wal::testing::ReceiptCoverage::Tail(_)
    ));
    // The same handle must allocate after the adopted fragment.
    assert_eq!(collector.append(vec![4]).await.unwrap(), pos(4));
    collect(&collector, 5).await;
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_once("old", vec![2]).await.unwrap(), pos(2));
    assert_eq!(audit.append_once("new", vec![3]).await.unwrap(), pos(3));
    assert_eq!(audit.append(vec![5]).await.unwrap(), pos(5));
}
