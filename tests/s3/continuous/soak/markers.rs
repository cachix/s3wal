//! Experimental ticket policies for the soak only. Each writer owns one
//! adapter. The ordinary client and the recovery sweep see the raw objects.
use std::sync::{
    atomic::{AtomicUsize, Ordering::Relaxed},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use object_store::{path::Path, *};

use super::PREFIX;

#[cfg(test)]
mod races;
pub(super) mod trace;

const BATCH: usize = 16;

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(super) enum Mode {
    Marker,
    Batch,
    Drain,
    Background,
    Manifest,
    Paced,
}

impl Mode {
    pub(super) fn configured() -> Option<Self> {
        match std::env::var("S3WAL_SOAK_RELEASE").as_deref() {
            Ok("marker") => Some(Self::Marker),
            Ok("batch") => Some(Self::Batch),
            Ok("drain") => Some(Self::Drain),
            Ok("background") => Some(Self::Background),
            Ok("manifest") => Some(Self::Manifest),
            Ok("paced") => Some(Self::Paced),
            Ok("current") | Err(std::env::VarError::NotPresent) => None,
            _ => panic!("S3WAL_SOAK_RELEASE must be current, marker, batch, drain, background, manifest or paced"),
        }
    }

    fn uses_hint(self) -> bool {
        matches!(self, Self::Manifest | Self::Paced)
    }
}

fn ticket(path: &Path) -> bool {
    path.as_ref()
        .strip_prefix(PREFIX)
        .and_then(|p| p.strip_prefix("/admission/"))
        .is_some_and(ticket_id)
}

fn ticket_id(id: &str) -> bool {
    id.len() == 48 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn manifest() -> Path {
    Path::from(format!("{PREFIX}/manifest/MANIFEST"))
}

fn attribute() -> Attribute {
    Attribute::Metadata("s3wal-release".into())
}

// LIST doesn't expose user metadata. Read only the headers and accept an
// exact ticket ID in this log. Clock order says nothing about other owners.
async fn hint(disk: &dyn ObjectStore) -> Result<Option<Path>> {
    let response = match disk
        .get_opts(&manifest(), GetOptions::new().with_head(true))
        .await
    {
        Ok(response) => response,
        Err(Error::NotFound { .. }) => return Ok(None),
        Err(err) => return Err(err),
    };
    Ok(response
        .attributes
        .get(&attribute())
        .map(|v| v.as_ref())
        .filter(|id| ticket_id(id))
        .map(|id| Path::from(format!("{PREFIX}/admission/{id}"))))
}

fn released(meta: &ObjectMeta) -> bool {
    meta.size == 1 && ticket(&meta.location)
}

// Ticket names are unique and never reused. Once released, a ticket
// cannot become active again. Two collectors may remove the same key.
async fn remove(disk: &dyn ObjectStore, paths: Vec<Path>) -> Result<()> {
    let mut replies = disk.delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed());
    while let Some(reply) = replies.next().await {
        match reply {
            Ok(_) | Err(Error::NotFound { .. }) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

// Run on restart and after draining all clients. Use a fresh LIST after
// each full chunk so a crash needs no saved cursor or in-memory work list.
pub(super) async fn sweep(disk: &dyn ObjectStore, mode: Mode) -> Result<usize> {
    let prefix = Path::from(format!("{PREFIX}/admission"));
    let latest = if mode.uses_hint() {
        hint(disk).await?
    } else {
        None
    };
    let mut count = 0;
    loop {
        let keys: Vec<_> = disk
            .list(Some(&prefix))
            .try_filter(|m| {
                std::future::ready(
                    released(m) || (m.size == 0 && latest.as_ref() == Some(&m.location)),
                )
            })
            .map_ok(|m| m.location)
            .take(128)
            .try_collect()
            .await?;
        let n = keys.len();
        if n > 0 {
            remove(disk, keys).await?;
            count += n;
        }
        if n < 128 {
            return Ok(count);
        }
    }
}

#[derive(Debug)]
struct Claim {
    path: Path,
    tag: String,
    predecessors: Vec<Path>,
    observed: Option<Path>,
    check_visible: bool,
}

#[derive(Debug, Default)]
struct Hints {
    published: AtomicUsize,
    probes: AtomicUsize,
    hits: AtomicUsize,
    visible: AtomicUsize,
}

#[derive(Debug, Default)]
struct Cleanup {
    task: Option<tokio::task::JoinHandle<Result<()>>>,
    resume: Option<tokio::sync::oneshot::Receiver<()>>,
}

#[derive(Debug, Clone)]
pub(super) struct Tickets {
    disk: Arc<dyn ObjectStore>,
    mode: Mode,
    // The writer's keyed gate serializes turns. Only its own release may
    // mark the ticket. Expiring somebody else's head stays a real delete.
    claim: Arc<Mutex<Option<Claim>>>,
    pending: Arc<tokio::sync::Mutex<Cleanup>>,
    hints: Arc<Hints>,
    pub(super) trace: Option<trace::Client>,
    crash_after_put: bool,
}

impl Tickets {
    pub(super) fn new(disk: Arc<dyn ObjectStore>, mode: Mode) -> Self {
        Self {
            disk,
            mode,
            claim: Default::default(),
            pending: Default::default(),
            hints: Default::default(),
            trace: None,
            crash_after_put: false,
        }
    }

    pub(super) fn report(&self, writer: usize) {
        if self.mode.uses_hint() {
            eprintln!(
                "soak_hint writer={writer} published={} probes={} hits={} visible={}",
                self.hints.published.load(Relaxed),
                self.hints.probes.load(Relaxed),
                self.hints.hits.load(Relaxed),
                self.hints.visible.load(Relaxed)
            );
        }
    }

    pub(super) async fn drain(&self) -> Result<()> {
        let mut pending = self.pending.lock().await;
        if let Some(task) = pending.task.as_mut() {
            // Cancellation while waiting must leave the handle available.
            let result = task.await.expect("ticket cleanup task failed");
            pending.task = None;
            result?;
        }
        Ok(())
    }

    async fn release(&self, path: &Path) -> Result<()> {
        let claim = self.claim.lock().unwrap().take_if(|c| c.path == *path);
        let Some(mut claim) = claim else {
            if let Some(trace) = &self.trace {
                if ticket(path) {
                    trace.mark(path, "expire");
                }
            }
            return self.disk.delete(path).await;
        };
        if let Some(trace) = &self.trace {
            trace.mark(path, "release");
        }
        if matches!(self.mode, Mode::Marker | Mode::Batch | Mode::Drain) {
            let update = PutMode::Update(UpdateVersion {
                e_tag: Some(claim.tag),
                version: None,
            });
            // Never recreate a ticket that a waiter already expired.
            if self
                .disk
                .put_opts(path, vec![1].into(), update.into())
                .await
                .is_err()
            {
                return self.disk.delete(path).await;
            }

            #[cfg(test)]
            if self.crash_after_put {
                std::process::exit(crate::crash_recovery::CRASH);
            }
        }
        match self.mode {
            Mode::Drain => return Ok(()),
            Mode::Batch if claim.predecessors.len() < BATCH - 1 => return Ok(()),
            Mode::Batch | Mode::Marker | Mode::Background | Mode::Manifest | Mode::Paced => (),
        }
        let trace = self.trace.clone().map(|trace| (trace, claim.path.clone()));
        claim.predecessors.push(claim.path);
        let disk = self.disk.clone();
        let mut pending = self.pending.lock().await;
        assert!(pending.task.is_none());
        let resume = pending.resume.take();
        pending.task = Some(tokio::spawn(async move {
            if let Some(wait) = resume {
                let _ = wait.await;
            }
            if let Some((trace, path)) = trace {
                let started = Instant::now();
                let result = remove(&*disk, claim.predecessors).await;
                trace.finish(&path, "delete", started, result.is_ok());
                return result;
            }
            remove(&*disk, claim.predecessors).await
        }));
        Ok(())
    }

    async fn observe_release(&self, path: &Path) -> bool {
        // The ordinary immediate successor pauses 2 ms between HEADs
        // (MIN_POLL in writer/once/turn.rs). In paced mode use the same
        // cadence, spending every fourth poll on the physical ticket.
        // All probes remain inside the writer's original stale deadline.
        let paced = matches!(self.mode, Mode::Paced);
        let attempts = if paced { 3 } else { 1 };
        for _ in 0..attempts {
            self.hints.probes.fetch_add(1, Relaxed);
            let Ok(latest) = hint(&*self.disk).await else {
                // A failed read is inconclusive. Check the ticket now.
                if let Some(trace) = &self.trace {
                    trace.mark(path, "hint_error");
                }
                return false;
            };
            if latest.as_ref() == Some(path) {
                if let Some(trace) = &self.trace {
                    trace.mark(path, "hit");
                }
                let mut current = self.claim.lock().unwrap();
                let Some(claim) = current.as_mut() else {
                    return false;
                };
                claim.observed = latest;
                claim.check_visible = true;
                self.hints.hits.fetch_add(1, Relaxed);
                return true;
            }
            if let Some(trace) = &self.trace {
                trace.mark(
                    path,
                    if latest.is_some() {
                        "hint_other"
                    } else {
                        "hint_absent"
                    },
                );
            }
            if paced {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        false
    }
}

impl std::fmt::Display for Tickets {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ticket experiment ({:?})", self.mode)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Tickets {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        mut opts: PutOptions,
    ) -> Result<PutResult> {
        if self.mode.uses_hint() && matches!(opts.mode, PutMode::Update(_)) && path == &manifest() {
            // Any successful publication ends our advisory priority. Recovery
            // can publish before the caller's own batch. The real fragment
            // and manifest conditions still decide which writes succeed.
            let owner = self.claim.lock().unwrap().as_ref().map(|c| c.path.clone());
            if let Some(owner) = owner {
                opts.attributes
                    .insert(attribute(), owner.filename().unwrap().to_owned().into());
                let put = self
                    .measured(path, true, self.disk.put_opts(path, data, opts))
                    .await?;
                self.hints.published.fetch_add(1, Relaxed);
                #[cfg(test)]
                if self.crash_after_put {
                    std::process::exit(crate::crash_recovery::CRASH);
                }
                return Ok(put);
            }
        }
        if !ticket(path) || !matches!(opts.mode, PutMode::Create) || data.content_length() != 0 {
            return self
                .measured(path, true, self.disk.put_opts(path, data, opts))
                .await;
        }
        self.drain()
            .await
            .expect("failed to clean up released tickets");
        let put = self.disk.put_opts(path, data, opts).await?;
        if let Some(trace) = &self.trace {
            trace.mark(path, "create");
        }
        *self.claim.lock().unwrap() = put.e_tag.clone().map(|tag| Claim {
            path: path.clone(),
            tag,
            predecessors: Vec::new(),
            observed: None,
            check_visible: false,
        });
        Ok(put)
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let probe = opts.head;
        if probe && self.mode.uses_hint() && ticket(path) && self.observe_release(path).await {
            return Err(Error::NotFound {
                path: path.to_string(),
                source: "release observed in manifest".into(),
            });
        }
        let result = self
            .measured(path, false, self.disk.get_opts(path, opts))
            .await?;
        if probe && released(&result.meta) {
            // The successor performs its normal final LIST to recheck order.
            return Err(Error::NotFound {
                path: path.to_string(),
                source: "released admission ticket".into(),
            });
        }
        Ok(result)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let objects = self.disk.list(prefix);
        if !prefix.is_some_and(|p| p.as_ref() == format!("{PREFIX}/admission")) {
            return objects;
        }
        let current = self.claim.clone();
        let batch = matches!(self.mode, Mode::Batch);
        let mut check = None;
        let observed = current.lock().unwrap().as_mut().and_then(|c| {
            c.predecessors.clear();
            if std::mem::take(&mut c.check_visible) {
                check = Some(self.hints.clone());
            }
            c.observed.clone()
        });
        // Filter *before* the writer takes its first 128 entries. Never
        // truncate the visible queue because of old release markers.
        let visible = objects
            .try_filter(move |meta| {
                if observed.as_ref() == Some(&meta.location) {
                    // Count a hit only on the first recheck. The raw LIST
                    // itself shows whether the release beat deletion.
                    if let Some(hints) = check.take() {
                        hints.visible.fetch_add(1, Relaxed);
                    }
                    return std::future::ready(false);
                }
                let marked = released(meta);
                if batch && marked {
                    if let Some(c) = current.lock().unwrap().as_mut() {
                        if meta.location < c.path {
                            c.predecessors.push(meta.location.clone());
                            // A complete group may still be in flight. Only
                            // adopt the trailing partial group. A crash or
                            // partial delete is repaired by the raw sweep.
                            if c.predecessors.len() == BATCH {
                                c.predecessors.clear();
                            }
                        }
                    }
                }
                std::future::ready(!marked)
            })
            .boxed();
        if let Some(trace) = &self.trace {
            if let Some(c) = self.claim.lock().unwrap().as_ref() {
                return trace.list(&c.path, visible);
            }
        }
        visible
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        if self.claim.lock().unwrap().is_none() {
            return self.disk.delete_stream(paths);
        }
        let writer = self.clone();
        paths
            .and_then(move |path| {
                let writer = writer.clone();
                async move {
                    writer.release(&path).await?;
                    Ok(path)
                }
            })
            .boxed()
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.disk.put_multipart_opts(path, opts).await
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.disk.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.disk.copy_opts(from, to, opts).await
    }
}

fn key(i: usize) -> Path {
    Path::from(format!("{PREFIX}/admission/{i:048x}"))
}

async fn create(store: &dyn ObjectStore, path: &Path) {
    store
        .put_opts(path, PutPayload::default(), PutMode::Create.into())
        .await
        .unwrap();
}

#[tokio::test]
async fn restart_finds_a_release_even_if_its_owner_never_drains() {
    let disk = crate::support::store();
    let owner = Tickets::new(disk.clone(), Mode::Batch);
    create(&owner, &key(1)).await;
    owner.delete(&key(1)).await.unwrap();
    // Drop all local state after the conditional PUT and before cleanup.
    drop(owner);
    assert_eq!(disk.head(&key(1)).await.unwrap().size, 1);
    let peer = Tickets::new(disk.clone(), Mode::Marker);
    assert!(matches!(
        peer.head(&key(1)).await,
        Err(Error::NotFound { .. })
    ));
    create(&peer, &key(2)).await;
    assert_eq!(sweep(&*disk, Mode::Batch).await.unwrap(), 1);
    assert_eq!(sweep(&*disk, Mode::Batch).await.unwrap(), 0);
    assert_eq!(disk.head(&key(2)).await.unwrap().size, 0);
    peer.delete(&key(2)).await.unwrap();
    peer.drain().await.unwrap();
    assert!(matches!(
        disk.head(&key(2)).await,
        Err(Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn released_backlog_cannot_hide_a_live_predecessor() {
    let disk = Arc::new(memory::InMemory::new());
    let prefix = Path::from(format!("{PREFIX}/admission"));
    for i in 0..159 {
        disk.put(&key(i), vec![1].into()).await.unwrap();
    }
    create(&*disk, &key(200)).await;
    let peer = Tickets::new(disk.clone(), Mode::Batch);
    create(&peer, &key(201)).await;
    let visible: Vec<_> = peer
        .list(Some(&prefix))
        .take(128)
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(visible, [key(200), key(201)]);
    // Expiring another writer still uses DELETE and retains our claim.
    peer.delete(&key(200)).await.unwrap();
    assert!(matches!(
        disk.head(&key(200)).await,
        Err(Error::NotFound { .. })
    ));
    peer.delete(&key(201)).await.unwrap();
    peer.drain().await.unwrap();
    assert!(matches!(
        disk.head(&key(201)).await,
        Err(Error::NotFound { .. })
    ));
    assert_eq!(sweep(&*disk, Mode::Batch).await.unwrap(), 159 - (BATCH - 1));
    assert_eq!(disk.list(Some(&prefix)).count().await, 0);
}

#[tokio::test]
async fn a_late_release_cannot_recreate_an_expired_ticket() {
    let disk = crate::support::store();
    let owner = Tickets::new(disk.clone(), Mode::Batch);
    create(&owner, &key(1)).await;
    disk.delete(&key(1)).await.unwrap();
    match owner.delete(&key(1)).await {
        Ok(()) | Err(Error::NotFound { .. }) => {}
        Err(e) => panic!("late delete: {e}"),
    }
    assert!(matches!(
        disk.head(&key(1)).await,
        Err(Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn sweep_only_touches_markers_in_the_exact_ticket_namespace() {
    let disk = memory::InMemory::new();
    let other = [
        Path::from(format!("{PREFIX}/admission/not-a-ticket")),
        Path::from(format!("{PREFIX}/admission/{:048x}/child", 1)),
        Path::from(format!("other/admission/{:048x}", 1)),
        Path::from(format!("{PREFIX}/admission/{:048X}", 15)),
    ];
    for path in &other {
        disk.put(path, vec![1].into()).await.unwrap();
    }
    disk.put(&key(2), vec![1, 2].into()).await.unwrap();
    create(&disk, &key(3)).await;
    disk.put(&key(4), vec![1].into()).await.unwrap();
    assert_eq!(sweep(&disk, Mode::Marker).await.unwrap(), 1);
    assert_eq!(disk.list(None).count().await, other.len() + 2);
    assert!(matches!(
        disk.head(&key(4)).await,
        Err(Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn the_next_holder_does_not_resubmit_an_entire_pending_batch() {
    let disk = Arc::new(memory::InMemory::new());
    let prefix = Path::from(format!("{PREFIX}/admission"));
    for i in 0..BATCH {
        disk.put(&key(i), vec![1].into()).await.unwrap();
    }
    let peer = Tickets::new(disk.clone(), Mode::Batch);
    create(&peer, &key(BATCH)).await;
    assert_eq!(peer.list(Some(&prefix)).count().await, 1);
    peer.delete(&key(BATCH)).await.unwrap();
    peer.drain().await.unwrap();
    assert_eq!(sweep(&*disk, Mode::Batch).await.unwrap(), BATCH + 1);
}

#[tokio::test]
async fn background_deletion_publishes_no_hint_and_waits_for_physical_removal() {
    let disk = Arc::new(memory::InMemory::new());
    let owner = Tickets::new(disk.clone(), Mode::Background);
    let peer = Tickets::new(disk.clone(), Mode::Background);
    let version = disk.put(&manifest(), vec![0].into()).await.unwrap();
    create(&owner, &key(1)).await;
    create(&peer, &key(2)).await;
    owner
        .put_opts(
            &manifest(),
            vec![1].into(),
            PutMode::Update(version.into()).into(),
        )
        .await
        .unwrap();
    assert_eq!(hint(&*disk).await.unwrap(), None);
    assert_eq!(peer.head(&key(1)).await.unwrap().size, 0);
    owner.delete(&key(1)).await.unwrap();
    owner.drain().await.unwrap();
    assert!(matches!(
        peer.head(&key(1)).await,
        Err(Error::NotFound { .. })
    ));
    assert_eq!(peer.hints.probes.load(Relaxed), 0);
    assert_eq!(owner.hints.published.load(Relaxed), 0);
}

#[tokio::test]
async fn paced_misses_fall_back_to_the_ticket_and_a_later_match_stops_polling() {
    let disk = Arc::new(memory::InMemory::new());
    let owner = Tickets::new(disk.clone(), Mode::Paced);
    let peer = Tickets::new(disk.clone(), Mode::Paced);
    let version = disk.put(&manifest(), vec![0].into()).await.unwrap();
    let head = key(1);
    create(&owner, &head).await;
    create(&peer, &key(2)).await;
    assert_eq!(peer.head(&head).await.unwrap().size, 0);
    assert_eq!(peer.hints.probes.load(Relaxed), 3);

    // Let the first lookup miss, then publish while the peer is asleep.
    let mut pending = std::pin::pin!(peer.head(&head));
    assert!(futures::poll!(&mut pending).is_pending());
    assert_eq!(peer.hints.probes.load(Relaxed), 4);
    owner
        .put_opts(
            &manifest(),
            vec![1].into(),
            PutMode::Update(version.into()).into(),
        )
        .await
        .unwrap();
    assert!(matches!(pending.await, Err(Error::NotFound { .. })));
    assert_eq!(peer.hints.probes.load(Relaxed), 5);
    assert_eq!(peer.hints.hits.load(Relaxed), 1);
    assert_eq!(disk.head(&head).await.unwrap().size, 0);
    let prefix = Path::from(format!("{PREFIX}/admission"));
    for _ in 0..2 {
        assert_eq!(peer.list(Some(&prefix)).count().await, 1);
        assert_eq!(peer.hints.visible.load(Relaxed), 1);
    }

    // A replacement manifest and a fresh observer force the physical
    // fallback, even when the owner has already removed its ticket.
    disk.put(&manifest(), vec![2].into()).await.unwrap();
    owner.delete(&head).await.unwrap();
    owner.drain().await.unwrap();
    let fresh = Tickets::new(disk.clone(), Mode::Paced);
    create(&fresh, &key(3)).await;
    assert!(matches!(
        fresh.head(&head).await,
        Err(Error::NotFound { .. })
    ));
    assert_eq!(fresh.hints.probes.load(Relaxed), 3);
    assert_eq!(fresh.hints.hits.load(Relaxed), 0);
}

#[tokio::test]
async fn only_a_winning_manifest_update_releases_its_own_ticket() {
    let disk = crate::support::store();
    let owner = Tickets::new(disk.clone(), Mode::Manifest);
    let peer = Tickets::new(disk.clone(), Mode::Manifest);
    create(&owner, &key(2)).await;
    create(&peer, &key(3)).await;
    let stale = disk.put(&manifest(), vec![0].into()).await.unwrap();
    let current = disk.put(&manifest(), vec![1].into()).await.unwrap();
    let publish = |prior: PutResult| {
        let path = manifest();
        let owner = &owner;
        async move {
            owner
                .put_opts(&path, vec![2].into(), PutMode::Update(prior.into()).into())
                .await
        }
    };
    assert!(matches!(
        publish(stale).await,
        Err(Error::Precondition { .. })
    ));
    assert_eq!(hint(&*disk).await.unwrap(), None);
    assert_eq!(peer.head(&key(2)).await.unwrap().size, 0);

    publish(current).await.unwrap();
    assert_eq!(hint(&*disk).await.unwrap(), Some(key(2)));
    assert_eq!(disk.head(&key(2)).await.unwrap().size, 0);
    assert!(matches!(
        peer.head(&key(2)).await,
        Err(Error::NotFound { .. })
    ));
    // An older name can arrive late. The final LIST must still see it,
    // even if another publication replaced the observed release already.
    create(&*disk, &key(1)).await;
    disk.put(&manifest(), vec![3].into()).await.unwrap();
    let prefix = Path::from(format!("{PREFIX}/admission"));
    let visible: Vec<_> = peer
        .list(Some(&prefix))
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(visible, [key(1), key(3)]);
    assert_eq!(peer.hints.visible.load(Relaxed), 1);
    assert_eq!(sweep(&*disk, Mode::Manifest).await.unwrap(), 0);
    let fresh = Tickets::new(disk.clone(), Mode::Manifest);
    assert_eq!(fresh.head(&key(2)).await.unwrap().size, 0);
    owner.delete(&key(2)).await.unwrap();
    owner.drain().await.unwrap();
    assert!(matches!(
        fresh.head(&key(2)).await,
        Err(Error::NotFound { .. })
    ));
    // A turn without any publication still cleans up its own ticket.
    peer.delete(&key(3)).await.unwrap();
    peer.drain().await.unwrap();
    assert_eq!(disk.list(Some(&prefix)).count().await, 1);
}

#[tokio::test]
async fn manifest_sweep_requires_an_exact_id_and_an_empty_ticket_in_this_log() {
    let disk = memory::InMemory::new();
    let other = Path::from(format!("other/admission/{:048x}", 15));
    create(&disk, &other).await;
    create(&disk, &key(15)).await;
    create(&disk, &key(14)).await;
    disk.put(&key(16), vec![1, 2].into()).await.unwrap();
    for (value, removed) in [
        (other.to_string(), 0),
        (format!("{:048X}", 15), 0),
        (format!("{:048x}", 16), 0),
        (format!("{:048x}", 15), 1),
    ] {
        let mut attrs = Attributes::new();
        attrs.insert(attribute(), value.into());
        disk.put_opts(&manifest(), vec![1].into(), attrs.into())
            .await
            .unwrap();
        assert_eq!(sweep(&disk, Mode::Manifest).await.unwrap(), removed);
    }
    assert_eq!(disk.head(&other).await.unwrap().size, 0);
    assert_eq!(disk.head(&key(14)).await.unwrap().size, 0);
    assert!(matches!(
        disk.head(&key(15)).await,
        Err(Error::NotFound { .. })
    ));
    assert_eq!(disk.head(&key(16)).await.unwrap().size, 2);
}

#[tokio::test]
#[ignore = "requires a shared S3 bucket and a child process"]
async fn crash_before_ticket_cleanup() {
    use crate::{
        crash_recovery::{run_child, start_watchdog, WORKER},
        gc_recovery::{open, replay},
        support,
    };
    use object_store::client::ReqwestConnector;
    use s3wal::low_level::Storage;
    use s3wal::LogPosition;

    let endpoint = std::env::var("S3WAL_TEST_ENDPOINT").expect("use benchmarks/rustfs.sh");
    if let Ok(args) = std::env::var(WORKER) {
        start_watchdog();
        let (prefix, mode): (String, Mode) = serde_json::from_str(&args).unwrap();
        let mut tickets = Tickets::new(
            support::s3_store(endpoint.clone(), prefix, ReqwestConnector::default()),
            mode,
        );
        tickets.crash_after_put = true;
        let (_, _, _, peer) = crate::receipt_gc::queued_on(Arc::new(tickets)).await;
        peer.append_once("third", vec![3]).await.unwrap();
        panic!("no release published");
    }

    for mode in [Mode::Marker, Mode::Manifest, Mode::Paced] {
        let prefix = format!("test-{}", uuid::Uuid::new_v4());
        run_child(
            "continuous::soak::markers::crash_before_ticket_cleanup",
            &prefix,
            mode,
        );
        let disk = support::s3_store(endpoint.clone(), prefix, ReqwestConnector::default());
        let store = Arc::new(Storage::new(disk.clone()));
        assert_eq!(sweep(&*disk, mode).await.unwrap(), 1);
        assert_eq!(sweep(&*disk, mode).await.unwrap(), 0);
        let log = open(&store, "restart").await;
        for (id, name) in [(1, "owner"), (2, "first"), (3, "third")] {
            assert_eq!(
                log.append_once(name, vec![id]).await.unwrap(),
                LogPosition::from_offset(id.into())
            );
        }
        log.close().await.unwrap();
        assert_eq!(replay(&store, 1).await, [1, 2, 3]);
    }
}
