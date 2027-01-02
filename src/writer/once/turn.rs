//! Advisory queue for hot prefixes. Tickets never authorize a write.
//! The fragment create, receipt checks and manifest CAS still fence it.
use super::{now_micros, Duration, Instant, S3LogWriter, Uuid};
use crate::storage::{PutMode, StorageError};
use crate::{LogPosition, ManifestManager, ManifestManagerFactory, ManifestPublisher, Profile};
use futures::{StreamExt, TryStreamExt};

const STALE_HEAD: Duration = Duration::from_secs(2);
const MIN_POLL: Duration = Duration::from_millis(2);

// Give the immediate successor one interval to clear the head. Everyone
// else can still recover the queue if that successor is also gone.
fn head_expired(ahead: usize, observed: Duration) -> bool {
    let timeout = if ahead == 1 {
        STALE_HEAD
    } else {
        STALE_HEAD * 2
    };
    observed >= timeout
}

#[derive(Default)]
pub(in crate::writer) struct Turn {
    path: Option<String>,
    attempted: bool,
    standalone: bool,
    pub(super) alone: bool,
    pub(super) waited: bool,
}

// Do not send all writers back into contention when a long queue
// is still moving. Only a new best rank renews the wait budget.
struct Progress {
    start: Instant,
    last: Instant,
    best: usize,
    turn_time: Option<Duration>,
}

impl Progress {
    fn new(start: Instant) -> Self {
        Self {
            start,
            last: start,
            best: usize::MAX,
            turn_time: None,
        }
    }

    // Estimate the time for half the remaining turns, leaving the
    // head out so its immediate successor can poll promptly. Bound the
    // estimate by request latency in case a slow writer just left.
    fn delay(&self, latency: Duration, ahead: usize) -> Duration {
        let step = self
            .turn_time
            .map_or(latency * 6, |d| (d / 2).clamp(latency * 3, latency * 12));
        let peers = ahead.saturating_sub(1).min(64) as u32;
        (step * peers).clamp(MIN_POLL, STALE_HEAD)
    }

    fn keep_waiting(&mut self, now: Instant, ahead: usize) -> bool {
        if ahead < self.best {
            if self.best != usize::MAX {
                self.turn_time = Some(now.duration_since(self.last) / (self.best - ahead) as u32);
            }
            self.last = now;
            self.best = ahead;
        }
        now.duration_since(self.last) < Duration::from_secs(15)
            && now.duration_since(self.start) < Duration::from_secs(60)
    }
}

impl Turn {
    pub(super) fn standalone() -> Self {
        Self {
            standalone: true,
            ..Self::default()
        }
    }

    // A standalone operation has published its only slot. A keyed
    // batch can still have other members to reconcile under this ticket.
    pub(super) async fn finish_single<F: std::future::Future>(
        &mut self,
        log: &S3LogWriter,
        commit: F,
    ) -> F::Output {
        if self.standalone && self.path.is_some() {
            tokio::join!(commit, self.release(log)).0
        } else {
            commit.await
        }
    }

    pub(super) async fn join(&mut self, log: &S3LogWriter, losses: usize) {
        self.join_with(log, losses, || async {}).await;
    }

    // No positions have been reserved on this fresh manager. Read its
    // next position without cloning the manifest or making another GET.
    async fn idle_publisher(log: &S3LogWriter, tail: LogPosition) -> Option<ManifestManager> {
        let factory = &log.new_manifest_publisher;
        let root = format!("{}/admission/", factory.prefix);
        let mut tickets = factory.storage.stream_keys(&root).ok()?;
        let (ticket, manager) = tokio::join!(tickets.try_next(), factory.open_publisher());
        if ticket.ok()?.is_some() {
            return None;
        }
        let manager = manager.ok()?;
        (manager.next_fragment_start().await.ok()? == tail).then_some(manager)
    }

    // The first wide batch takes a ticket. Only the last publisher can
    // see its own end position at the current tail. Any peer or probe
    // error discards both reads and sends us through normal admission.
    pub(super) async fn join_wide(&mut self, log: &S3LogWriter) -> Option<ManifestManager> {
        if self.attempted || log.options.profile != Profile::MultiWriter {
            return None;
        }
        let last = log.hints().admission.solo_tail.take();
        if let Some(tail) = last {
            if let Some(manager) = Self::idle_publisher(log, tail).await {
                // Leave attempted clear so a slot loss can still queue.
                self.alone = true;
                return Some(manager);
            }
        }
        self.wait(log, || async {}).await;
        None
    }

    // Read only when this call acquired a ticket. Overlap one attempt
    // with the final LIST. A late ticket invalidates the entire result,
    // including errors, so the callback must only perform reads.
    pub(super) async fn join_with<F: std::future::Future>(
        &mut self,
        log: &S3LogWriter,
        losses: usize,
        read: impl Fn() -> F,
    ) -> Option<F::Output> {
        if self.attempted || log.options.profile != Profile::MultiWriter {
            return None;
        }
        {
            let mut state = log.hints();
            if losses >= 1 {
                state.admission.busy = 8;
            }
            if state.admission.busy == 0 {
                return None;
            }
            state.admission.busy -= 1;
        }
        self.wait(log, read).await
    }

    async fn wait<F: std::future::Future>(
        &mut self,
        log: &S3LogWriter,
        read: impl Fn() -> F,
    ) -> Option<F::Output> {
        self.attempted = true;
        let factory = &log.new_manifest_publisher;
        let storage = &factory.storage;
        let root = format!("{}/admission/", factory.prefix);
        let path = format!("{root}{:016x}{}", now_micros(), Uuid::new_v4().simple());
        let _timer = crate::metrics::timer("admission");
        let start = Instant::now();
        if storage
            .put_bytes(&path, vec![], PutMode::Create.into())
            .await
            .is_err()
        {
            return None;
        }
        let mut latency = start
            .elapsed()
            .clamp(Duration::from_millis(4), Duration::from_millis(36));
        self.path = Some(path.clone());
        let mut previous = String::new();
        let mut changed = Instant::now();
        let mut progress = Progress::new(start);
        let mut speculative = Some(&read);
        let mut prefetch = None;
        loop {
            let poll = Instant::now();
            let Ok(keys) = storage.stream_keys(&root) else {
                break;
            };
            let listing = keys.take(128).try_collect::<Vec<_>>();
            let (tickets, prepared) = if let Some(pending) = prefetch.take() {
                let (tickets, result) = tokio::join!(listing, pending);
                (tickets, Some(result))
            } else {
                (listing.await, None)
            };
            let Ok(mut tickets) = tickets else {
                break;
            };
            tickets.retain(|p| p.strip_prefix(&root).is_some_and(valid_ticket));
            // Only a first LIST containing exactly our ticket is quiet.
            self.alone = !self.waited && tickets.len() == 1 && tickets[0] == path;
            if tickets.len() > 1 {
                log.hints().admission.busy = 8;
            }
            tickets.retain(|p| p < &path);
            crate::metrics::queue("admission", tickets.len());
            let Some(head) = tickets.iter().min() else {
                if prepared.is_some() {
                    return prepared;
                }
                break;
            };
            self.waited = true;
            if !progress.keep_waiting(Instant::now(), tickets.len()) {
                crate::metrics::event("admission_timeout");
                break;
            }
            if *head != previous {
                previous = head.clone();
                changed = Instant::now();
            } else if head_expired(tickets.len(), poll.duration_since(changed)) {
                // Use the start of this LIST. Time spent waiting for its
                // response says nothing about whether the head stayed put.
                // A crash can strand a ticket. Removing a slow live ticket
                // only lets another writer compete for the same slot.
                crate::metrics::event("ticket_timeout");
                if storage.delete(head).await.is_err() {
                    break;
                }
                // Other waiters can still race us. Recheck the order.
                previous.clear();
                continue;
            }
            latency = latency.min(poll.elapsed().max(Duration::from_millis(4)));
            let delay = progress.delay(latency, tickets.len());
            // All probes of the same predecessor share a deadline. A
            // stalled HEAD must give way to a fresh LIST, just like an
            // error. Only a confirmed disappearance permits prefetch.
            let deadline = changed + STALE_HEAD;
            loop {
                tokio::time::sleep(delay).await;
                if tickets.len() != 1 || Instant::now() >= deadline {
                    break;
                }
                match tokio::time::timeout_at(deadline.into(), storage.head(head)).await {
                    Ok(Ok(_)) => continue,
                    Ok(Err(StorageError::NotFound { .. })) => {
                        prefetch = speculative.take().map(|start| start())
                    }
                    Ok(Err(_)) | Err(_) => (),
                }
                break;
            }
        }
        drop(_timer);
        Some(read().await)
    }

    pub(super) async fn release(&mut self, log: &S3LogWriter) {
        if let Some(path) = self.path.take() {
            let _ = log.new_manifest_publisher.storage.delete(&path).await;
        }
    }
}

pub(crate) fn valid_ticket(name: &str) -> bool {
    name.len() == 48
        && name
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

#[test]
fn successor_gets_first_chance_to_clear_the_head() {
    let before = STALE_HEAD - Duration::from_millis(1);
    assert!(!head_expired(1, before));
    assert!(head_expired(1, STALE_HEAD));
    for ahead in [2, 8, 32, 128] {
        assert!(!head_expired(ahead, STALE_HEAD + before));
        assert!(head_expired(ahead, STALE_HEAD * 2));
    }
}

#[test]
fn wait_budget_tracks_progress_but_has_a_hard_limit() {
    let start = Instant::now();
    let mut progress = Progress::new(start);
    let at = |s| start + Duration::from_secs(s);
    assert!(progress.keep_waiting(at(0), 32));
    assert!(progress.keep_waiting(at(12), 20));
    assert!(progress.keep_waiting(at(18), 10));
    assert!(progress.keep_waiting(at(26), 11));
    assert!(!progress.keep_waiting(at(33), 10));
    let mut long = Progress::new(start);
    for ahead in (2..=7).rev() {
        assert!(long.keep_waiting(at((7 - ahead) * 10), ahead as usize));
    }
    assert!(!long.keep_waiting(at(60), 1));
}

#[test]
fn polling_tracks_turn_time_without_delaying_the_next_writer() {
    let ms = Duration::from_millis;
    let start = Instant::now();
    let mut progress = Progress::new(start);
    let latency = ms(10);
    assert!(progress.keep_waiting(start, 12));
    assert_eq!(progress.delay(latency, 12), ms(660));
    // Four writers finished in 800ms, so allow 100ms per earlier
    // ticket beyond the head. Losing a place is not progress.
    assert!(progress.keep_waiting(start + ms(800), 8));
    assert_eq!(progress.delay(latency, 8), ms(700));
    assert!(progress.keep_waiting(start + ms(900), 9));
    assert_eq!(progress.delay(latency, 9), ms(800));
    assert!(progress.keep_waiting(start + ms(920), 7));
    assert_eq!(progress.delay(latency, 7), ms(360));
    assert_eq!(progress.delay(latency, 1), ms(2));
    assert_eq!(progress.delay(latency, 128), ms(2000));
}

#[tokio::test]
async fn two_abandoned_tickets_cannot_strand_the_queue() {
    use crate::{builder, Profile, Storage};

    let disk = std::sync::Arc::new(object_store::memory::InMemory::new());
    let store = Storage::new(disk.clone());
    let log = builder(disk, "queue")
        .writer_id("waiting")
        .profile(Profile::MultiWriter)
        .open()
        .await
        .unwrap()
        .into_low_level();
    for id in [1, 2] {
        let path = format!("queue/admission/{id:048x}");
        store
            .put_bytes(&path, vec![], PutMode::Create.into())
            .await
            .unwrap();
    }

    let mut turn = Turn::default();
    turn.join(&log, 1).await;
    assert_eq!(
        store.list_prefix("queue/admission").await.unwrap(),
        [turn.path.clone().unwrap()]
    );
    turn.release(&log).await;
    log.close().await.unwrap();
}

#[tokio::test]
async fn recheck_order_when_the_only_older_ticket_disappears() {
    use crate::{builder, Profile, Storage};
    use tokio::time::timeout;

    let disk = std::sync::Arc::new(object_store::memory::InMemory::new());
    let store = Storage::new(disk.clone());
    let log = builder(disk, "queue")
        .writer_id("waiting")
        .profile(Profile::MultiWriter)
        .open()
        .await
        .unwrap()
        .into_low_level();
    let ticket = |id| format!("queue/admission/{id:048x}");
    for late in [false, true] {
        store
            .put_bytes(&ticket(1), vec![], PutMode::Create.into())
            .await
            .unwrap();
        let mut turn = Turn::default();
        let reads = std::cell::Cell::new(0);
        let read = || async {
            let count = reads.get() + 1;
            reads.set(count);
            if late && count == 1 {
                Err("stale")
            } else {
                Ok(count)
            }
        };
        {
            let join = turn.join_with(&log, 1, read);
            tokio::pin!(join);
            let pause = Duration::from_millis(25);
            assert!(timeout(pause, &mut join).await.is_err());
            assert_eq!(store.list_prefix("queue/admission").await.unwrap().len(), 2);
            assert_eq!(reads.get(), 0);

            // A late PUT can place an older ticket ahead of the waiter.
            if late {
                store
                    .put_bytes(&ticket(2), vec![], PutMode::Create.into())
                    .await
                    .unwrap();
            }
            store.delete(&ticket(1)).await.unwrap();
            if late {
                assert!(timeout(pause, &mut join).await.is_err());
                assert_eq!(reads.get(), 1);
                store.delete(&ticket(2)).await.unwrap();
            }
            let expected = if late { 2 } else { 1 };
            assert_eq!(
                timeout(Duration::from_secs(1), join).await.unwrap(),
                Some(Ok(expected))
            );
        }
        // Reusing a turn for a nested operation never starts a second probe.
        assert_eq!(turn.join_with(&log, 1, read).await, None);
        assert_eq!(reads.get(), if late { 2 } else { 1 });
        turn.release(&log).await;
        assert!(store
            .list_prefix("queue/admission")
            .await
            .unwrap()
            .is_empty());
    }
    log.close().await.unwrap();
}
