//! Advisory queue for hot prefixes. Tickets never authorize a write.
//! The fragment create, receipt checks and manifest CAS still fence it.
use super::{now_micros, Duration, Instant, PutMode, S3LogWriter, Uuid};
use futures::{StreamExt, TryStreamExt};

const STALE_HEAD: Duration = Duration::from_secs(2);
const MIN_POLL: Duration = Duration::from_millis(2);

#[derive(Default)]
pub(in crate::writer) struct Turn {
    path: Option<String>,
    attempted: bool,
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
    pub(super) async fn join(&mut self, log: &S3LogWriter, losses: usize) {
        if self.attempted || log.options.profile != crate::Profile::MultiWriter {
            return;
        }
        {
            let mut state = log.inner.lock().unwrap();
            if losses >= 1 {
                state.admission.busy = 8;
            }
            if state.admission.busy == 0 {
                return;
            }
            state.admission.busy -= 1;
        }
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
            return;
        }
        let mut latency = start
            .elapsed()
            .clamp(Duration::from_millis(4), Duration::from_millis(36));
        self.path = Some(path.clone());
        let mut previous = String::new();
        let mut changed = Instant::now();
        let mut progress = Progress::new(start);
        loop {
            let poll = Instant::now();
            let Ok(keys) = storage.stream_keys(&root) else {
                break;
            };
            let Ok(mut tickets) = keys.take(128).try_collect::<Vec<_>>().await else {
                break;
            };
            tickets.retain(|p| p.strip_prefix(&root).is_some_and(valid_ticket));
            if tickets.len() > 1 {
                log.inner.lock().unwrap().admission.busy = 8;
            }
            tickets.retain(|p| p < &path);
            crate::metrics::queue("admission", tickets.len());
            let Some(head) = tickets.iter().min() else {
                break;
            };
            if !progress.keep_waiting(Instant::now(), tickets.len()) {
                crate::metrics::event("admission_timeout");
                break;
            }
            if *head != previous {
                previous = head.clone();
                changed = Instant::now();
            } else if changed.elapsed() > STALE_HEAD {
                // A crash can strand a ticket. Removing a slow live ticket
                // only lets another writer compete for the same slot.
                crate::metrics::event("ticket_timeout");
                if storage.delete(head).await.is_err() {
                    break;
                }
                // Recheck the order. Many waiters can see the same stalled
                // ticket, but only its immediate successor should advance.
                previous.clear();
                continue;
            }
            latency = latency.min(poll.elapsed().max(Duration::from_millis(4)));
            let delay = progress.delay(latency, tickets.len());
            // With a single predecessor, check just that object until
            // it disappears. Re-list before advancing or clearing it.
            loop {
                tokio::time::sleep(delay).await;
                if tickets.len() != 1
                    || changed.elapsed() >= STALE_HEAD
                    || storage.head(head).await.is_err()
                {
                    break;
                }
            }
        }
    }

    pub(super) fn queued(&self) -> bool {
        self.path.is_some()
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
async fn recheck_order_when_the_only_older_ticket_disappears() {
    use crate::{open_with_profile, Profile, Storage};
    use tokio::time::timeout;

    let disk = std::sync::Arc::new(object_store::memory::InMemory::new());
    let store = Storage::new(disk.clone());
    let log = open_with_profile(disk, "queue", "waiting", Profile::MultiWriter)
        .await
        .unwrap();
    let ticket = |id| format!("queue/admission/{id:048x}");
    store
        .put_bytes(&ticket(1), vec![], PutMode::Create.into())
        .await
        .unwrap();
    let mut turn = Turn::default();
    {
        let join = turn.join(&log, 1);
        tokio::pin!(join);
        let pause = Duration::from_millis(25);
        assert!(timeout(pause, &mut join).await.is_err());
        assert_eq!(store.list_prefix("queue/admission").await.unwrap().len(), 2);

        // A late PUT can place an older ticket ahead of the waiter.
        store
            .put_bytes(&ticket(2), vec![], PutMode::Create.into())
            .await
            .unwrap();
        store.delete(&ticket(1)).await.unwrap();
        assert!(timeout(pause, &mut join).await.is_err());
        store.delete(&ticket(2)).await.unwrap();
        timeout(Duration::from_secs(1), join).await.unwrap();
    }
    turn.release(&log).await;
    assert!(store
        .list_prefix("queue/admission")
        .await
        .unwrap()
        .is_empty());
    log.close().await.unwrap();
}
