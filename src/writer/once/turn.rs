//! Advisory queue for hot prefixes. Tickets never authorize a write.
//! The fragment create, receipt checks and manifest CAS still fence it.
use super::{now_micros, Duration, Instant, PutMode, S3LogWriter, Uuid};
use futures::{StreamExt, TryStreamExt};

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
}

impl Progress {
    fn new(start: Instant) -> Self {
        Self {
            start,
            last: start,
            best: usize::MAX,
        }
    }

    fn keep_waiting(&mut self, now: Instant, ahead: usize) -> bool {
        if ahead < self.best {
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
            } else if changed.elapsed() > Duration::from_secs(2) {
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
            let ahead = tickets.len().min(64) as u32 - 1;
            // Farther back, allow peers time to finish several store
            // operations per turn. Poll promptly near the head.
            let delay = latency.saturating_mul(3 * ahead + 2 * ahead.saturating_sub(3));
            tokio::time::sleep(delay.clamp(Duration::from_millis(2), Duration::from_millis(1200)))
                .await;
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
