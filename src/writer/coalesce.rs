//! Opportunistic batching on a single Throughput handle. A caller drives
//! each upload. Dropping that future closes the replies, so peers can
//! reconcile their original requests without a background task.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{oneshot, Semaphore};

use crate::{Error, LogPosition, Profile, S3LogWriter};

const MEMBERS: usize = 16;
const BYTES: usize = 1024 * 1024;

type Entry = (String, Vec<u8>);
struct Waiting {
    input: Weak<Entry>,
    reply: oneshot::Sender<LogPosition>,
}

pub(super) struct Keyed {
    slots: Semaphore,
    pub(super) gate: tokio::sync::Mutex<()>,
    queue: Mutex<VecDeque<Waiting>>,
}

impl Default for Keyed {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(MEMBERS * 2),
            gate: Default::default(),
            queue: Default::default(),
        }
    }
}

impl S3LogWriter {
    pub(super) async fn coalesce(&self, key: &str, data: Vec<u8>) -> Result<LogPosition, Error> {
        if self.options.profile != Profile::Throughput
            || key.is_empty()
            || key.len().saturating_add(data.len()) > BYTES
        {
            return self.append_serialized(key, vec![data]).await;
        }
        if self.keyed.slots.available_permits() == 0 {
            crate::metrics::event("keyed_backpressure");
        }
        let _slot = self.keyed.slots.acquire().await.unwrap();
        let input = Arc::new((key.to_owned(), data));
        let (reply, mut result) = oneshot::channel();
        {
            let mut queue = self.keyed.queue.lock().unwrap();
            queue.retain(|item| !item.reply.is_closed());
            queue.push_back(Waiting {
                input: Arc::downgrade(&input),
                reply,
            });
            crate::metrics::queue("keyed", queue.len());
        }
        loop {
            let _guard = tokio::select! {
                biased;
                result = &mut result => match result {
                    Ok(at) => return Ok(at),
                    // Cancellation or a batch error (possibly another
                    // caller's conflicting key). Resolve just this key.
                    Err(_) => break,
                },
                guard = self.keyed.gate.lock() => guard,
            };
            tokio::task::yield_now().await;
            let mut entries = Vec::new();
            let mut replies = Vec::new();
            let mut bytes = 0;
            {
                let mut queue = self.keyed.queue.lock().unwrap();
                while entries.len() < MEMBERS {
                    let Some(item) = queue.pop_front() else { break };
                    let Some(entry) = item.input.upgrade() else {
                        continue;
                    };
                    bytes += entry.0.len() + entry.1.len();
                    if bytes > BYTES {
                        queue.push_front(item);
                        break;
                    }
                    entries.push((*entry).clone());
                    replies.push(item.reply);
                }
            }
            if let Ok(positions) = self.append_keyed_inner(entries).await {
                for (reply, position) in replies.into_iter().zip(positions) {
                    let _ = reply.send(position);
                }
            }
        }
        let (_, data) = Arc::unwrap_or_clone(input);
        self.append_serialized(key, vec![data]).await
    }
}
