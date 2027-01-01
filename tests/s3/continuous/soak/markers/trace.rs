//! Join independent clients' observations only after drain. No trace
//! information is available to the admission algorithm.
use super::*;
use std::collections::BTreeMap;

#[derive(Debug)]
struct Event {
    at: Instant,
    elapsed: Duration,
    writer: usize,
    ticket: Path,
    op: &'static str,
    ok: bool,
    queue: Option<(Path, usize)>,
}

// Describe what the clients knew when a waiter attempted expiry. A
// successful PUT that has not returned yet is not visible to its caller.
#[derive(Debug, Default)]
struct Owner {
    writer: Option<usize>,
    phase: Option<&'static str>,
    front: Option<Instant>,
}

impl Owner {
    fn observe(&mut self, event: &Event) {
        if event.op == "create" {
            self.writer = Some(event.writer);
            self.phase = Some("queued");
        }
        if self.writer != Some(event.writer) || !event.ok {
            return;
        }
        match event.op {
            "list" if event.queue.as_ref().is_some_and(|(_, ahead)| *ahead == 0) => {
                self.phase = Some("at_front");
                self.front = Some(event.at);
            }
            "manifest_put" => self.phase = Some("published"),
            "release" => self.phase = Some("released"),
            "delete" => self.phase = Some("deleted"),
            _ => {}
        }
    }
}

#[derive(Debug, Default)]
pub(in super::super) struct Trace(Mutex<Vec<Event>>);

#[derive(Clone, Debug)]
pub(in super::super) struct Client {
    trace: Arc<Trace>,
    writer: usize,
}

impl Trace {
    pub(in super::super) fn client(self: &Arc<Self>, writer: usize) -> Client {
        Client {
            trace: self.clone(),
            writer,
        }
    }

    pub(in super::super) fn report(&self, start: Instant, expired: usize) {
        let mut events = std::mem::take(&mut *self.0.lock().unwrap());
        events.sort_by_key(|e| e.at);
        assert_eq!(events.iter().filter(|e| e.op == "expire").count(), expired);
        // Ticket numbers preserve key order within this run. Never print
        // object names, payloads, or metadata values.
        let mut ids = BTreeMap::new();
        for event in &events {
            ids.insert(&event.ticket, 0);
            if let Some((head, _)) = &event.queue {
                ids.insert(head, 0);
            }
        }
        for (i, id) in ids.values_mut().enumerate() {
            *id = i + 1;
        }
        let mut owners = vec![];
        owners.resize_with(ids.len() + 1, Owner::default);
        for event in &events {
            let ticket = ids[&event.ticket];
            let owner = &mut owners[ticket];
            owner.observe(event);
            if event.op == "expire" {
                let writer = owner
                    .writer
                    .map_or_else(|| "unknown".to_owned(), |id| id.to_string());
                let front_ms = owner.front.map_or_else(
                    || "unknown".to_owned(),
                    |at| event.at.duration_since(at).as_millis().to_string(),
                );
                eprintln!("soak_expiry ticket={ticket} waiter={} owner={writer} phase={} front_ms={front_ms}",
                    event.writer, owner.phase.unwrap_or("untracked"));
            }
            let (head, ahead) = event
                .queue
                .as_ref()
                .map_or((0, 0), |(head, ahead)| (ids[head], *ahead));
            eprintln!("soak_ticket at_us={} writer={} ticket={} op={} elapsed_us={} ok={} head={head} ahead={ahead}",
                event.at.saturating_duration_since(start).as_micros(), event.writer,
                ids[&event.ticket], event.op, event.elapsed.as_micros(), u8::from(event.ok));
        }
    }
}

impl Client {
    pub(super) fn mark(&self, ticket: &Path, op: &'static str) {
        self.add(ticket, op, Duration::ZERO, true, None);
    }

    pub(super) fn finish(&self, ticket: &Path, op: &'static str, start: Instant, ok: bool) {
        self.add(ticket, op, start.elapsed(), ok, None);
    }

    fn add(
        &self,
        ticket: &Path,
        op: &'static str,
        elapsed: Duration,
        ok: bool,
        queue: Option<(Path, usize)>,
    ) {
        let event = Event {
            at: Instant::now(),
            elapsed,
            writer: self.writer,
            ticket: ticket.clone(),
            op,
            ok,
            queue,
        };
        self.trace.0.lock().unwrap().push(event);
    }

    // RustFS and InMemory return sorted keys. Record only what the writer
    // actually consumes after filtering. Never issue another LIST.
    pub(super) fn list(
        &self,
        own: &Path,
        visible: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let start = Instant::now();
        let client = self.clone();
        let own = own.clone();
        let mut head = None;
        let mut ahead = 0;
        visible
            .inspect_ok(move |m| {
                if m.location < own && ticket(&m.location) {
                    head.get_or_insert_with(|| m.location.clone());
                    ahead += 1;
                } else if m.location == own {
                    let first = head.take().unwrap_or_else(|| own.clone());
                    client.add(&own, "list", start.elapsed(), true, Some((first, ahead)));
                }
            })
            .boxed()
    }
}

impl Tickets {
    pub(super) async fn measured<T>(
        &self,
        path: &Path,
        put: bool,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(client) = &self.trace else {
            return work.await;
        };
        let owner = self.claim.lock().unwrap().as_ref().map(|c| c.path.clone());
        let Some(owner) = owner else {
            return work.await;
        };
        let start = Instant::now();
        let result = work.await;
        let key = path.as_ref();
        let names = if ticket(path) {
            ["ticket_head", "ticket_put"]
        } else if path == &manifest() {
            ["manifest_get", "manifest_put"]
        } else if key.contains("/idempotency/groups/") {
            ["group_get", "group_put"]
        } else if key.contains("/idempotency/claims/") {
            ["page_get", "page_put"]
        } else if key.ends_with(".s3wal") {
            ["fragment_get", "fragment_put"]
        } else if key.contains("/snapshot/") {
            ["snapshot_get", "snapshot_put"]
        } else {
            ["other_get", "other_put"]
        };
        client.finish(&owner, names[usize::from(put)], start, result.is_ok());
        result
    }
}

#[tokio::test]
async fn expired_live_owner_retries_behind_its_successor() {
    use crate::{
        gc_recovery::replay,
        receipt_gc::{queued_on, queued_pair},
    };
    use s3wal::LogPosition;

    let disk = crate::support::store();
    let trace = Arc::new(Trace::default());
    let client = |id| {
        let mut tickets = Tickets::new(disk.clone(), Mode::Manifest);
        tickets.trace = Some(trace.client(id));
        Arc::new(tickets)
    };
    let old = client(0);
    let new = client(1);
    let (gate, store, _, publisher) = queued_on(old.clone()).await;
    old.drain().await.unwrap();
    let (_, _, _, successor) = queued_pair(new.clone(), 3, ["third", "fourth"]).await;
    new.drain().await.unwrap();

    let held = gate
        .hold_before_create(publisher.append_once("sixth", vec![6]))
        .await;
    let ticket = old.claim.lock().unwrap().as_ref().unwrap().path.clone();
    let position = tokio::time::timeout(
        Duration::from_secs(10),
        successor.append_once("fifth", vec![5]),
    )
    .await
    .expect("waiter did not expire the live owner")
    .unwrap();
    assert_eq!(position, LogPosition::from_offset(5));
    assert!(matches!(
        disk.head(&ticket).await,
        Err(Error::NotFound { .. })
    ));
    let mut owner = Owner::default();
    {
        let events = trace.0.lock().unwrap();
        let mut expiries = 0;
        for event in events.iter().filter(|e| e.ticket == ticket) {
            owner.observe(event);
            if event.op == "expire" {
                assert_eq!(event.writer, 1);
                assert_eq!(owner.writer, Some(0));
                assert_eq!(owner.phase, Some("at_front"));
                assert!(event.at.duration_since(owner.front.unwrap()) >= Duration::from_secs(2));
                expiries += 1;
            }
        }
        assert_eq!(expiries, 1);
    }

    assert_eq!(held.await.unwrap(), LogPosition::from_offset(6));
    old.drain().await.unwrap();
    new.drain().await.unwrap();
    assert!(disk
        .list(Some(&Path::from(format!("{PREFIX}/admission"))))
        .next()
        .await
        .is_none());
    for (name, id) in [("fifth", 5), ("sixth", 6)] {
        assert_eq!(
            publisher.append_once(name, vec![id]).await.unwrap(),
            LogPosition::from_offset(id.into())
        );
    }
    assert_eq!(replay(&store, 1).await, [1, 2, 3, 4, 5, 6]);
}
