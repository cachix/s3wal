//! Attribute only the work inside garbage_collect, excluding opens and producers.
use std::{
    cell::RefCell,
    sync::Once,
    time::{Duration, Instant},
};

use s3wal::{Error, LogPosition, S3LogWriter};
use tracing::{span, Event, Metadata};
use tracing_subscriber::{layer::Context, prelude::*, Layer, Registry};

const PREPARE: &str = "prepare_garbage";
const UPDATE: &str = "garbage_collect_phase2_update_manifest";
const DELETE: &str = "garbage_collect_phase3_delete_garbage";

#[derive(Default)]
struct Totals {
    calls: usize,
    reused: usize,
    prepare: Duration,
    update: Duration,
    delete: Duration,
    reads: usize,
    writes: usize,
    replans: usize,
    conflicts: usize,
}

// Shared callsites can first fire on a producer thread. Register the
// subscriber once for this test binary, but only measure the collector task.
tokio::task_local! {
    static CURRENT: RefCell<Totals>;
}

fn record(f: impl FnOnce(&mut Totals)) {
    let _ = CURRENT.try_with(|current| f(&mut current.borrow_mut()));
}

struct Phases;

impl Layer<Registry> for Phases {
    fn enabled(&self, meta: &Metadata<'_>, _: Context<'_, Registry>) -> bool {
        matches!(
            meta.name(),
            PREPARE
                | UPDATE
                | DELETE
                | "snapshot_get"
                | "snapshot_put"
                | "gc_reuse"
                | "gc_replan"
                | "manifest_conflict"
        )
    }

    fn on_new_span(&self, _: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, Registry>) {
        ctx.span(id)
            .unwrap()
            .extensions_mut()
            .insert(Instant::now());
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, Registry>) {
        let span = ctx.span(&id).unwrap();
        let elapsed = span.extensions().get::<Instant>().unwrap().elapsed();
        record(|a| match span.name() {
            PREPARE => a.prepare += elapsed,
            UPDATE => a.update += elapsed,
            DELETE => a.delete += elapsed,
            _ => unreachable!(),
        });
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, Registry>) {
        // Recovery can also try to publish a manifest after a conflict.
        // Count only conditional writes made in phase two.
        let Some(phase) = ctx.lookup_current() else {
            return;
        };
        record(|a| match (phase.name(), event.metadata().name()) {
            (PREPARE, "snapshot_get") => a.reads += 1,
            (PREPARE, "snapshot_put") => a.writes += 1,
            (PREPARE, "gc_reuse") => a.reused += 1,
            (PREPARE, "gc_replan") => a.replans += 1,
            (UPDATE, "manifest_conflict") => a.conflicts += 1,
            _ => {}
        });
    }
}

pub(super) struct Profile {
    success: Totals,
    retry: Totals,
}

impl Profile {
    pub fn new() -> Self {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            tracing::subscriber::set_global_default(Registry::default().with(Phases)).unwrap()
        });
        Self {
            success: Totals::default(),
            retry: Totals::default(),
        }
    }

    pub async fn collect(&mut self, log: &S3LogWriter, cutoff: LogPosition) -> Result<(), Error> {
        let (result, attempt) = CURRENT
            .scope(RefCell::default(), async {
                let result = log.garbage_collect(&Default::default(), Some(cutoff)).await;
                (result, CURRENT.with(RefCell::take))
            })
            .await;
        let total = if result.is_ok() {
            &mut self.success
        } else {
            &mut self.retry
        };
        total.calls += 1;
        total.prepare += attempt.prepare;
        total.update += attempt.update;
        total.delete += attempt.delete;
        total.reads += attempt.reads;
        total.writes += attempt.writes;
        total.replans += attempt.replans;
        total.reused += attempt.reused;
        total.conflicts += attempt.conflicts;
        result
    }

    pub fn report(&self, layout: &str) {
        let ms = |d: Duration| d.as_secs_f64() * 1000.;
        for (outcome, t) in [("ok", &self.success), ("retry", &self.retry)] {
            eprintln!(
                "gc snapshots={layout} outcome={outcome} calls={} manifest_conflicts={} \
                 reused={} replans={} snapshot_gets={} snapshot_puts={} \
                 prepare_ms={:.2} update_ms={:.2} delete_ms={:.2}",
                t.calls,
                t.conflicts,
                t.reused,
                t.replans,
                t.reads,
                t.writes,
                ms(t.prepare),
                ms(t.update),
                ms(t.delete),
            );
        }
    }
}

#[tokio::test]
async fn stale_collector_counts_conflict_then_replan() {
    use crate::gc_recovery::{open, replay, seed};
    let storage = std::sync::Arc::new(crate::support::storage());
    let mut profile = Profile::new();
    let writer = seed(&storage, 5).await;
    let stale = open(&storage, "stale").await;
    // The sixth append folds two leaves into a parent. The stale
    // collector still plans to split the second leaf at position 4.
    writer.append(vec![6]).await.unwrap();
    let cutoff = LogPosition::from_offset(4);
    assert!(matches!(
        profile.collect(&stale, cutoff).await,
        Err(Error::LogContentionDurable)
    ));
    assert_eq!(profile.retry.conflicts, 1);
    assert_eq!(profile.retry.reads, 2);
    assert_eq!(profile.retry.writes, 1);
    assert_eq!(profile.retry.delete, Duration::ZERO);

    let fresh = open(&storage, "fresh").await;
    profile.collect(&fresh, cutoff).await.unwrap();
    assert_eq!(profile.success.replans, 1);
    assert_eq!(profile.success.reused, 0);
    assert_eq!(profile.success.conflicts, 0);
    assert_eq!(replay(&storage, 4).await, [4, 5, 6]);
}

#[tokio::test]
async fn resumed_plan_skips_snapshot_work() {
    use crate::gc_recovery::{open, seed};
    let storage = std::sync::Arc::new(crate::support::storage());
    let mut profile = Profile::new();
    let writer = seed(&storage, 5).await;
    let cutoff = LogPosition::from_offset(4);
    assert!(writer
        .garbage_collect_phase1_compute_garbage(&Default::default(), Some(cutoff))
        .await
        .unwrap());
    let fresh = open(&storage, "fresh").await;
    profile.collect(&fresh, cutoff).await.unwrap();
    assert_eq!(profile.success.reused, 1);
    assert_eq!(profile.success.replans, 0);
    assert_eq!(profile.success.reads, 0);
    assert_eq!(profile.success.writes, 0);
}
