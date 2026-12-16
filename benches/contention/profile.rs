//! Measure recovery within each logical append, including all of its retries.
use std::cell::RefCell;
use std::future::Future;
use std::time::{Duration, Instant};

use tracing::{span, subscriber, Metadata};
use tracing_subscriber::{layer::Context, prelude::*, Layer, Registry};

use super::{Error, Sample};

#[derive(Default)]
pub(super) struct Recovery {
    opens: usize,
    refreshes: usize,
    publishes: usize,
    load: Duration,
    probe: Duration,
    refresh: Duration,
    publish: Duration,
    errors: usize,
    conflicts: usize,
    manifest_conflict: bool,
    pub(super) reconciled: bool,
    pub(super) already_published: bool,
    pub(super) unresolved: bool,
}

// Each logical append gets a fresh scope, including all its retries. This
// isolates producers polled by try_join_all and excludes the spawned flusher's
// ordinary PUTs from both the recovery counters and the adaptive trigger.
tokio::task_local! {
    static CURRENT: RefCell<Recovery>;
}

pub(super) async fn measure(
    next: impl Future<Output = Result<Sample, Error>>,
) -> Result<Sample, Error> {
    CURRENT
        .scope(RefCell::default(), async {
            let mut sample = next.await?;
            sample.recovery = CURRENT.with(RefCell::take);
            Ok(sample)
        })
        .await
}

pub(crate) fn transport_error() {
    let _ = CURRENT.try_with(|r| r.borrow_mut().errors += 1);
}

pub(crate) fn precondition_failed(manifest_put: bool) {
    let _ = CURRENT.try_with(|r| {
        let mut r = r.borrow_mut();
        r.conflicts += 1;
        r.manifest_conflict |= manifest_put;
    });
}

pub(super) fn manifest_conflict() -> bool {
    CURRENT
        .try_with(|r| r.borrow().manifest_conflict)
        .unwrap_or(false)
}

struct Timings;

impl Layer<Registry> for Timings {
    fn enabled(&self, meta: &Metadata<'_>, _: Context<'_, Registry>) -> bool {
        matches!(
            meta.name(),
            "manifest_open"
                | "recovery_probe"
                | "recovery_refresh"
                | "recovery_publish"
                | "append_reconcile"
                | "append_already_published"
                | "append_unresolved"
        )
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, Registry>) {
        let _ = CURRENT.try_with(|r| {
            let mut r = r.borrow_mut();
            match event.metadata().name() {
                "append_reconcile" => r.reconciled = true,
                "append_already_published" => r.already_published = true,
                "append_unresolved" => r.unresolved = true,
                _ => {}
            }
        });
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
        let _ = CURRENT.try_with(|r| {
            let mut r = r.borrow_mut();
            match span.name() {
                "manifest_open" => {
                    r.opens += 1;
                    r.load += elapsed;
                }
                "recovery_probe" => r.probe += elapsed,
                "recovery_refresh" => {
                    r.refreshes += 1;
                    r.refresh += elapsed;
                }
                "recovery_publish" => {
                    r.publishes += 1;
                    r.publish += elapsed;
                }
                _ => unreachable!(),
            }
        });
    }
}

pub(super) fn install() -> subscriber::DefaultGuard {
    subscriber::set_default(Registry::default().with(Timings))
}

pub(super) fn report(samples: &[Sample]) {
    let mut slowest = samples.iter().collect::<Vec<_>>();
    slowest.sort_unstable_by_key(|s| std::cmp::Reverse(s.elapsed));
    for (group, records) in [
        ("all", &slowest[..]),
        ("slowest", &slowest[..samples.len().div_ceil(100)]),
    ] {
        let mut total = Recovery::default();
        let mut elapsed = Duration::ZERO;
        for s in records {
            let r = &s.recovery;
            total.opens += r.opens;
            total.refreshes += r.refreshes;
            total.refresh += r.refresh;
            total.publishes += r.publishes;
            total.load += r.load;
            total.probe += r.probe;
            total.publish += r.publish;
            total.errors += r.errors;
            total.conflicts += r.conflicts;
            elapsed += s.elapsed;
        }
        let recovery = total.load + total.probe + total.refresh + total.publish;
        let ms = |t: Duration| t.as_secs_f64() * 1000.;
        let published = records
            .iter()
            .filter(|s| s.recovery.already_published)
            .count();
        let unresolved = records.iter().filter(|s| s.recovery.unresolved).count();
        let unconfirmed = records
            .iter()
            .filter(|s| {
                s.recovery.reconciled && matches!(s.outcome, Err(Error::LogContentionFailure))
            })
            .count();
        println!("  {group} n={} opens={} refreshes={} publishes={} http_412={} transport_errors={} load_ms={:.1} probe_ms={:.1} refresh_ms={:.1} publish_ms={:.1} recovery={:.1}% total_ms={:.1} already_published={published} unresolved_uploads={unresolved} unconfirmed_publications={unconfirmed}",
            records.len(), total.opens, total.refreshes, total.publishes, total.conflicts, total.errors, ms(total.load), ms(total.probe), ms(total.refresh), ms(total.publish), ms(recovery)*100./ms(elapsed), ms(elapsed));
    }
}
