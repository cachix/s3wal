//! Low-cardinality instruments shared by all handles. Install the global
//! meter provider before opening the first log. Never attach object names,
//! record contents, idempotency keys, or writer IDs to these measurements.
use std::{sync::LazyLock, time::Instant};

use opentelemetry::{
    global,
    metrics::{Counter, Histogram},
    KeyValue,
};

struct Instruments {
    operations: Counter<u64>,
    bytes: Counter<u64>,
    events: Counter<u64>,
    progress: Counter<u64>,
    latency: Histogram<f64>,
    batch: Histogram<u64>,
    queue: Histogram<u64>,
    lag: Histogram<u64>,
}

static METRICS: LazyLock<Instruments> = LazyLock::new(|| {
    let meter = global::meter("s3wal");
    Instruments {
        operations: meter.u64_counter("s3wal.store.operations").build(),
        bytes: meter
            .u64_counter("s3wal.store.bytes")
            .with_unit("By")
            .build(),
        events: meter.u64_counter("s3wal.events").build(),
        progress: meter.u64_counter("s3wal.maintenance.objects").build(),
        latency: meter.f64_histogram("s3wal.duration").with_unit("s").build(),
        batch: meter.u64_histogram("s3wal.batch.records").build(),
        queue: meter.u64_histogram("s3wal.queue.depth").build(),
        lag: meter.u64_histogram("s3wal.reader.lag").build(),
    }
});

fn labels(kind: &'static str) -> [KeyValue; 1] {
    [KeyValue::new("kind", kind)]
}

pub(crate) fn operation(kind: &'static str) {
    METRICS.operations.add(1, &labels(kind));
    tracing::trace!(target:"s3wal::metrics", metric="store.operations",kind,value=1);
}

pub(crate) fn bytes(kind: &'static str, size: usize) {
    METRICS.bytes.add(size as u64, &labels(kind));
    tracing::trace!(target:"s3wal::metrics", metric="store.bytes",kind,value=size);
}

pub(crate) fn event(kind: &'static str) {
    METRICS.events.add(1, &labels(kind));
    tracing::trace!(target:"s3wal::metrics", metric="events",kind,value=1);
}

pub(crate) fn progress(kind: &'static str, count: usize) {
    METRICS.progress.add(count as u64, &labels(kind));
    tracing::debug!(target:"s3wal::metrics", metric="maintenance.objects",kind,value=count);
}

pub(crate) fn batch(kind: &'static str, count: usize) {
    METRICS.batch.record(count as u64, &labels(kind));
    tracing::trace!(target:"s3wal::metrics", metric="batch.records",kind,value=count);
}

pub(crate) fn queue(kind: &'static str, depth: usize) {
    METRICS.queue.record(depth as u64, &labels(kind));
    tracing::trace!(target:"s3wal::metrics", metric="queue.depth",kind,value=depth);
}

pub(crate) fn lag(records: u64) {
    METRICS.lag.record(records, &[]);
    tracing::trace!(target:"s3wal::metrics", metric="reader.lag",value=records);
}

pub(crate) struct Timer(&'static str, Instant);

pub(crate) fn timer(kind: &'static str) -> Timer {
    Timer(kind, Instant::now())
}

impl Drop for Timer {
    fn drop(&mut self) {
        let kind = self.0;
        let value = self.1.elapsed().as_secs_f64();
        METRICS.latency.record(value, &labels(kind));
        tracing::trace!(target:"s3wal::metrics", metric="duration",kind,value);
    }
}
