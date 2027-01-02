//! Measure root rewrite traffic separately from immutable snapshot work.
use super::{meter::metered, support, Suite, KIB};
use s3wal::low_level::{Limits, Manifest, SnapshotOptions, Storage};
use s3wal::LogPosition;
use std::io::BufRead;
use std::sync::{atomic::Ordering::Relaxed, Arc};
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    records: usize,
    payload_bytes: usize,
    at_us: Option<u64>,
}

impl Batch {
    fn messages(self, value: u8) -> Vec<Vec<u8>> {
        (0..self.records)
            .map(|i| {
                let extra = usize::from(i < self.payload_bytes % self.records);
                vec![value; self.payload_bytes / self.records + extra]
            })
            .collect()
    }
}

// Replay only the observed counts and lengths. No original data or bucket
// paths are needed. The v2 envelope costs 48 bytes plus four per record.
fn captured_batches() -> Result<Vec<Batch>> {
    let source: Manifest = serde_json::from_slice(include_bytes!(
        "../../tests/s3_AA_construct_garbage/MANIFEST"
    ))?;
    let mut batches = vec![];
    let mut next = source.fragments[0].start;
    for fragment in source.fragments {
        assert_eq!(next, fragment.start);
        let records = usize::try_from(fragment.limit - fragment.start)?;
        assert!(records > 0);
        batches.push(Batch {
            records,
            payload_bytes: usize::try_from(fragment.num_bytes)?
                .checked_sub(48 + 4 * records)
                .ok_or("fragment too small to reproduce in v2")?,
            at_us: None,
        });
        next = fragment.limit;
    }
    Ok(batches)
}

// Validate the whole schedule before opening a log. The trace contains only
// counts, sizes and relative arrival times, never keys or message bodies.
fn timed_batches(input: impl BufRead) -> Result<Vec<Batch>> {
    let mut batches = vec![];
    let mut previous = 0;
    for (i, line) in input.lines().enumerate() {
        let batch: Batch = serde_json::from_str(&line?)?;
        let at = batch.at_us.ok_or("every batch requires at_us")?;
        if batch.records == 0 || (i == 0 && at != 0) || at < previous {
            return Err(format!("invalid record count or arrival time on line {}", i + 1).into());
        }
        u32::try_from(batch.records)?;
        u32::try_from(batch.payload_bytes.div_ceil(batch.records))?;
        previous = at;
        batches.push(batch);
    }
    if batches.is_empty() {
        return Err("empty batch trace".into());
    }
    Ok(batches)
}

fn percentile(sorted: &[u128], p: usize) -> u128 {
    sorted[(sorted.len() * p).div_ceil(100) - 1]
}

impl Suite {
    pub(super) async fn rollover(mut self, trace: bool) -> Result<()> {
        let (batches, mut thresholds) = if trace {
            let batches = match std::env::var_os("S3WAL_BENCH_TRACE") {
                Some(path) => timed_batches(std::io::BufReader::new(std::fs::File::open(path)?))?,
                // Repeat the observed tail so even the old threshold rolls over.
                None => captured_batches()?.repeat(self.samples),
            };
            (
                batches,
                vec![
                    2048,
                    SnapshotOptions::default().fragment_rollover_threshold,
                    256,
                    64,
                ],
            )
        } else {
            (
                vec![
                    Batch {
                        records: 1,
                        payload_bytes: KIB,
                        at_us: None,
                    };
                    self.samples
                ],
                vec![64, 128, 256, 512, 2048],
            )
        };
        if let Ok(value) = std::env::var("S3WAL_BENCH_ROLLOVER") {
            thresholds = vec![value.parse::<std::num::NonZeroUsize>()?.get()];
        }
        let trials = std::env::var("S3WAL_BENCH_TRIALS")
            .unwrap_or_else(|_| "1".into())
            .parse::<std::num::NonZeroUsize>()?;
        for trial in 1..=trials.get() {
            for &threshold in &thresholds {
                self.rollover_trial(&batches, threshold, trial).await?;
            }
            // Balance early and late slots across trials on a shared host.
            thresholds.rotate_left(1);
        }
        Ok(())
    }

    async fn rollover_trial(
        &mut self,
        batches: &[Batch],
        threshold: usize,
        trial: usize,
    ) -> Result<()> {
        let rtt = self.rtt_ms()?;
        let n = batches.len();
        let requests = self.requests.clone().unwrap_or_default();
        let (store, counts) = metered(support::store_with_connector(requests.clone()));
        self.options = self.options.clone().test_snapshots(SnapshotOptions {
            fragment_rollover_threshold: threshold,
            ..Default::default()
        });
        let writer = self
            .open_writer(Arc::new(Storage::new(store)), "producer")
            .await?;
        requests.rtt_ms.store(rtt.into(), Relaxed);
        requests.take();
        let mut times = Vec::with_capacity(n);
        let mut arrivals = Vec::new();
        let mut rollovers = Vec::new();
        let mut records = 0;
        let start = Instant::now();
        for (i, batch) in batches.iter().enumerate() {
            let messages = batch.messages((i + 1) as u8);
            let due = batch.at_us.map(|us| start + Duration::from_micros(us));
            if let Some(deadline) = due {
                if deadline > Instant::now() {
                    tokio::time::sleep_until(deadline.into()).await;
                }
            }
            let before = counts.snapshot_puts.load(Relaxed);
            let tick = Instant::now();
            let at = writer.append_many(messages).await?;
            let done = Instant::now();
            let micros = (done - tick).as_micros();
            times.push(micros);
            if let Some(deadline) = due {
                // A slow append queues later arrivals behind it. Keep the
                // original schedule so that wait remains visible.
                arrivals.push((done - deadline).as_micros());
            }
            if counts.snapshot_puts.load(Relaxed) > before {
                rollovers.push(micros);
            }
            assert_eq!(at.offset(), records + 1);
            records += batch.records as u64;
        }
        let elapsed = start.elapsed();
        let http = requests.take();
        times.sort_unstable();
        arrivals.sort_unstable();
        rollovers.sort_unstable();
        let reader = writer.reader(Default::default()).await?;
        let snapshots = counts.snapshot_puts.load(Relaxed);
        // A parent is published on a later append than its final child.
        // For long traces check the whole hierarchy via the cold scan below.
        let leaves = (n - 1) / threshold;
        if leaves < SnapshotOptions::default().snapshot_rollover_threshold {
            assert_eq!(snapshots, leaves);
        }
        let tick = Instant::now();
        let files = reader
            .scan(LogPosition::from_offset(1), Limits::UNLIMITED)
            .await?;
        let cold = tick.elapsed();
        requests.rtt_ms.store(0, Relaxed);
        assert_eq!(files.len(), n);
        for (file, batch) in files.iter().zip(batches) {
            assert_eq!(file.limit - file.start, batch.records as u64);
            assert_eq!(
                file.num_bytes,
                (48 + 4 * batch.records + batch.payload_bytes) as u64
            );
        }
        let gets = counts.snapshot_gets.load(Relaxed);
        assert_eq!(gets, snapshots);
        let mut extra = String::new();
        if !arrivals.is_empty() {
            extra.push_str(&format!(
                " arrival_p50_us={} arrival_p95_us={} arrival_p99_us={}",
                percentile(&arrivals, 50),
                percentile(&arrivals, 95),
                percentile(&arrivals, 99)
            ));
        }
        if !rollovers.is_empty() {
            extra.push_str(&format!(" rollover_p50_us={}", percentile(&rollovers, 50)));
        }
        println!(
            "rollover threshold={threshold} n={n} records={records} rtt_ms={rtt} manifest_bytes={} largest={} \
             snapshot_bytes={} snapshot_puts={snapshots} scan_snapshot_gets={gets} cold_scan_us={} \
             http={http:?} elapsed_ms={} p50_us={} p95_us={} p99_us={} trial={trial}{extra}",
            counts.manifest_bytes.load(Relaxed),
            counts.largest.load(Relaxed),
            counts.snapshot_bytes.load(Relaxed),
            cold.as_micros(),
            elapsed.as_millis(),
            percentile(&times, 50), percentile(&times, 95), percentile(&times, 99)
        );
        writer.close().await?;
        Ok(())
    }
}
