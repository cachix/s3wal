//! Independent writers competing for fragment slots on a single log.
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::future::try_join_all;
use rand::Rng;
use s3wal::{
    Error, FragmentSeqNo, Limits, LogPosition, LogWriter, Manifest, ManifestManagerFactory,
    S3FragmentManagerFactory, S3LogWriter, S3ManifestManagerFactory,
};

use super::{payload, Suite, KIB};

mod mixed;
mod profile;
mod sustained;
pub(super) use profile::{precondition_failed, transport_error};

type Writer = LogWriter<(FragmentSeqNo, LogPosition), S3FragmentManagerFactory, Manifests>;

// Both factories address the same log. Only the recovery policy differs.
// Switch on the next reopen, never in the middle of a publication.
struct Manifests {
    initial: S3ManifestManagerFactory,
    after_conflict: Option<S3ManifestManagerFactory>,
}

#[async_trait::async_trait]
impl ManifestManagerFactory for Manifests {
    type FragmentPointer = (FragmentSeqNo, LogPosition);
    type Publisher = s3wal::ManifestManager;
    type Consumer = s3wal::ManifestReader;

    async fn init_manifest(&self, manifest: &Manifest) -> Result<(), Error> {
        self.initial.init_manifest(manifest).await
    }

    async fn open_publisher(&self) -> Result<Self::Publisher, Error> {
        let factory = self
            .after_conflict
            .as_ref()
            .filter(|_| profile::manifest_conflict())
            .unwrap_or(&self.initial);
        factory.open_publisher().await
    }

    async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
        self.initial.make_consumer().await
    }
}

struct Sample {
    recovery: profile::Recovery,
    elapsed: Duration,
    retries: usize,
    outcome: Result<LogPosition, Error>,
}

// Full jitter, capped at 16 times the first window. Zero keeps the
// yield-only baseline. Start over for each logical record.
async fn wait_to_retry(retry_us: u64, retries: usize) {
    let window = retry_us.saturating_mul(1 << retries.min(4));
    let delay = if window == 0 {
        0
    } else {
        rand::thread_rng().gen_range(0..=window)
    };
    if delay == 0 {
        tokio::task::yield_now().await;
    } else {
        tokio::time::sleep(Duration::from_micros(delay)).await;
    }
}

async fn append(
    writer: &Writer,
    record: &[u8],
    shared: bool,
    retry_us: u64,
) -> Result<Sample, Error> {
    let start = Instant::now();
    for retries in 0..256 {
        if retries > 0 {
            wait_to_retry(retry_us, retries - 1).await;
        }
        // A pin disables transparent append retries. Count conflicts here,
        // including contention while reopening a failed writer epoch.
        let outcome = async {
            let pin = if shared {
                // Let the shared writer batch queued records normally.
                None
            } else {
                Some(writer.acquire_fragment_pin(record.len()).await?)
            };
            writer
                .append_many_with_options(vec![record.to_vec()], None, pin)
                .await
        }
        .await;
        match outcome {
            Err(Error::LogContentionRetry) => continue,
            // Never resubmit a potentially durable write. Verify every ID
            // after reopening before reporting any throughput.
            Ok(_) | Err(Error::LogContentionDurable | Error::LogContentionFailure) => {
                return Ok(Sample {
                    recovery: profile::Recovery::default(),
                    elapsed: start.elapsed(),
                    retries,
                    outcome,
                });
            }
            Err(error) => return Err(error),
        }
    }
    panic!("a writer exhausted 256 attempts for one record");
}

async fn run(
    writers: &[Writer],
    producers: usize,
    records: &[Vec<u8>],
    retry_us: u64,
    track_recovery: bool,
) -> Result<Vec<Sample>, Error> {
    assert_eq!(records.len() % producers, 0);
    let per_producer = records.len() / producers;
    let shared = producers > writers.len();
    // try_join_all returns samples in input order, so the record ID indexes
    // the corresponding append result even when completion order differs.
    let streams = writers
        .iter()
        .cycle()
        .zip(records.chunks_exact(per_producer))
        .map(|(writer, inputs)| async move {
            let mut results = Vec::with_capacity(inputs.len());
            for record in inputs {
                let next = append(writer, record, shared, retry_us);
                results.push(if track_recovery {
                    profile::measure(next).await?
                } else {
                    next.await?
                });
            }
            Ok::<_, Error>(results)
        });
    let groups = tokio::time::timeout(Duration::from_secs(120), try_join_all(streams))
        .await
        .expect("contention benchmark stalled")?;
    Ok(groups.into_iter().flatten().collect())
}

impl Suite {
    fn rtt_ms(&self) -> Result<u16, Box<dyn std::error::Error>> {
        let rtt_ms: u16 = std::env::var("S3WAL_BENCH_RTT_MS")
            .unwrap_or_else(|_| "0".into())
            .parse()?;
        if rtt_ms != 0 && self.requests.is_none() {
            return Err("S3WAL_BENCH_RTT_MS requires an S3 endpoint".into());
        }
        Ok(rtt_ms)
    }

    pub(super) async fn contention(
        &self,
        backend: &str,
        warmup: usize,
        retry_us: u64,
        profile: bool,
        adaptive: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let rtt_ms = self.rtt_ms()?;
        let workloads: &[(usize, usize)] = match std::env::var("S3WAL_BENCH_WRITERS").as_deref() {
            Err(std::env::VarError::NotPresent) => &[(1, 1), (2, 2), (4, 4), (8, 8), (8, 1)],
            Ok("1") => &[(1, 1)],
            Ok("2") => &[(2, 2)],
            Ok("4") => &[(4, 4)],
            Ok("8") => &[(8, 8)],
            Ok("shared") => &[(8, 1)],
            _ => return Err("S3WAL_BENCH_WRITERS must be 1, 2, 4, 8 or shared".into()),
        };
        let _guard = profile.then(profile::install);
        if profile {
            println!(
                "recovery profile no_pool={}",
                self.requests.as_ref().is_some_and(|r| r.no_pool)
            );
        }
        println!("backend={backend} records={} warmup={warmup} bytes={KIB} retry_us={retry_us} adaptive_refresh={adaptive} rtt_ms={rtt_ms} unit=record", self.samples);
        print!(
            "{:>9} {:>7} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>9} {:>13} {:>8}",
            "producers",
            "writers",
            "records/s",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "max ms",
            "retry/rec",
            "durable",
            "indeterminate",
            "max gap"
        );
        if self.requests.is_some() {
            print!(" {:>10} {:>10}", "HTTP/rec", "added ms");
        }
        println!();

        let mut records = payload(warmup + self.samples, KIB);
        for (id, record) in records.iter_mut().enumerate() {
            record[..8].copy_from_slice(&(id as u64).to_le_bytes());
        }

        for &(producers, count) in workloads {
            let storage = self.storage();
            let mut writers = vec![];
            for id in 0..count {
                let name = format!("writer-{id}");
                let (fragments, initial) = self.factories(storage.clone(), &name);
                let after_conflict = adaptive.then(|| {
                    let mut factory = initial.clone();
                    factory.write.test_refresh(true);
                    factory
                });
                let manifests = Manifests {
                    initial,
                    after_conflict,
                };
                writers.push(
                    Writer::open_or_initialize(
                        self.options.clone(),
                        &name,
                        fragments,
                        manifests,
                        None,
                    )
                    .await?,
                );
            }
            // Delay the workload and its warm-up. Keep setup and the
            // subsequent audit outside both the simulation and its counters.
            if let Some(counter) = &self.requests {
                counter.rtt_ms.store(rtt_ms.into(), Ordering::Relaxed);
            }
            // Adaptive mode needs per-append state even during warm-up and
            // when the user has not requested timing spans.
            let mut results = run(
                &writers,
                producers,
                &records[..warmup],
                retry_us,
                profile || adaptive,
            )
            .await?;
            if let Some(counter) = &self.requests {
                counter.take();
                counter.delay_ns.store(0, Ordering::Relaxed);
            }
            let start = Instant::now();
            let measured = run(
                &writers,
                producers,
                &records[warmup..],
                retry_us,
                profile || adaptive,
            )
            .await?;
            let elapsed = start.elapsed();
            let requests = self.requests.as_ref().map(|counter| {
                counter.rtt_ms.store(0, Ordering::Relaxed);
                let count = counter.take().iter().sum::<u64>();
                let delay_ns = counter.delay_ns.load(Ordering::Relaxed);
                (count, delay_ns)
            });
            results.extend(measured);
            for writer in writers {
                writer.close().await?;
            }
            let audit = self.open_writer(storage, "audit").await?;
            let (positions, _) = verify(&audit, &records, &results, warmup).await?;
            audit.close().await?;

            let gap = max_gap(&positions, warmup, producers);
            self.report(producers, count, &results[warmup..], elapsed, requests, gap);
            if profile {
                profile::report(&results[warmup..]);
            }
        }
        Ok(())
    }

    fn report(
        &self,
        producers: usize,
        count: usize,
        samples: &[Sample],
        elapsed: Duration,
        requests: Option<(u64, u64)>,
        gap: u64,
    ) {
        assert_eq!(samples.len(), self.samples);
        let mut times = samples
            .iter()
            .map(|sample| sample.elapsed)
            .collect::<Vec<_>>();
        times.sort_unstable();
        let ms = |p: usize| times[(self.samples * p).div_ceil(100) - 1].as_secs_f64() * 1e3;
        let rate = self.samples as f64 / elapsed.as_secs_f64();
        let retries = samples.iter().map(|s| s.retries).sum::<usize>() as f64 / self.samples as f64;
        let durable = samples
            .iter()
            .filter(|s| matches!(s.outcome, Err(Error::LogContentionDurable)))
            .count();
        let unknown = samples
            .iter()
            .filter(|s| matches!(s.outcome, Err(Error::LogContentionFailure)))
            .count();
        print!("{producers:>9} {count:>7} {rate:>10.1} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {retries:>10.2} {durable:>9} {unknown:>13} {gap:>8}", ms(50), ms(95), ms(99), ms(100));
        if let Some((requests, delay_ns)) = requests {
            let added_ms = delay_ns as f64 / 1e6 / requests as f64;
            print!(
                " {:>10.2} {added_ms:>10.2}",
                requests as f64 / self.samples as f64
            );
        }
        println!();
    }
}

// IDs are contiguous per producer within the measured phase. Include
// the wait for each producer's first slot, but no gap after it finishes.
fn max_gap(positions: &[u64], warmup: usize, producers: usize) -> u64 {
    let measured = &positions[warmup..];
    let mut longest = 0;
    for stream in measured.chunks_exact(measured.len() / producers) {
        let mut previous = warmup as u64;
        for &position in stream {
            assert!(position > previous, "producer records out of order");
            longest = longest.max(position - previous - 1);
            previous = position;
        }
    }
    longest
}

async fn verify(
    writer: &S3LogWriter,
    records: &[Vec<u8>],
    results: &[Sample],
    warmup: usize,
) -> Result<(Vec<u64>, usize), Error> {
    let reader = writer
        .reader(Default::default())
        .await
        .expect("open audit reader");
    assert_eq!(results.len(), records.len());
    let mut positions = vec![0; records.len()];
    let mut next = LogPosition::from_offset(1);
    let mut measured_fragments = 0;
    for fragment in reader.scan(next, Limits::UNLIMITED).await? {
        // Warm-up appends finish before the measured producers start.
        if fragment.start.offset() > warmup as u64 {
            measured_fragments += 1;
        }
        for (pos, bytes) in reader.read_records(&fragment).await?.1 {
            assert_eq!(pos, next);
            let id = u64::from_le_bytes(bytes[..8].try_into().unwrap()) as usize;
            assert_eq!(positions[id], 0, "duplicate record {id}");
            positions[id] = pos.offset();
            assert_eq!(bytes, records[id]);
            if let Ok(ack) = results[id].outcome {
                assert_eq!(ack, pos);
            }
            next += 1;
        }
    }
    let missing: Vec<_> = positions
        .iter()
        .enumerate()
        .filter(|(_, position)| **position == 0)
        .map(|(id, _)| {
            let sample = &results[id];
            let stage = if sample.recovery.unresolved {
                "upload"
            } else if sample.recovery.reconciled {
                "publication"
            } else {
                "unknown"
            };
            (id, &sample.outcome, stage)
        })
        .collect();
    assert!(
        missing.is_empty(),
        "missing records after recovery (id, append outcome, stage): {missing:?}"
    );
    assert_eq!(reader.next_write_timestamp().await?, next);
    Ok((positions, measured_fragments))
}
