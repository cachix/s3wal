//! Bursts, the first append after each burst, and isolated appends on one writer.
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::{rngs::StdRng, seq::SliceRandom, RngCore, SeedableRng};

use super::{sustained, verify, Sample, Suite, KIB};
use crate::{Requests, PRODUCER_WORKERS};

const PRODUCERS: usize = 16;
const PER_PRODUCER: usize = 4;
const BURST: usize = PRODUCERS * PER_PRODUCER;
const CYCLE: usize = BURST + 2;
const IDLE: Duration = Duration::from_millis(10);

fn inputs(cycles: usize) -> Vec<Vec<u8>> {
    let mut rng = StdRng::seed_from_u64(42);
    let mut records = Vec::with_capacity(cycles * CYCLE);
    for _ in 0..cycles {
        // Keep the byte count fixed while varying which producer gets large records.
        let mut sizes = Vec::with_capacity(CYCLE);
        for (count, bytes) in [(32, 256), (20, KIB), (8, 8 * KIB), (4, 64 * KIB)] {
            sizes.extend(std::iter::repeat_n(bytes, count));
        }
        assert_eq!(sizes.len(), BURST);
        sizes.shuffle(&mut rng);
        sizes.extend([KIB, KIB]);
        for size in sizes {
            let mut record = vec![0; size];
            record[..8].copy_from_slice(&(records.len() as u64).to_le_bytes());
            rng.fill_bytes(&mut record[8..]);
            records.push(record);
        }
    }
    records
}

#[derive(Default)]
struct Stats {
    times: Vec<Duration>,
    requests: u64,
    elapsed: Duration,
}

impl Stats {
    fn record(&mut self, samples: &[Sample], elapsed: Duration, counter: Option<&Requests>) {
        self.times.extend(samples.iter().map(|s| s.elapsed));
        self.elapsed += elapsed;
        if let Some(counter) = counter {
            self.requests += counter.take().iter().sum::<u64>();
        }
    }

    fn report(&mut self, name: &str, http: bool) {
        self.times.sort_unstable();
        let n = self.times.len();
        let ms = |p: usize| self.times[(n * p).div_ceil(100) - 1].as_secs_f64() * 1e3;
        let rate = n as f64 / self.elapsed.as_secs_f64();
        print!(
            "{name:<12} {n:>8} {rate:>10.1} {:>10.2} {:>10.2}",
            ms(50),
            ms(95)
        );
        if http {
            print!(" {:>10.4}", self.requests as f64 / n as f64);
        }
        println!();
    }
}

impl Suite {
    pub(crate) async fn mixed(
        &self,
        backend: &str,
        warmup: usize,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let rtt_ms = self.rtt_ms()?;
        let records = inputs(warmup + self.samples);
        let mut results = Vec::with_capacity(records.len());
        let storage = self.storage();
        let writer = Arc::new(self.open_writer(storage.clone(), "writer").await?);
        let counter = self.requests.as_ref();
        if let Some(counter) = counter {
            counter.rtt_ms.store(rtt_ms.into(), Ordering::Relaxed);
        }
        let mut burst = Stats::default();
        let mut tail = Stats::default();
        let mut solo = Stats::default();
        // The wall clock includes gaps and task setup. Phase timers measure
        // only the time spent submitting and awaiting the appends.
        let mut start = Instant::now();
        for (i, cycle) in records.as_chunks::<CYCLE>().0.iter().enumerate() {
            if i == warmup {
                if let Some(counter) = counter {
                    counter.take();
                    counter.delay_ns.store(0, Ordering::Relaxed);
                }
                start = Instant::now();
            }
            // Prepare both probes before the burst to avoid an extra pause
            // while the writer is waiting for returning producers.
            let after = cycle[BURST].clone();
            let isolated = cycle[BURST + 1].clone();
            let (group, elapsed) = tokio::time::timeout(
                Duration::from_secs(120),
                sustained::phase(&writer, &cycle[..BURST], PRODUCERS),
            )
            .await??;
            if i >= warmup {
                burst.record(&group, elapsed, counter);
            }
            let next = sustained::append(&writer, after).await?;
            if i >= warmup {
                tail.record(std::slice::from_ref(&next), next.elapsed, counter);
            }
            tokio::time::sleep(IDLE).await;
            let single = sustained::append(&writer, isolated).await?;
            if i >= warmup {
                solo.record(std::slice::from_ref(&single), single.elapsed, counter);
            }
            results.extend(group);
            results.extend([next, single]);
            tokio::time::sleep(IDLE).await;
        }
        let wall = start.elapsed();
        if let Some(counter) = counter {
            counter.rtt_ms.store(0, Ordering::Relaxed);
        }
        Arc::into_inner(writer)
            .expect("all producers joined")
            .close()
            .await?;
        let audit = self.open_writer(storage, "audit").await?;
        let (positions, fragments) = verify(&audit, &records, &results, warmup * CYCLE).await?;
        audit.close().await?;
        // The burst can interleave streams. Both probes must follow it in order.
        for (i, cycle) in positions.as_chunks::<CYCLE>().0.iter().enumerate() {
            let end = ((i + 1) * CYCLE) as u64;
            assert_eq!(cycle[BURST..], [end - 1, end]);
            for stream in cycle[..BURST].as_chunks::<PER_PRODUCER>().0 {
                assert!(stream.windows(2).all(|pair| pair[0] < pair[1]));
            }
        }

        println!("backend={backend} workers={PRODUCER_WORKERS} producers={PRODUCERS} cycles={} warmup={warmup} burst={BURST} idle_ms={} rtt_ms={rtt_ms}", self.samples, IDLE.as_millis());
        print!(
            "{:<12} {:>8} {:>10} {:>10} {:>10}",
            "phase", "records", "records/s", "p50 ms", "p95 ms"
        );
        if counter.is_some() {
            print!(" {:>10}", "HTTP/rec");
        }
        println!();
        burst.report("burst", counter.is_some());
        tail.report("post-burst", counter.is_some());
        solo.report("isolated", counter.is_some());
        let n = self.samples * CYCLE;
        print!(
            "total records={n} fragments={fragments} records/s={:.1}",
            n as f64 / wall.as_secs_f64()
        );
        if let Some(counter) = counter {
            let requests = burst.requests + tail.requests + solo.requests;
            let added = counter.delay_ns.load(Ordering::Relaxed) as f64 / 1e6 / requests as f64;
            print!(
                " HTTP/rec={:.4} added_ms={added:.2}",
                requests as f64 / n as f64
            );
        }
        println!();
        Ok(())
    }
}
