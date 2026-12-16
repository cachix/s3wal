//! Independently scheduled producers sharing one writer on a multithreaded runtime.
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Barrier;

use super::{max_gap, payload, verify, S3LogWriter, Sample, Suite, KIB};
use crate::PRODUCER_WORKERS;

type BenchError = Box<dyn std::error::Error>;

pub(super) async fn append(writer: &S3LogWriter, record: Vec<u8>) -> Result<Sample, s3wal::Error> {
    let start = Instant::now();
    let position = writer.append(record).await?;
    Ok(Sample {
        elapsed: start.elapsed(),
        outcome: Ok(position),
        retries: 0,
        recovery: Default::default(),
    })
}

// Each producer owns a contiguous range of IDs. Start them together once,
// then let each one issue its next append as soon as the previous one returns.
pub(super) async fn phase(
    writer: &Arc<S3LogWriter>,
    records: &[Vec<u8>],
    producers: usize,
) -> Result<(Vec<Sample>, Duration), BenchError> {
    let per_producer = records.len() / producers;
    assert_eq!(per_producer * producers, records.len());
    let gate = Arc::new(Barrier::new(producers + 1));
    let mut tasks = Vec::with_capacity(producers);
    for chunk in records.chunks_exact(per_producer) {
        let writer = Arc::clone(writer);
        let gate = Arc::clone(&gate);
        let inputs = chunk.to_vec();
        tasks.push(tokio::spawn(async move {
            let mut samples = Vec::with_capacity(per_producer);
            gate.wait().await;
            gate.wait().await;
            for record in inputs {
                samples.push(append(&writer, record).await?);
            }
            Ok::<_, s3wal::Error>((samples, Instant::now()))
        }));
    }

    // Wait for allocation and task startup, then release the producers.
    gate.wait().await;
    let start = Instant::now();
    gate.wait().await;
    let mut end = start;
    let mut results = Vec::with_capacity(records.len());
    // Joining in producer order restores ID order for the replay check.
    for task in tasks {
        let (samples, finished) = task.await??;
        end = end.max(finished);
        results.extend(samples);
    }
    Ok((results, end - start))
}

impl Suite {
    pub(crate) async fn sustained(&self, backend: &str, warmup: usize) -> Result<(), BenchError> {
        println!("backend={backend} workers={PRODUCER_WORKERS} writers=1 records={} warmup={warmup} bytes={KIB} unit=record", self.samples);
        print!(
            "{:>9} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>8}",
            "producers",
            "records/s",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "fragments",
            "rec/frag",
            "max gap"
        );
        if self.requests.is_some() {
            print!(" {:>10}", "HTTP/rec");
        }
        println!();

        let mut records = payload(warmup + self.samples, KIB);
        for (id, record) in records.iter_mut().enumerate() {
            record[..8].copy_from_slice(&(id as u64).to_le_bytes());
        }
        for producers in [4, 16, 64] {
            let storage = self.storage();
            let writer = Arc::new(self.open_writer(storage.clone(), "writer").await?);
            let run = |inputs| {
                tokio::time::timeout(Duration::from_secs(120), phase(&writer, inputs, producers))
            };
            let (mut results, _) = run(&records[..warmup]).await??;
            if let Some(counter) = &self.requests {
                counter.take();
            }
            let (measured, elapsed) = run(&records[warmup..]).await??;
            let requests = self
                .requests
                .as_ref()
                .map(|counter| counter.take().iter().sum::<u64>());
            results.extend(measured);
            Arc::into_inner(writer)
                .expect("all producers joined")
                .close()
                .await?;
            let audit = self.open_writer(storage, "audit").await?;
            let (positions, fragments) = verify(&audit, &records, &results, warmup).await?;
            audit.close().await?;
            let gap = max_gap(&positions, warmup, producers);
            let mut times: Vec<_> = results[warmup..].iter().map(|s| s.elapsed).collect();
            times.sort_unstable();
            let ms = |p: usize| times[(self.samples * p).div_ceil(100) - 1].as_secs_f64() * 1e3;
            let rate = self.samples as f64 / elapsed.as_secs_f64();
            let batch = self.samples as f64 / fragments as f64;
            print!("{producers:>9} {rate:>10.1} {:>10.2} {:>10.2} {:>10.2} {fragments:>10} {batch:>10.2} {gap:>8}", ms(50), ms(95), ms(99));
            if let Some(requests) = requests {
                print!(" {:>10.4}", requests as f64 / self.samples as f64);
            }
            println!();
        }
        Ok(())
    }
}
