//! Independent keyed batches on one log. Hold total work fixed when
//! changing the writer count, and retain every call latency through drain.
use super::{check_replay, clients, entry, PREFIX};
use crate::requests::{Requests, WriterRequests};
use s3wal::low_level::Storage;
use s3wal::{Error, LogPosition, Profile};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{atomic::Ordering::Relaxed, Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::{sync::Barrier, task::JoinSet};

fn batches(widths: &[usize]) -> Vec<Range<usize>> {
    let mut end = 0usize;
    widths
        .iter()
        .map(|&width| {
            assert!(width > 0, "batch widths must be positive");
            let start = end;
            end = end.checked_add(width).expect("too many records");
            start..end
        })
        .collect()
}

struct Sample {
    batch: usize,
    begin: Duration,
    end: Duration,
    retries: usize,
    positions: Vec<LogPosition>,
}

async fn run(writers: usize, widths: &[usize]) {
    let ranges = Arc::new(batches(widths));
    let batches = ranges.len();
    let records = ranges.last().unwrap().end;
    let profile = std::env::var("S3WAL_WIDE_PROFILE").as_deref() == Ok("1");
    let single = std::env::var("S3WAL_WIDE_SINGLE_DELETE").as_deref() == Ok("1");
    if profile || single {
        assert!(
            std::env::var_os("S3WAL_TEST_ENDPOINT").is_some(),
            "HTTP profiling and delete controls require an S3 endpoint"
        );
    }
    let counts = Arc::new(WriterRequests {
        timings: profile.then(Default::default),
        ..Default::default()
    });
    let requests = Requests {
        writers: Some(counts.clone()),
        ..Default::default()
    };
    let (rtt, disk) = clients(requests.clone(), single);
    let ready = Arc::new(Barrier::new(writers + 1));
    let clock = Arc::new(OnceLock::new());
    let mut tasks = JoinSet::new();
    for writer in 0..writers {
        let log = crate::handles::open_with_profile(
            disk(),
            PREFIX,
            &format!("writer-{writer}"),
            Profile::MultiWriter,
        )
        .await
        .unwrap();
        let ready = ready.clone();
        let clock = clock.clone();
        let ranges = ranges.clone();
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(batches / writers);
            ready.wait().await;
            let start = *clock.get_or_init(Instant::now);
            for batch in (writer..batches).step_by(writers) {
                let begin = start.elapsed();
                let mut retries = 0;
                let positions = loop {
                    let entries = ranges[batch].clone().map(entry).collect();
                    match log.append_keyed(entries).await {
                        Ok(at) => break at,
                        Err(
                            Error::LogContentionRetry
                            | Error::LogContentionDurable
                            | Error::LogContentionFailure,
                        ) if retries < 16 => {
                            retries += 1;
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!("writer {writer}, batch {batch}: {e:?}"),
                    }
                };
                samples.push(Sample {
                    batch,
                    begin,
                    end: start.elapsed(),
                    retries,
                    positions,
                });
            }
            (log, samples)
        });
    }
    requests.take();
    counts.manifest_gets.store(0, Relaxed);
    counts.page_gets.store(0, Relaxed);
    if let Some(times) = &counts.timings {
        times.lock().unwrap().clear();
    }
    requests.rtt_ms.store(rtt.into(), Relaxed);
    ready.wait().await;
    let results = tasks.join_all().await;
    requests.rtt_ms.store(0, Relaxed);
    let attempts = requests.take();
    let http = attempts.iter().sum::<u64>();
    let lists = attempts[1];
    let manifest_gets = counts.manifest_gets.load(Relaxed);
    let ticket_puts = counts.ticket_puts.load(Relaxed);
    let ticket_heads = counts.ticket_heads.load(Relaxed);
    let page_gets = counts.page_gets.load(Relaxed);
    let page_puts = counts.page_puts.load(Relaxed);
    let conflicts = counts.page_conflicts.load(Relaxed);
    // Snapshot before close, replay and compaction add their own requests.
    let trace = counts
        .timings
        .as_ref()
        .map(|times| std::mem::take(&mut *times.lock().unwrap()));
    let mut samples = Vec::with_capacity(batches);
    for (log, calls) in results {
        samples.extend(calls);
        log.close().await.unwrap();
    }
    samples.sort_by_key(|s| s.end);
    assert_eq!(samples.len(), batches);
    let elapsed = samples.last().unwrap().end;
    let mut history = BTreeMap::new();
    for s in &samples {
        let range = ranges[s.batch].clone();
        assert_eq!(s.positions.len(), range.len());
        for (id, p) in range.zip(&s.positions) {
            assert!(history.insert(p.offset(), id).is_none());
        }
    }

    // Only successful batch completions create group objects. Count them
    // before compaction and verify the answers without a warm writer cache.
    let store = Storage::new(disk());
    let groups = store
        .list_prefix(&format!("{PREFIX}/idempotency/groups"))
        .await
        .unwrap()
        .len();
    assert!(groups <= batches);
    let reader = crate::handles::open_reader(disk(), PREFIX).await.unwrap();
    let next = history.len() as u64 + 1;
    assert_eq!(reader.next_position().await.unwrap().offset(), next);
    check_replay(&reader, &history, 1, next).await;
    assert_eq!(
        s3wal::low_level::compact_receipts(&store, PREFIX)
            .await
            .unwrap(),
        history.len()
    );
    let audit = crate::handles::open(disk(), PREFIX).await.unwrap();
    let positions = audit
        .append_keyed(history.into_values().map(entry).collect())
        .await
        .unwrap();
    assert_eq!(positions.len(), records);
    assert!(positions
        .iter()
        .enumerate()
        .all(|(i, p)| p.offset() == i as u64 + 1));
    assert_eq!(reader.next_position().await.unwrap().offset(), next);
    audit.close().await.unwrap();

    let mut latencies: Vec<_> = samples.iter().map(|s| s.end - s.begin).collect();
    latencies.sort_unstable();
    let percentile = |p: usize| latencies[(batches * p).div_ceil(100) - 1].as_micros();
    let width = if widths.iter().all(|w| *w == widths[0]) {
        widths[0].to_string()
    } else {
        "mixed".into()
    };
    eprintln!(
        "wide writers={writers} batches={batches} width={width} rtt_ms={rtt} elapsed_us={} \
         records_s={:.1} p50_us={} p95_us={} http={http} page_puts={page_puts} \
         conflicts={conflicts} groups={groups} manifest_gets={manifest_gets} lists={lists} \
         ticket_puts={ticket_puts} ticket_heads={ticket_heads} page_gets={page_gets} records={records}",
        elapsed.as_micros(),
        records as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(95)
    );
    for s in samples {
        eprintln!(
            "wide_call writer={} batch={} begin_us={} end_us={} latency_us={} retries={} width={} first={}",
            s.batch % writers,
            s.batch,
            s.begin.as_micros(),
            s.end.as_micros(),
            (s.end - s.begin).as_micros(),
            s.retries,
            widths[s.batch],
            s.positions[0].offset()
        );
    }
    if let Some(trace) = trace {
        let start = *clock.get().unwrap();
        assert_eq!(trace.values().map(|row| row.attempts).sum::<u64>(), http);
        for (op, row) in trace {
            for (at, duration, task) in row.samples {
                eprintln!(
                    "wide_http op={op} task={} begin_us={} end_us={}",
                    task.expect("writer request outside Tokio task"),
                    (at - start).as_micros(),
                    (at + duration - start).as_micros()
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "fixed-work comparison of keyed batches on one log"]
async fn keyed_batch_writers() {
    let setting =
        |name, default| std::env::var(name).map_or(default, |v| v.parse::<usize>().unwrap());
    let writers = setting("S3WAL_WIDE_WRITERS", 2);
    let widths = match std::env::var("S3WAL_WIDE_WIDTHS") {
        Ok(list) => {
            assert!(
                std::env::var_os("S3WAL_WIDE_BATCHES").is_none(),
                "set either widths or batch count"
            );
            list.split(',')
                .map(|s| s.trim().parse().expect("invalid width"))
                .collect()
        }
        Err(_) => vec![128; setting("S3WAL_WIDE_BATCHES", 4)],
    };
    assert!(writers > 0 && !widths.is_empty() && widths.len().is_multiple_of(writers));
    tokio::time::timeout(Duration::from_secs(180), run(writers, &widths))
        .await
        .expect("wide keyed workload stalled");
}

#[test]
fn mixed_batches_use_adjacent_key_ranges() {
    assert_eq!(batches(&[3, 64, 1, 32]), [0..3, 3..67, 67..68, 68..100]);
}
