# s3wal

A Rust write-ahead log for S3 and compatible object stores. Writers create
immutable binary fragments and publish them by conditionally updating a JSON
manifest. Readers use the manifest to find records by log position.

## Quick start

Add the crate and Tokio to your application's `Cargo.toml`.

```toml
[dependencies]
s3wal = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

This example uses an in-memory store. For persistence, use the S3
configuration below with a fresh log prefix.

```rust
use std::sync::Arc;
use s3wal::{object_store::memory::InMemory, Limits, LogReaderOptions};

#[tokio::main]
async fn main() -> Result<(), s3wal::Error> {
    let store = Arc::new(InMemory::new());
    let log = s3wal::open_or_initialize(store, "orders", "writer-1").await?;
    let pos = log.append(b"order received".to_vec()).await?;

    let reader = log.reader(LogReaderOptions::default()).await.unwrap();
    let fragments = reader.scan(pos, Limits::UNLIMITED).await?;
    let (_, records, _, _) = reader.read_records(&fragments[0]).await?;
    assert_eq!(records[0], (pos, b"order received".to_vec()));
    log.close().await
}
```

With an existing S3 bucket, construct the store using the AWS configuration
in your environment. Choose a separate prefix for each log. Use a nonempty
relative path like `tenant/orders`. Leading, trailing or repeated slashes,
control characters, and `.` or `..` path segments are invalid.

```no_run
use std::sync::Arc;
use s3wal::object_store::aws::AmazonS3Builder;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let store = AmazonS3Builder::from_env().with_bucket_name("my-bucket").build()?;
let log = s3wal::open_or_initialize(Arc::new(store), "orders", "writer-1").await?;
log.append(b"order received".to_vec()).await?;
log.close().await?;
# Ok(())
# }
```

The backend must support atomic create, conditional updates using ETags, and
read-after-write consistency. Configure encryption on the bucket or client.
The optional attributes in the low-level writer API apply to fragment uploads.

## Storage format

**Use a fresh prefix for s3wal.** The current format rejects wal3 logs and
the earlier experimental `s3wal-v1` manifests. The format version is
independent of the crate version.

A log uses one bucket. The JSON root at `manifest/MANIFEST` wraps its fields
under `s3wal-v2`. Each immutable `.s3wal` fragment contains a version header,
an upload ID, a starting offset, a timestamp, a record count, length-prefixed
records and a CRC32 trailer. The overhead is 48 bytes per fragment plus four
bytes per record. Data is uncompressed, so large repetitive batches can use
more storage than the previous Snappy-compressed format.

The logical checksum combines one SHA-256 digest per record using Setsum
addition. Each digest covers the big-endian 64-bit offset and timestamp
followed by the payload. This lets garbage collection subtract discarded
records and keeps the checksum independent of upload IDs and batch boundaries.
`read_records` computes this checksum. `parse_records_fast` skips it. Both
paths verify the CRC32 over the entire fragment before the trailer.

## Writer profiles

Choose a profile when opening the writer. Existing calls to
`open_or_initialize` use `Profile::Latency`.

| Profile | Use it for | Scheduling |
| --- | --- | --- |
| `Latency` | Sequential appends and interactive requests | Starts the first eligible fragment immediately. |
| `Throughput` | Concurrent producers sharing one writer | Briefly holds the next fragment open for returning producers. |
| `MultiWriter` | Independent writers competing for one log | Gives other writers time to catch up after four published fragments. |

```rust
use s3wal::{open_with_profile, Profile};
# use std::sync::Arc;
# use s3wal::object_store::memory::InMemory;
# #[tokio::main]
# async fn main() -> Result<(), s3wal::Error> {
# let store = Arc::new(InMemory::new());
let log = open_with_profile(store, "orders", "writer-1", Profile::Throughput).await?;
let (a, b) = tokio::try_join!(log.append(vec![1]), log.append(vec![2]))?;
assert_ne!(a, b);
log.close().await?;
# Ok(())
# }
```

All three profiles use the same conditional writes, durability checks,
and storage format. You can reopen a log with another profile. The choice
belongs to the writer and is never persisted in the log.

All profiles batch compatible queued appends and start one fragment at
a time, at least 500 µs apart. If you already have all the records for
a batch, use `append_many`.

`Throughput` yields once after enqueueing so other ready tasks can join.
After a successful write, it counts the append calls just completed and
those already queued. When that count exceeds one, the next batch can
wait for the same number of calls. An `append_many` counts as one call.
The window starts at publication and lasts one sixteenth of the previous
write time, capped at 1 ms. New arrivals never extend it. Reaching the
target releases the batch early, subject to normal pacing and pins.

A single sequential producer gets no extra window. If a burst ends and
only one producer returns immediately, its next append may wait out the
window. Timer resolution and scheduling can make that wait longer than
1 ms. Idle time counts toward the deadline. See the [sustained producer
results](#sustained-producers) and [mixed traffic](#mixed-traffic)
for the trade-off.

Prefer sharing one writer when possible. If each process needs its own
writer for the same log, try `MultiWriter` on each. The pause before the next
fragment lasts as long as the previous upload and publication, capped at
250 ms. It overlaps idle time and does not delay the completed append's
acknowledgment. A batch counts as one fragment. Reopening resets the count.
It can reduce long waits, but it does not guarantee fairness. It can cost
more requests and reduce throughput for a lone writer.

For low-level factories, construct `LogWriterOptions::from(profile)` and
pass the same options to the factories and writer. The serialized options
are `{"profile":"latency"}`, `{"profile":"throughput"}` or
`{"profile":"multi_writer"}`. An empty object selects latency. This replaces
the previous public writer tuning fields. Old field names are rejected
during deserialization. Migrate custom configurations by selecting a
profile. See [profile benchmarks](#profile-benchmarks) for trade-offs.

## Concurrent writers

Use `append_with_options_outcome` to distinguish a committed position from
contention. A retryable append can be retried. A durable outcome means the
fragment reached storage and its publication was confirmed directly or
through recovery. Do not resubmit it. When confirmation fails, the result
can be indeterminate even if the fragment reached storage. Reopen the log
to recover unpublished fragments and check for the operation before
deciding whether to retry.
Blind retries can duplicate records.

After a publication error, the writer checks the manifest for the uploaded
fragment. A match requires the same sequence number, path, position range,
byte length and setsum. This lets a writer confirm its append even if a
later fragment is still being published. The next write must still check
the tail for orphans. If the fragment is no longer listed directly, the
writer follows the full recovery and retention checks.

Dropping an append future stops waiting for the result. A queued or
in-flight append can still commit. A rejected fragment-start condition
leaves the next position available for other appends.

If a conditional fragment upload returns an ambiguous error, the writer
reads that key and compares its bytes, including the upload ID. A match lets
publication continue. A different fragment means another writer took the
slot. If the store reports a generic PUT error and the read returns
`NotFound`, the writer repeats the conditional create once at the same
key with identical bytes and upload ID. A late original request competes
for that same slot. If readback still cannot resolve the upload, the
result is `Indeterminate`. A separate append call gets a new ID, so use an
application-level operation ID for retries across process restarts.

Call `log.close().await` to wait for the writer to shut down. This also works
on a single-threaded Tokio runtime.

## Garbage collection and recovery

When reopening a writer, s3wal checks the next fragment slot. If an
unpublished fragment is present, recovery tries to publish it with an
ETag-guarded manifest update. A competing writer can win this race.
The [refresh experiment](#refresh-before-recovery) measures an optional
extra read in the benchmark. All three profiles use the standard recovery
path.

Use `garbage_collect` with a cursor marking the first record a reader still
needs. The collector uses the lowest cursor and the optional `keep_at_least`
bound, and only removes complete fragments. Advance cursors monotonically.
A new cursor cannot restore records already removed from the manifest.

After interruption, run collection again. It can finish an already published
plan or recompute an unpublished one under a stricter retention bound. Before
physical deletion, the collector checks the plan against a fresh manifest.
If a competing collector has staged a newer plan, the old collector can
return `GarbageCollectionPrecondition`. Retry collection from the beginning.

A writer that outlives collection can recreate a retired key. When it detects
this race, it tries to delete that key and returns `Indeterminate` regardless
of the delete result. A reader holding an old reference can encounter a
missing key or different bytes. `read_records` checks the manifest setsum.
Callers using raw bytes or the fast decoder must verify identity themselves.

After a crash or failed delete, call `writer.cleanup_retired_fragments().await?`
or the same method on `GarbageCollector`. This optional sweep deletes only
canonical fragment keys below the persisted first retained sequence number.
It returns the number of keys submitted. Snapshots, live fragments and
uploads still eligible for recovery are left alone.

Both the sweep and regular GC submit up to 1,000 keys per batch. With
bulk deletion enabled, the S3 client can send a full batch in one
`DeleteObjects` request. If a sweep fails partway through, rerunning it
lists the remaining keys again.

Each fragment bucket spans 4,096 sequence numbers. When all retired slots
fall in the first bucket, the sweep lists that bucket directly. Otherwise
it uses a delimiter listing to discover existing bucket prefixes and scans
only buckets that start below the boundary. It checks every candidate key,
including those in the bucket shared with live fragments. Stores that report
delimiter listing as unsupported fall back to listing the fragment prefix.

The sweep can run alongside writes and collection. Repeat it after an error
or if a stale writer recreates a key during the scan. Never destroy or reuse
the log prefix while writers or collectors are running.

## Benchmarks

Use [`benchmarks/rustfs.sh`](benchmarks/rustfs.sh) to benchmark against
a fresh local RustFS server. Put `rustfs` on PATH (tested with 1.0.6).
The runner also uses Bash, Python 3 and curl with `--aws-sigv4` support.

```sh
bash benchmarks/rustfs.sh --quick
S3WAL_BENCH_PROFILE=throughput bash benchmarks/rustfs.sh --sustained
```

The runner binds RustFS to a free loopback port, disables the console,
generates temporary credentials and creates the `s3wal-tests` bucket.
It stops the server and removes its data when the command exits.
The server version goes to stderr. The benchmark reports `backend=S3`
because it uses the standard S3 client.

With no flags the runner executes the full optimized suite. It passes
flags to `cargo bench --locked --bench wal` after `--`. To benchmark in
memory, run Cargo directly with `S3WAL_TEST_ENDPOINT` unset. To use an
existing server, see [Tests](#tests). Historical results labeled MinIO
were measured before the switch to RustFS.

The suite measures single and conditional appends, a 64-record batch, 16
concurrent appends on one writer, changed and unchanged manifest refreshes,
cached fragment decoding with and without setsum, and sequential replay of
1 MiB across 16 fragments. Replay includes the manifest scan and storage reads.
Each workload checks its results and fails on errors.

Each row reports p50 and p95 latency in microseconds, operations per second,
records per second, and payload MiB per second over 100 samples after five
warm-ups. The quick run uses five samples. One operation covers the entire
batch, concurrent group, or replay. Refresh operations carry no record payload.
Input generation, opening and closing the writer are outside the timed region.

Set `S3WAL_BENCH_PROFILE` to `latency` (default), `throughput` or
`multi_writer`. This selects the writer policy. The separate `--profile`
flag measures recovery time in contention runs.

```sh
for profile in latency throughput multi_writer; do
  S3WAL_BENCH_PROFILE=$profile bash benchmarks/rustfs.sh
done
```

The benchmark also supports isolated parameter experiments.
`S3WAL_BENCH_INTERVAL_US` overrides fragment start spacing. An explicit
zero raises the rate limit to 1,000,000 fragments/s to isolate CPU costs.
Leave all overrides unset when comparing profiles.

On S3, `HTTP/op` and `HTTP/rec` show the mean number of HTTP requests per
operation and per record. These include retries by the object store client.
Setup, warm-up, and post-run checks are excluded. Refresh has no record
count, so its per-record value is shown as `-`. For example, a 64-record
batch that writes one fragment and one manifest costs 2 requests per
operation, or 0.03125 per record.

The benchmark writes under unique test prefixes and leaves objects in
any externally managed bucket. A full run writes about 115 MiB of payload
plus metadata.

The optional Casita publication benchmark in the source checkout
(`benchmarks/casita/README.md`) measures requests per committed record and per imported root across four
fragment intervals. It requires a local Casita checkout with the publication
suite and the same RustFS tools.

### Profile benchmarks

These measurements used the original `Throughput` policy, which yielded
once without a batching window. See [sustained producers](#sustained-producers)
for the current policy. We ran each profile three times on loopback MinIO,
rotating the order.
The tables show medians across runs. Host load varied substantially, so
the request counts are more useful than the absolute rates.

The first test measured 100 single appends and 100 groups of 16 simultaneous
appends per run, all with 1 KiB records. Group latency covers all 16 appends.

| Profile | Single p50 ms | Group p50 ms | Grouped records/s | HTTP/group |
| --- | ---: | ---: | ---: | ---: |
| Latency | 18.57 | 45.70 | 300 | 4 |
| Throughput | 19.14 | 20.06 | 728 | 2 |
| MultiWriter | 43.05 | 103.61 | 144 | 4 |

In all three runs, `Throughput` combined the group into one fragment.
This benchmark polls all 16 appends together on a single-threaded Tokio
runtime. Independently scheduled tasks can still produce several fragments.
A single sequential append took two requests with every profile.

The second test used eight producers sharing one writer or opening eight
independent writers on the same log. Each run measured 256 records after
16 warm-ups with 5 ms added per HTTP attempt. To reproduce it, set
`S3WAL_BENCH_PROFILE` and run the [contention benchmark](#writer-contention)
with `S3WAL_BENCH_RTT_MS=5` and `S3WAL_BENCH_WRITERS=shared` or `8`.

| Writers | Profile | Records/s | p99 ms | Max gap | HTTP/record |
| --- | --- | ---: | ---: | ---: | ---: |
| Shared | Latency | 91.1 | 182.46 | 7 | 0.50 |
| Shared | Throughput | 185.5 | 139.86 | 7 | 0.25 |
| Shared | MultiWriter | 86.6 | 169.26 | 8 | 0.49 |
| Eight | Latency | 31.6 | 3251.15 | 119 | 10.61 |
| Eight | Throughput | 23.1 | 4314.53 | 135 | 10.25 |
| Eight | MultiWriter | 27.9 | 2554.35 | 77 | 11.79 |

With independent writers, `MultiWriter` reduced p99 in all three rounds
compared with `Latency`. It also made more HTTP requests per record.
The maximum number of intervening records from other producers fell in
two rounds but rose from 119 to 166 in the other. With a shared writer,
`Throughput` halved requests per record in every round, though one run
had a p99 of 2.91 seconds. Replay verified all 4,896 records including
warm-ups exactly once across the 18 contention runs. No measured append
returned an indeterminate outcome.

### Sustained producers

Use `--sustained` to measure a shared writer with independently scheduled
producers. Run all three profiles against RustFS with the following loop.

```sh
for profile in latency throughput multi_writer; do
  S3WAL_BENCH_PROFILE=$profile bash benchmarks/rustfs.sh --sustained
done
```

The benchmark uses a four-thread Tokio runtime and a fresh log per row. Each producer
runs in its own task and keeps one append in flight. All producers start
together once per phase. After that each producer submits its next 1 KiB
record as soon as the previous append completes. The producers split 128
warm-up and 2,048 measured records evenly. Add `--quick` for 64 warm-ups
and 128 measured records.

Throughput measures wall time from releasing the producers to the final
completion. The percentiles measure individual appends. Input generation,
task setup, warm-up, shutdown and verification are outside the timed region.
Before printing a row the benchmark reopens the log, verifies every ID,
payload, offset and acknowledgement, and checks measured records stayed in
order for each producer. Replay also counts the measured fragments.
`rec/frag` is the mean number of records in a fragment. `max gap` counts
intervening records as in [writer contention](#writer-contention).

#### RustFS measurements

We ran four pairs on loopback RustFS 1.0.6 with `object_store` 0.14.3.
We compared the original yield-only implementation of `Throughput` with
the current adaptive window. Each ran first twice. The table shows medians
across the four runs per configuration. The runner uses a fresh bucket
per invocation. This comparison used one server and a unique prefix per
case.

| Producers | Throughput policy | Records/s | p50 ms | p99 ms | Fragments | HTTP/record |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 4 | Yield only | 46.9 | 82.56 | 181.78 | 1024 | 1.0000 |
| 4 | Adaptive | 220.4 | 16.67 | 31.87 | 513 | 0.5010 |
| 16 | Yield only | 272.3 | 57.27 | 77.49 | 256 | 0.2500 |
| 16 | Adaptive | 1057.5 | 14.98 | 18.74 | 128.5 | 0.1255 |
| 64 | Yield only | 969.4 | 65.62 | 76.91 | 64 | 0.0625 |
| 64 | Adaptive | 3831.2 | 15.70 | 28.27 | 33 | 0.0322 |

The adaptive window reduced HTTP requests per record by 48–50% across
the 12 paired comparisons. Throughput rose and p99 latency fell in every
pair. Host load varied and a background build overlapped some runs, so
the request counts are more useful than the size of the timing gains.
Replay verified all 52,224 records including warm-ups. These numbers
compare scheduling policies on RustFS. The older MinIO measurements
below were collected separately.

#### Previous MinIO measurements

We compared the original yield-only `Throughput` policy with the adaptive
window on loopback MinIO. Each ran first in two of four paired rounds.
The table reports medians across the four runs for each configuration.
The HTTP counts include client retries and exclude verification.

| Producers | Throughput policy | Records/s | p50 ms | p99 ms | Fragments | HTTP/record |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 4 | Yield only | 99.0 | 36.02 | 108.84 | 1016 | 0.9922 |
| 4 | Adaptive | 325.9 | 12.11 | 16.74 | 513 | 0.5010 |
| 16 | Yield only | 534.9 | 30.52 | 59.63 | 255 | 0.2490 |
| 16 | Adaptive | 1407.1 | 11.00 | 16.34 | 129 | 0.1260 |
| 64 | Yield only | 2661.8 | 24.18 | 27.80 | 64 | 0.0625 |
| 64 | Adaptive | 5647.4 | 11.03 | 18.93 | 33 | 0.0322 |

The adaptive window reduced HTTP requests per record by 47–50% in all 12
comparisons. With 16 producers it usually packed the next 16 appends into
one fragment instead of two. Both throughput and p99 improved in every
pair, but host load varied sharply during the third and fourth rounds.
The timing differences include that variation. Replay verified all 52,224
records across the 24 cases including warm-ups.

To check what happens when traffic drops, we ran four more pairs on
single-threaded Tokio. Each iteration submitted eight simultaneous 1 KiB
appends, then two individual 1 KiB appends in sequence without a pause.
After four warm-up iterations we timed 64 iterations per run. We subtracted
the second individual append's p50 from the first one's p50 in each run.
The median difference was 1.31 ms with the adaptive window and 0.11 ms
with the original policy. This is the cost to watch when bursts end abruptly.

#### Earlier profile comparison

The following runs predate the adaptive window. The `Throughput` rows
use the original yield-only policy.

These are medians of three runs per profile on loopback MinIO. Each profile
ran first, second and third once. The range shows the minimum and maximum
throughput observed across those runs.

| Producers | Profile | Records/s | Range | p50 ms | p99 ms | Records/fragment | HTTP/record |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | Latency | 110.6 | 83.1 to 159.6 | 35.06 | 44.41 | 2.02 | 0.9922 |
| 4 | Throughput | 160.9 | 110.7 to 162.3 | 24.04 | 32.36 | 2.00 | 1.0000 |
| 4 | MultiWriter | 71.9 | 70.4 to 128.5 | 40.92 | 83.36 | 2.14 | 0.9355 |
| 16 | Latency | 468.4 | 153.9 to 752.7 | 30.70 | 43.82 | 8.00 | 0.2500 |
| 16 | Throughput | 544.6 | 511.7 to 840.9 | 28.17 | 47.99 | 8.03 | 0.2490 |
| 16 | MultiWriter | 318.1 | 307.5 to 576.4 | 42.19 | 70.19 | 8.00 | 0.2500 |
| 64 | Latency | 1621.4 | 1449.4 to 3141.8 | 39.43 | 43.20 | 32.00 | 0.0625 |
| 64 | Throughput | 3031.8 | 1550.6 to 3548.9 | 20.86 | 29.17 | 32.00 | 0.0625 |
| 64 | MultiWriter | 1314.1 | 1193.3 to 2552.0 | 43.17 | 78.19 | 32.51 | 0.0615 |

Replay verified all 58,752 records across the 27 cases, including warm-ups.
For 16 and 64 producers, `Throughput` and `Latency` had nearly identical
batch sizes and HTTP costs. The twofold reduction in requests seen with
simultaneous groups did not carry over to sustained, independent tasks.
Rates varied substantially between runs even at identical fragment counts.

### Mixed traffic

Use `--mixed` to see how a shared writer handles intermittent bursts and
how long a single append takes when the other producers stop. The example
uses the [RustFS runner](#benchmarks) and adds a fixed delay per HTTP
attempt. Use zero for plain loopback. The delay models round-trip time
only. It does not simulate bandwidth limits or the distribution of S3
response times.

```sh
for delay in 0 5 20; do
  for profile in latency throughput; do
    S3WAL_BENCH_RTT_MS=$delay S3WAL_BENCH_PROFILE=$profile \
      bash benchmarks/rustfs.sh --mixed
  done
done
```

A full run uses 2 warm-up cycles and 24 measured cycles. Add `--quick`
for 1 warm-up and 3 measured cycles. Each cycle writes 66 records on one
writer using four Tokio worker threads.

1. During each **burst**, 16 tasks each append four records in sequence.
   Every burst contains 32 records of 256 bytes, 20 of 1 KiB, eight of
   8 KiB and four of 64 KiB. A seeded shuffle gives each profile the same
   inputs. Task scheduling determines the order in the log.
2. The **post-burst** append writes a single 1 KiB record as soon as all
   tasks finish.
3. The **isolated** append writes another 1 KiB record after 10 ms of
   idle time. A second 10 ms pause ends the cycle.

The phase rows measure individual append latency. The burst rate uses
the elapsed time from releasing the producers to the final completion.
The total rate includes the idle gaps and task setup. HTTP counts include
retries. Opening, warm-up, shutdown and replay are excluded. The runner
checks every payload and acknowledged position after reopening, verifies
producer order within each burst and checks the two trailing offsets.
See [simulated HTTP latency](#simulated-http-latency) for how delay is
applied and measured.

#### RustFS results

We ran four pairs at each added delay with separate log prefixes on one
loopback RustFS 1.0.6 server. Each profile went first twice per delay.
The table shows medians across the four runs for each setting. Rates and
request counts cover the full cycle. The three latency columns are in
milliseconds.

| Added ms | Profile | Records/s | Burst p95 | Post-burst p50 | Isolated p50 | HTTP/record |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Latency | 178.8 | 80.53 | 31.50 | 32.54 | 0.3030 |
| 0 | Throughput | 242.6 | 76.23 | 33.12 | 33.29 | 0.2121 |
| 5 | Latency | 135.4 | 106.41 | 44.08 | 44.66 | 0.3030 |
| 5 | Throughput | 189.8 | 94.22 | 44.47 | 43.05 | 0.2121 |
| 20 | Latency | 88.6 | 155.06 | 69.86 | 69.94 | 0.3030 |
| 20 | Throughput | 119.6 | 149.95 | 71.83 | 70.84 | 0.2121 |

`Throughput` used 30% fewer HTTP requests per record in all 12 pairs.
Each 64-record burst averaged five fragments with `Throughput` and eight
with `Latency`. Both single appends cost two requests each. That brought
the average cost of a cycle from 20 requests down to 14.

The full-cycle rate was higher with `Throughput` in 11 pairs. In the
remaining pair, with no delay added, it ran at 225.5 records/s compared
with 227.1 for `Latency`. Burst p95 fell in every pair. The first single
append after a burst had a slightly higher median with `Throughput` at
each delay. Each run has only 24 samples for that phase, and local timing
varied. Replay verified all 41,184 records including warm-ups.

### Writer contention

Run with an in-memory store or a disposable RustFS bucket.

```sh
cargo bench --locked --bench wal -- --contention
bash benchmarks/rustfs.sh --contention
```

Each row uses a fresh log. Concurrent producers on a single-threaded Tokio
runtime split 256 unique 1 KiB records evenly after 16 warm-up records.
Each producer waits for its append to return before starting the next one.
Add `--quick` for 32 measured records after eight warm-ups.

Independent writers share a storage client and contend for the same fragment
slots. They pin each append to disable automatic append retries. The last row
lets eight producers share a single writer and use its normal batching.
`retry/rec` counts explicit retries after `LogContentionRetry`. Latency includes
those retries and recovery during the call. `HTTP/rec` also counts requests
made by the client's own retries.

The benchmark reports durable and indeterminate outcomes separately and
never resubmits those records. Before printing a row, it reopens the log
and checks every record ID, payload, acknowledged position and the full
sequence of offsets. Timing and HTTP counts exclude opening the writers,
warm-up, shutdown and this final recovery and verification.

The table shows the median of each reported metric across three local
MinIO runs at the default 500 µs interval. Times are in milliseconds.
With 256 records, a few long waits can fall beyond p99, so check the
maximum as well.

| Producers | Writers | Records/s | p50 | p95 | p99 | Max | Retries/rec | HTTP/rec |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 46.8 | 17.40 | 24.05 | 27.79 | 33.16 | 0.00 | 2.00 |
| 2 | 2 | 46.6 | 19.48 | 24.29 | 226.26 | 1774.11 | 0.03 | 2.38 |
| 4 | 4 | 45.5 | 16.75 | 360.86 | 1282.17 | 1755.77 | 0.08 | 3.45 |
| 8 | 8 | 54.9 | 15.36 | 672.51 | 1597.30 | 2193.61 | 0.20 | 4.75 |
| 8 | 1 | 228.6 | 38.07 | 43.51 | 43.98 | 44.18 | 0.00 | 0.50 |

With eight producers, sharing a writer increased median throughput by
about 4.2× and reduced p99, at the cost of higher median latency. Of the
768 measured appends with eight independent writers, 25 returned durable
contention and 46 were indeterminate. Replay found each record exactly
once in these runs. The shared writer returned a committed position for
every append.

#### Randomized retries

In `--contention` mode, set `S3WAL_BENCH_RETRY_US` to compare caller retry
policies. Zero (the default) yields to the Tokio scheduler. A positive value
sets the first retry window in microseconds. The benchmark draws a fresh
uniform delay from zero through that window after each retryable conflict.
The window doubles up to 16 times the initial value and resets for every
record. This setting affects the benchmark only.

```sh
S3WAL_BENCH_RETRY_US=2000 bash benchmarks/rustfs.sh --contention
```

`max gap` counts the largest number of other producers' records before a
producer's first measured record or between two of its records. Replay
checks that each producer's records stayed in order. With eight producers
taking turns, the gap is 7. In the full run, the largest possible gap
is 224 records, the entire output of the other seven producers.

In a separate experiment with eight independent writers, we compared
yielding against a 2 ms initial window capped at 32 ms. The table shows
medians across six runs per policy. Each policy ran first in three of the
six MinIO pairs. We measured the gap in the final three pairs.

| Store | Retry | Records/s | p99 ms | Max ms | Retries/rec | HTTP/rec | Max gap |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Memory | Yield | 1,706.3 | 43.5 | 55.4 | 2.15 | - | 97 |
| Memory | Jitter | 720.2 | 142.3 | 224.7 | 0.82 | - | 154 |
| MinIO | Yield | 80.8 | 1,102.1 | 1,523.8 | 0.12 | 3.95 | 162 |
| MinIO | Jitter | 84.7 | 1,292.6 | 2,122.5 | 0.12 | 3.65 | 175 |

The 2 ms window did not solve starvation. On MinIO, it reduced requests
per record but increased p99 and the largest gap. Eight producers sharing
a single writer had a gap of 7 in every measured MinIO run.

#### Yielding between bursts

The benchmark can override a profile with `S3WAL_BENCH_YIELD_AFTER`,
the number of published fragments per burst. Zero disables yielding. The pause
applies to the successful writer before its next fragment starts.

```sh
S3WAL_BENCH_WRITERS=8 \
  S3WAL_BENCH_RTT_MS=30 S3WAL_BENCH_YIELD_AFTER=4 \
  bash benchmarks/rustfs.sh --contention --profile
```

We compared eight independent writers on loopback MinIO with two
[simulated delays](#simulated-http-latency). Each setting ran first,
second and third once per delay. The table gives medians across the
three runs of 256 measured records each. The largest possible gap is
224 other records.

| Added ms | Burst | Records/s | p50 ms | p99 ms | Max gap | HTTP/rec |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 0 | 40.1 | 21 | 2,778 | 153 | 9.61 |
| 5 | 2 | 34.5 | 65 | 1,318 | 54 | 14.41 |
| 5 | 4 | 38.4 | 22 | 1,500 | 79 | 12.51 |
| 30 | 0 | 12.9 | 73 | 10,791 | 202 | 12.09 |
| 30 | 2 | 10.1 | 140 | 6,553 | 78 | 19.23 |
| 30 | 4 | 11.6 | 73 | 6,303 | 95 | 16.80 |

Both burst sizes reduced p99 and the maximum gap in each of the six
comparisons with the default. All 4,896 records including warm-ups
replayed exactly once across the 18 runs. No measured append returned
an indeterminate outcome.

Four fragments kept median latency close to the default. With 30 ms of
added delay, this reduced the median maximum gap from 202 to 95 records
and p99 from 10.79 to 6.30 seconds. Throughput fell by 10% and HTTP
requests per record rose by 39%. A burst of two reduced the median
maximum gap further but cost more requests and throughput.

With a single sequential writer and 5 ms of added delay, the median of
three runs fell from 32.4 to 29.7 records/s with a burst of four. Both
configurations had one run with a wait above 800 ms. Host load varied.
These local measurements are a starting point for tuning a specific store.

#### Manifest recovery profile

Add `--profile` to see where competing writers spend time after conflicts.
For a control run against RustFS, `--no-pool` sets
the maximum number of idle HTTP connections per host to zero.

```sh
cargo bench --locked --bench wal -- --contention --profile
bash benchmarks/rustfs.sh --contention --profile
bash benchmarks/rustfs.sh --contention --profile --no-pool
```

Each row reports totals for all measured appends and for the slowest 1%
rounded up (three records in a full run). `total_ms` sums per-record latency,
so concurrent waits overlap. `recovery` is the share of that sum spent in
the following operations, including storage client retries within them.

* `load_ms` covers loading the current manifest and preparing the writer's
  manifest state. `opens` counts these attempts.
* `probe_ms` covers reading and validating the next fragment, including
  checks that find an empty slot.
* `refresh_ms` covers optional conditional manifest reads after finding a
  fragment. `refreshes` counts those checks.
* `publish_ms` covers attempts to add a discovered fragment to the manifest.
  `publishes` counts attempts, including those that lose a race.

The profile also counts appends confirmed directly from the manifest
(`already_published`), uploads with an unknown outcome (`unresolved_uploads`)
and successful uploads whose publication could not be confirmed
(`unconfirmed_publications`). If replay misses a record, the failure
includes its ID, result and the stage observed by `--profile`. The stage
is `unknown` when no relevant event was recorded.

The HTTP counters in the profile cover recovery on the caller's task.
`http_412` counts failed preconditions and `transport_errors` counts requests
that returned an error before a response. Ordinary writes run on separate
tasks. The main table's `HTTP/rec` includes requests from both.

We ran four pairs on loopback MinIO with eight independent writers,
alternating which configuration went first. Each row below combines the
three slowest records from each run (12 total). Percentages use their
combined latency as the denominator. The HTTP columns count responses
and errors during those same records.

| Idle connection reuse | Load | Probe | Publish | Recovery | Opens | Publish attempts | HTTP 412 | Transport errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 40.8% | 11.6% | 40.5% | 92.9% | 195 | 176 | 167 | 58 |
| Disabled | 14.7% | 21.8% | 59.9% | 96.5% | 279 | 255 | 238 | 0 |

Across all 1,024 measured records with default pooling, recovery accounted
for 74.6% of cumulative append latency. Of 636 recovery publication attempts,
563 received HTTP 412. A writer can find the next fragment while another
writer is still publishing it. If the manifest changes before the recovering
writer's conditional PUT, it must reopen and check again. Disabling idle
connection reuse eliminated the observed recovery transport errors
but left these races in place. These local results may differ on remote S3.

#### Refresh before recovery

Run each recovery strategy on a fresh RustFS server.

```sh
bash benchmarks/rustfs.sh --contention --profile
bash benchmarks/rustfs.sh --contention --profile --refresh-before-recovery
```

We ran eight pairs on loopback MinIO with eight independent writers.
Each mode ran first in four pairs. Four pairs used separate builds and
four used the same binary with the flag off and on. Each run measured
256 records. The table shows medians across runs.

| Refresh | Records/s | p99 ms | Max gap | HTTP/rec | Recovery publish attempts | HTTP 412 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | 75.80 | 1419.1 | 137.5 | 4.44 | 167.0 | 141.5 |
| On | 69.25 | 1064.2 | 118.0 | 5.29 | 44.0 | 15.0 |

Refresh reduced p99 in seven pairs and the maximum gap in six. Across
2,048 measured records per mode, failed recovery preconditions fell from
1,143 to 121 and indeterminate outcomes from 110 to 66. The extra reads
increased HTTP requests per record in every pair. Throughput fell in six
pairs. Replay verified each record exactly once in both modes.
This extra read is only available as a benchmark experiment.

#### Adaptive refresh experiment

`--adaptive-refresh` tests a third policy in the contention benchmark.
Each logical append starts with refresh off. If a recovery manifest PUT
returns HTTP 412, the next reopen enables refresh for the rest of that
append, including retries. Other producers and later records start with
their own state. The benchmark uses the S3 HTTP client to identify a
failed precondition, so this mode requires an S3 endpoint. It leaves the
library API and defaults unchanged.

```sh
bash benchmarks/rustfs.sh --contention --profile --adaptive-refresh
```

We compared all three modes on loopback MinIO using the same binary.
Each of the six rounds used a different order. The table shows medians
for eight independent writers and 256 measured records per run. Refresh
and HTTP 412 counts are per run. A smaller maximum gap means a shorter
wait measured in other producers' records.

| Refresh | Records/s | p99 ms | Max gap | HTTP/rec | Refreshes | HTTP 412 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | 49.60 | 1926.0 | 151.5 | 4.730 | 0.0 | 177.5 |
| Adaptive | 51.00 | 1595.7 | 125.0 | 5.290 | 246.0 | 48.0 |
| Always | 52.40 | 1508.3 | 159.5 | 5.600 | 312.5 | 14.0 |

Compared with always refreshing, adaptive refresh made 357 fewer conditional
manifest checks in the six eight-writer runs. It made 186 more recovery
publication attempts and reopened the manifest 106 more times. Total
HTTP requests per record fell in only three of six rounds. Each policy
had the highest throughput in two rounds.

Compared with the default, adaptive refresh reduced p99 in 5 of 6 rounds
and the maximum gap in 4 of 6. In three of six four-writer runs, one
producer still waited through all 192 records from the other producers.
Replay verified every record exactly once. Given the mixed results,
adaptive refresh remains a benchmark option only.

#### Simulated HTTP latency

Set `S3WAL_BENCH_RTT_MS` to **add** a fixed round-trip delay in milliseconds
to every S3 HTTP attempt, including failed requests and client retries.
The benchmark waits half before sending and half before returning the
response or error. Concurrent requests can overlap. The `added ms` column
reports the mean time actually spent waiting per attempt, including
scheduling overhead. Zero skips the waits. Only warm-up and measured
appends use the delay. Opening writers and verifying replay are excluded.

Use `S3WAL_BENCH_WRITERS=1`, `2`, `4` or `8` to run a single independent
writer count, or `shared` for eight producers sharing a writer. Leave it
unset to run all five rows. This writer selection applies only to
`--contention`. The delay also works with [mixed traffic](#mixed-traffic).

```sh
S3WAL_BENCH_WRITERS=8 S3WAL_BENCH_RTT_MS=15 \
  bash benchmarks/rustfs.sh --contention --profile
```

Append `--adaptive-refresh` or `--refresh-before-recovery` to test the
other policies. Before adding direct publication checks, we ran three
rounds on loopback MinIO with 256 measured records per run. Each policy
ran first, second and third once per delay.
The shared writer control used the default policy in separate runs.
The table reports medians of the per-run metrics. The delay column gives
the configured addition to local latency. These runs simulate propagation
delay only. Real S3 service times, bandwidth and network jitter can differ.

| Delay ms | Eight producers | Records/s | p99 ms | Max gap | HTTP/rec | Recovery HTTP 412 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Off | 51.2 | 2,018.00 | 177 | 5.11 | 195 |
| 0 | Adaptive | 56.2 | 1,392.10 | 149 | 5.01 | 46 |
| 0 | Always | 54.8 | 1,638.22 | 136 | 5.36 | 12 |
| 0 | Shared writer | 196.2 | 46.18 | 7 | 0.50 | 0 |
| 5 | Off | 35.0 | 3,200.05 | 166.5 | 10.53 | 625 |
| 5 | Adaptive | 29.7 | 3,796.47 | 173 | 9.04 | 59 |
| 5 | Always | 31.8 | 3,874.15 | 175 | 9.21 | 32 |
| 5 | Shared writer | 77.9 | 532.15 | 7 | 0.50 | 0 |
| 15 | Off | 18.8 | 6,251.78 | 196 | 12.51 | 814 |
| 15 | Adaptive | 19.5 | 7,109.28 | 165 | 12.62 | 80 |
| 15 | Always | 19.1 | 6,134.89 | 217 | 13.30 | 48 |
| 15 | Shared writer | 75.2 | 135.42 | 7 | 0.50 | 0 |
| 30 | Off | 11.9 | 11,193.10 | 208 | 10.52 | 679 |
| 30 | Adaptive | 12.3 | 12,734.84 | 224 | 10.25 | 14 |
| 30 | Always | 12.7 | 11,966.23 | 224 | 10.14 | 4 |
| 30 | Shared writer | 47.1 | 186.53 | 7 | 0.50 | 0 |

In the timing experiment, replay passed in 47 of 49 full runs, including
all 12 shared-writer runs. The 5 ms Off row uses two successful runs.
Round two failed replay, as did a diagnostic rerun.
The first failure did not capture append outcomes.
In the rerun, all three missing IDs had returned `Indeterminate`. Such
writes may be absent. The benchmark requires every ID before reporting
throughput, so neither failed run contributes a timing.
Host load varied. A build overlapped the slowest 30 ms adaptive run
(4.9 records/s), which is included. Two shared-writer runs at 5 ms had
p99 over 500 ms despite no recovery. Treat small policy differences
cautiously.

At 30 ms, always refreshing cut median recovery HTTP 412 responses from
679 to 4, but all three independent-writer policies still had median p99
above 11 seconds. In each of the nine runs, recovery accounted for at
least 95% of the combined time of the three slowest appends. In five
runs, a producer waited through all 224 records from the other seven.
Sharing a writer allowed batching and avoided recovery in every run.

#### Confirming a published fragment

We traced 16 additional runs of the original writer with 5 ms of added
latency. All 4,352 IDs, including warm-ups, replayed exactly once. All
175 indeterminate appends had stored their fragment before the writer
exhausted its retries opening the log.

A separate stress test reproduced missing records. Three simultaneous
runs used separate prefixes on loopback MinIO, each with eight writers
and 5 ms of added latency. For all five missing IDs the client reported
a PUT transport error and then a 404 for the same key. Every successful
upload replayed. The earlier failed runs lacked per-request traces, so
their exact cause is unknown.

We tested direct publication checks separately before adding the bounded
PUT retry. At 5 ms, two runs per version (512 measured appends each)
returned 42 indeterminate results with the original writer and zero with
direct checks. Both versions averaged about 25 records/s. At 30 ms, one
of the two original runs failed replay with three indeterminate IDs.
Both runs with direct checks passed. Direct checks reduce uncertainty
after publication but cannot resolve a failed upload.

With both changes, we ran three logs concurrently per round, four rounds
at 5 ms and one at 30 ms. Replay verified all 4,080 IDs including warm-ups.
Among 3,840 measured appends, 229 were confirmed directly and none were
indeterminate. Median per-log throughput was 31.6 and 12.6 records/s,
respectively. Median p99 was still 3.54 and 10.35 seconds. Host load
varied, and these small local samples do not establish a speedup.

### Retired fragment cleanup

Run the sweep benchmarks separately. The second command uses RustFS.

```sh
cargo bench --locked --bench wal -- --cleanup
bash benchmarks/rustfs.sh --cleanup
```

The benchmark uploads one record per fragment, builds snapshots at the
default thresholds, and runs GC to retire the first 1,000 fragments. With
512 or 10,000 live fragments left, it recreates 0, 1, 100, 101 or 1,000
retired keys before each sweep. Each sample checks the deletion count.
After each workload it compares every remaining fragment key with the
manifest scan.

Each row reports p50 and p95 in milliseconds for one
`cleanup_retired_fragments` call over 20 samples after five warm-ups. Add
`--quick` for three samples after one warm-up. On S3, the additional columns
show mean requests per sweep, including retries. `GET` covers the manifest
and snapshots, `LIST` counts listing pages, and `Delete` counts individual
or bulk delete requests. Timing and request counts exclude setup, restoring
retired keys, warm-ups and verification.

Use a disposable bucket. A full run uploads 72,612 fragments, including
setup and warm-ups. The quick run uploads 22,128. Both leave 10,512 live
fragments plus metadata in the bucket.

One local run against MinIO 2025-10-15 over loopback with `object_store`
0.14.3 gave the following results. Latencies depend on the machine and
storage backend. The counts measure HTTP requests, and include each bulk
delete as a single request.

| Live | Retired | p50 ms | p95 ms | GET | LIST | Delete | HTTP/sweep |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 512 | 0 | 29.66 | 34.70 | 1 | 1 | 0 | 2 |
| 512 | 1 | 31.28 | 37.92 | 1 | 1 | 1 | 3 |
| 512 | 100 | 67.37 | 72.63 | 1 | 1 | 1 | 3 |
| 512 | 101 | 85.65 | 138.47 | 1 | 1 | 1 | 3 |
| 512 | 1,000 | 466.54 | 779.27 | 1 | 2 | 1 | 4 |
| 10,000 | 0 | 169.81 | 182.66 | 2 | 4 | 0 | 6 |
| 10,000 | 1 | 172.38 | 176.69 | 2 | 4 | 1 | 7 |
| 10,000 | 100 | 207.98 | 215.51 | 2 | 4 | 1 | 7 |
| 10,000 | 101 | 215.28 | 296.21 | 2 | 4 | 1 | 7 |
| 10,000 | 1,000 | 787.54 | 803.37 | 2 | 5 | 1 | 8 |

In this workload the first retained sequence number is 1,001. Only the
first bucket can contain retired keys. With 10,000 live fragments and no
retired keys, scanning that bucket took 4 LIST requests instead of the 11
used by a full prefix scan. With 1,000 retired keys, increasing the batch
size from 100 to 1,000 cut delete requests from ten to one. Total requests
fell from 13 to 4 with 512 live fragments and from 17 to 8 with 10,000.

## Tests

Run `cargo test --locked` for the in-memory suite and local HTTP tests.
The checkout enables `test-support` for tests and benchmarks through a
development dependency. Applications only need the default features.
In the packaged crate, add `--features test-support` to enable the S3
integration suite and the `wal` benchmark. CI tests both the checkout
and the packaged crate, including all crash tests on RustFS 1.0.6.

Run the S3 integration suite, including all four crash tests, with

```sh
bash benchmarks/rustfs.sh cargo test --locked --test s3 -- --include-ignored
```

Cargo skips the crash tests by default. The writer crash test uses a
shared bucket and stops a writer before and after fragment upload, after
manifest publication, and after acknowledgement. It also interrupts
orphan recovery on both sides of the conditional manifest write.

Each server crash test starts a private loopback RustFS process with
temporary credentials and storage. These tests ignore `S3WAL_TEST_ENDPOINT`.

The single-writer test uses a TCP relay to interrupt fragment and
manifest PUTs halfway through the body or after
RustFS accepts the write. One outage lasts through the writer's readback,
which must report `Indeterminate`. The test restarts RustFS on the same
data directory and checks replay and the next append without resubmitting
the record. This exercises process failure while the host stays running.

The concurrent test runs four independent `MultiWriter` clients against one
log. In each of four rounds they race for the same position. The test
records which fragment RustFS accepted, kills the server and simulates
lost responses for all four writers. It alternates immediate restarts with
outages that last through readback. The same handles then make 12 more
append attempts each. After each race, each burst and a final restart,
the test compares replay against the accepted uploads and the outcomes
reported to callers. It checks for gaps, duplicates and changes to earlier
records. Contention makes the number of records vary across runs.

The garbage collection test interrupts a writer and collector together
after saving the collection plan, publishing the manifest, deleting one
fragment, and completing a bulk delete. Before recovery it checks which
keys survived each restart. Two writers then race with the resumed
collector to recover an unpublished fragment and append new records.
The test verifies replay, the retention boundary and physical deletion
after each round and one final restart.

To run all three server crash tests, put `rustfs` and `curl` on PATH and run

```sh
cargo test --locked --test s3 rustfs_restart -- --ignored
```

For an existing RustFS or compatible S3 server, create a disposable
bucket named `s3wal-tests` in `us-east-1`, set `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` to the test credentials, and run

```sh
export S3WAL_TEST_ENDPOINT=http://127.0.0.1:9000
cargo test --locked
cargo bench --locked --bench wal -- --quick
```

Each test uses a unique prefix. Discard the bucket after testing.

## Origin

Extracted from [Chroma wal3 at 0c870b8](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3)
under the Apache 2.0 license (see `LICENSE`). The fork retains typed append outcomes and
conditional manifest refresh. It uses `object_store` for storage and has no
Chroma dependencies.
The original design notes in `DESIGN.md` describe the storage protocol and
historical Chroma deployment, including some APIs that differ from this crate.
