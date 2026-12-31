# Benchmark results and experiments

See the [benchmark guide](README.md) for setup and a list of workloads.
Run all commands from the repository root. Results depend on the machine,
backend and simulated latency. The older MinIO measurements are included
for historical comparison.

## Writer handoff

The tags `bench/writer-before-handoff` and `bench/writer-handoff` preserve
the two revisions measured here and their earlier benchmark history.

The previous writer ([`adc1855`](https://github.com/cachix/s3wal/commit/adc1855f44c5e0f4636ff7270f3fe9313cb1aec6)) checked its place with LIST before
reading the manifest. The new writer ([`98d7dc2`](https://github.com/cachix/s3wal/commit/98d7dc2422840115dc06c6ec5742aecbfcb3f903)) overlaps those requests
after the previous ticket disappears. The [handoff tests](../tests/s3/receipt_gc.rs)
block each request until the other starts and check that a retry can
finish a receipt after the ticket is gone.

With eight writers and a memory-backed RustFS bucket, overlap completed
299 batches across two runs, up from 261 (+15%). The worst gap rose
from 3.898 to 4.036 seconds. Both of these gaps started at time zero.

With 32 writers on tmpfs, overlap completed 12% more batches at 5 ms
and 22% more at 30 ms. The longest gap at 30 ms fell below the 15 s
target. At 5 ms it rose from 10.451 to 11.095 s, missing the 10 s target.
These are single observations at each latency.

The shared-disk runs were inconclusive. The 30 ms pressure run improved,
but the 5 ms run and both eight-writer trials got slower. The one-minute
host load average reached 47 on 16 logical CPUs near the end of the
5 ms run. Background read throughput also fell from 158 to 46 MiB/s.
We repeated the comparison later with the bucket on tmpfs to reduce
disk contention. Host load also changed between the two experiments.

| Storage | Schedule | Writers | RTT ms | Batches | Batches/s | Fewest per writer | Longest gap s | Retries | HTTP/key | Background MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| disk | Previous | 32 | 5 | 304 | 2.53 | 9 | 25.590 | 0 | 23.1 | 157.6 |
| disk | Overlap | 32 | 5 | 75 | 0.62 | 2 | 57.027 | 0 | 45.7 | 46.3 |
| disk | Previous | 32 | 30 | 105 | 0.88 | 3 | 42.372 | 0 | 28.2 | 102.3 |
| disk | Overlap | 32 | 30 | 121 | 1.01 | 3 | 37.054 | 0 | 25.2 | 114.1 |
| tmpfs | Previous | 32 | 5 | 411 | 3.42 | 12 | 10.451 | 0 | 15.2 | 42.3 |
| tmpfs | Overlap | 32 | 5 | 462 | 3.85 | 14 | 11.095 | 0 | 14.5 | 45.5 |
| tmpfs | Previous | 32 | 30 | 250 | 2.08 | 7 | 16.352 | 0 | 16.0 | 54.3 |
| tmpfs | Overlap | 32 | 30 | 305 | 2.54 | 9 | 13.368 | 0 | 15.3 | 62.3 |
| disk | Previous | 8 | 30 | 20 | 0.44 | 2 | 22.988 | 0 | 28.0 | 0 |
| disk | Overlap | 8 | 30 | 17 | 0.38 | 1 | 38.262 | 0 | 36.0 | 0 |
| disk | Overlap | 8 | 30 | 17 | 0.38 | 1 | 29.988 | 0 | 27.3 | 0 |
| disk | Previous | 8 | 30 | 23 | 0.51 | 2 | 21.595 | 0 | 28.7 | 0 |
| tmpfs | Previous | 8 | 30 | 132 | 2.93 | 16 | 3.085 | 0 | 12.5 | 0 |
| tmpfs | Overlap | 8 | 30 | 150 | 3.33 | 18 | 4.036 | 0 | 11.9 | 0 |
| tmpfs | Overlap | 8 | 30 | 149 | 3.31 | 18 | 3.148 | 0 | 11.9 | 0 |
| tmpfs | Previous | 8 | 30 | 129 | 2.87 | 15 | 3.898 | 0 | 12.5 | 0 |

Each run used a fresh loopback RustFS 1.0.6 bucket on CPUs 0 and 8.
The [pressure workload](../docs/testing.md#add-sustained-resource-pressure)
ran for 120 seconds with 32 writers and two competing readers. The
previous writer ran first at 5 then 30 ms, followed by the new writer
at 30 then 5 ms. The eight-writer runs used 45 seconds each without
competing readers, in the order shown for each storage type.

To repeat the memory-backed runs on Linux, use the commands below.
Omit `TMPDIR=/dev/shm` to use the default temporary filesystem.

```sh
TMPDIR=/dev/shm bash benchmarks/pressure.sh

TMPDIR=/dev/shm S3WAL_SOAK_WRITERS=8 S3WAL_SOAK_SECONDS=45 S3WAL_BENCH_RTT_MS=30 \
  taskset --cpu-list 0,8 bash benchmarks/rustfs.sh cargo test --locked \
  --features test-support --test s3 keyed_writer_soak -- --ignored --nocapture
```

All 16 runs passed replay, collection and receipt verification.
Batch counts and gaps cover the common window. Requests, distinct keys,
retries and background reads include the drain. The [per-writer data](handoff.csv)
includes late completions and the start of each longest gap.

## Adaptive polling under pressure

With adaptive polling, the longest gap between successful batches fell
by 48% at 5 ms and 37% at 30 ms in the five-minute runs without the
recovery suite. Both gaps still exceeded the targets. Background read
throughput varied considerably, so these are single observations.

We repeated the [pressure test](../docs/testing.md#add-sustained-resource-pressure)
with the previous writer ([`1449d04`](https://github.com/cachix/s3wal/commit/1449d040e1b459032b3c2350cf70886f3b9c9a14)) and adaptive polling. Each run used 32
independent writers, two busy readers and loopback RustFS 1.0.6 on
CPUs 0 and 8. Only the writers had added latency. Each run started
with an empty bucket. The two-minute trial used a prototype. The five-minute
adaptive runs used the writer from [`f149d9a`](https://github.com/cachix/s3wal/commit/f149d9a4da03af46b5d51db715db3845461dfd77).

| Scheduler | RTT ms | Seconds | Batches | Batches/s | Fewest per writer | Longest gap s | Retries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous | 5 | 120 | 376 | 3.13 | 10 | 41.755 | 2 |
| Adaptive | 5 | 120 | 530 | 4.42 | 16 | 8.673 | 0 |
| Adaptive + suite | 5 | 300 | 828 | 2.76 | 25 | 33.860 | 0 |
| Adaptive + suite | 30 | 300 | 602 | 2.01 | 18 | 22.040 | 0 |
| Previous | 5 | 300 | 652 | 2.17 | 20 | 20.317 | 0 |
| Adaptive | 5 | 300 | 1,209 | 4.03 | 37 | 10.621 | 0 |
| Previous | 30 | 300 | 477 | 1.59 | 14 | 38.236 | 0 |
| Adaptive | 30 | 300 | 622 | 2.07 | 19 | 23.932 | 0 |

In the two-minute comparison, the longest gap fell from 41.755 s to
8.673 s. The previous scheduler had a much shorter gap of 11.679 s in
the [earlier run](#writers-under-sustained-pressure).

The first five-minute pair overlapped the RustFS recovery suite on
other CPUs sharing the same disk. That suite finished during the first
two minutes at 30 ms. At 5 ms, the longest pause started 239 seconds
into the run. All 32 writers finished 25 or 26 batches and none
needed a caller retry. At 30 ms the longest gap began at 78 seconds.
Every writer exceeded the gap target at both latencies.

We then repeated both five-minute runs without the recovery suite and
ran the previous scheduler in reverse latency order. The adaptive runs
still missed the 10 s and 15 s gap targets. At 30 ms, the longest gap
ran up to the deadline. The longest batch including drain took 27.242 s.
No adaptive writer saw more than 32 peer completions during a batch in
these two runs. A slow trip through the queue can still stall a writer
even when peers take turns.

| Scheduler | RTT ms | Seconds | LIST | HTTP | Keys | HTTP/key | Background MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Previous | 5 | 120 | 11,165 | 20,480 | 830 | 24.7 | 122.7 |
| Adaptive | 5 | 120 | 4,763 | 20,190 | 1,142 | 17.7 | 217.7 |
| Adaptive + suite | 5 | 300 | 9,300 | 37,061 | 1,747 | 21.2 | 135.6 |
| Adaptive + suite | 30 | 300 | 7,029 | 22,169 | 1,289 | 17.2 | 181.8 |
| Previous | 5 | 300 | 21,148 | 31,875 | 1,390 | 22.9 | 57.9 |
| Adaptive | 5 | 300 | 10,798 | 43,944 | 2,521 | 17.4 | 159.1 |
| Previous | 30 | 300 | 15,885 | 23,970 | 1,035 | 23.2 | 90.0 |
| Adaptive | 30 | 300 | 7,139 | 22,610 | 1,330 | 17.0 | 142.0 |

Writers space out queue checks using observed progress. With one
ticket ahead they poll it with HEAD and recheck the order with LIST.
The two-minute trial used 57% fewer LIST requests. HTTP counts include HEAD
and all other foreground requests through the drain. Keys are distinct
and include late completions. Batches and gaps use the common window.

Each run verified replay, collection and retries from a fresh writer.
The [per-writer results](endurance.csv) include when each longest gap
started in the five-minute adaptive runs. The other binaries predate
that field.

## Writers under sustained pressure

The [pressure runner](../docs/testing.md#add-sustained-resource-pressure)
put 32 writers, two independent readers and RustFS 1.0.6 on logical CPUs
0 and 8. The readers continuously fetched 256 KiB objects in separate
prefixes. Each case used a fresh bucket, 120 seconds of writes and a
final drain. Host activity outside those CPUs was uncontrolled.

| Scheduler | RTT ms | Batches | Fewest per writer | Longest gap s | Retries | HTTP | Keys | HTTP/key | Background MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 5 | 323 | 8 | 54.918 | 17 | 23,897 | 721 | 33.1 | 91.7 |
| Original | 30 | 282 | 8 | 18.649 | 0 | 15,074 | 639 | 23.6 | 215.2 |
| Revised | 5 | 533 | 16 | 11.679 | 0 | 23,999 | 1,150 | 20.9 | 160.6 |
| Revised | 30 | 288 | 8 | 14.364 | 0 | 12,725 | 651 | 19.5 | 242.0 |

At 5 ms the slowest writer completed twice as many batches and the
longest gap fell by 79%. It still exceeded the 10-second target by
1.68 seconds. At 30 ms the longest gap fell below the 15-second target.
Both revised runs stayed below 40 requests per key and completed
without caller retries.

The original scheduler left the queue after 15 seconds. The revision
waits while a writer advances, polls less often farther back and checks
the order again after removing a stalled ticket. The queue is advisory.
The original used the writer code from [`7211bfc`](https://github.com/cachix/s3wal/commit/7211bfc4d7271fe2fabc7467d5bf41df0477b61b) with the same load
generator as the revision.

Gaps and completions use the common window. Foreground HTTP requests,
distinct keys, caller retries and background bandwidth include the drain.
The added RTT applies only to writers. Replay, collection and retries
from a fresh handle verified every run. See the [per-writer results](pressure.csv).
These single observations include different amounts of background traffic.

## Advisory tickets for keyed writers

We tested commit [`dd1d11c`](https://github.com/cachix/s3wal/commit/dd1d11c48a10811134880d315df03928d82ee6c2) with 32 independent `MultiWriter` clients
and loopback RustFS 1.0.6. Each run lasted 120 seconds plus a final
drain. The [earlier isolated runs](#admission-under-contention) had
maximum gaps of 45.4 and 42.8 seconds and used 125.4 and 96.6 HTTP
requests per distinct key at 5 and 30 ms of added RTT.

| Run | Added RTT ms | Batches | Fewest per writer | Longest gap s | HTTP requests | Keys | HTTP/key |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Concurrent | 5 | 533 | 15 | 36.381 | 34,520 | 1,149 | 30.0 |
| Concurrent | 30 | 330 | 10 | 13.260 | 16,105 | 737 | 21.9 |
| Isolated | 5 | 859 | 26 | 5.512 | 38,339 | 1,810 | 21.2 |
| Isolated | 30 | 393 | 12 | 10.786 | 16,842 | 865 | 19.5 |

The first pair overlapped builds and recovery tests on the same host.
We repeated both cases after those jobs stopped, using the same binary.
Our targets were fewer than 40 requests per key and a longest gap below
10 seconds at 5 ms or 15 seconds at 30 ms. The concurrent 5 ms run
missed the gap target. The queue is advisory and does not guarantee
a maximum wait.

Writers verify the occupied slot in parallel, then use an advisory ticket
before moving the group. Once the manifest is durable, the writer releases
the ticket while completing its receipts. The next writer checks for
already completed keys while fetching the tail. These runs include
the conditional GET that protects claims during online compaction.

Batches and maximum gaps use the common window, including both edges.
Requests and distinct keys include the drain. Every run checks replay,
collects old data and retries every key. See the `tickets-concurrent`
and `tickets-isolated` rows in the [writer measurements](keyed-admission.csv).

To repeat the two isolated runs, stop other benchmarks first.

```sh
for delay in 5 30; do
  S3WAL_SOAK_WRITERS=32 S3WAL_SOAK_SECONDS=120 S3WAL_BENCH_RTT_MS=$delay \
    bash benchmarks/rustfs.sh cargo test --locked --features test-support \
    --test s3 keyed_writer_soak -- --ignored --nocapture
done
```

## Idempotent writes

```sh
bash benchmarks/rustfs.sh --idempotency
```

**Current request budget.** Online compaction adds a conditional
manifest GET after each successful group of new claims. With a warm
latency writer and no conflicts or archive misses, a fresh key now takes
five requests. A batch of 16 fresh independent keys takes 35. A warm
retry of a recent individual receipt still takes one GET. The historical
comparisons below predate that generation check.

In the earlier optimization, a writer went from six requests to four.
It skips the initial receipt and manifest reads. All four conditional
PUTs remain, covering the claim, fragment, manifest and completed receipt.
This saves two GETs per new key. The local runs did not establish a
latency improvement.

| Operation, 1 KiB | Previous HTTP/op | Current HTTP/op | Previous p50 ms | Current p50 ms | Previous p95 ms | Current p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `append` | 2 | 2 | 29.81 | 47.41 | 50.67 | 77.59 |
| `append_once`, new key | 6 | 4 | 87.14 | 94.62 | 98.07 | 152.13 |
| Completed key, same writer | 1 | 1 | 0.86 | 0.82 | 1.16 | 1.19 |
| Completed key, reopened writer | n/a | 2 | n/a | 1.69 | n/a | 2.81 |

We compared commit [`184d4f7`](https://github.com/cachix/s3wal/commit/184d4f7251ebe309798fe80c41da5b21f6bc9b85) with the optimized writer in four pairs on
loopback RustFS 1.0.6. Each version ran first twice. Each run used a fresh
prefix and the default latency profile. The table shows medians across
runs, with 100 sequential samples per row after five warm-ups. The earlier
benchmark did not measure retries after reopening. Opening the writer
is outside the timer. Replay checked all 105 keyed records after each run.

The HTTP counts held across all four pairs. Local load varied and some
runs overlapped a build. New-key p50 was lower in two pairs and higher
in two. Even the unchanged ordinary append ranged from 16.59 to 61.77 ms.

A recent retry uses one receipt GET. Without a local hint, the writer
tries a conditional create before reading the existing receipt. Idle
writers and `MultiWriter` also refresh the manifest before a claim.
Snapshots, contention and interrupted writes can add requests.
See [retry semantics](../docs/operations.md#retry-a-write-safely).

### Batching keyed writes

In this earlier test with 16 fresh 1 KiB records, 16 sequential `append_once` calls took 64
requests. A shared key brings that down to **4**. Keeping independent
keys takes **34** on the uncontended path. Both batch methods normally
write one fragment. Independent keys still need two receipt PUTs each.

| Method | Records/call | p50 ms/call | p95 ms/call | Records/s | HTTP/call | HTTP/record |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `append_once` | 1 | 94.33 | 100.84 | 11 | 4 | 4 |
| `append_many_once` | 16 | 66.89 | 97.27 | 225 | 4 | 0.25 |
| `append_keyed` | 16 | 136.58 | 162.87 | 100 | 34 | 2.125 |

Each column shows the median of three fresh loopback RustFS 1.0.6 runs
with the default latency profile. Each row used five warm-ups and 100
sequential measured calls. Input preparation and replay were outside the
timer. Replay checked each position and payload, and the benchmark checked
that each batch produced one fragment.

Throughput varied considerably. Single writes ranged from 10 to 30
records/s, shared keys from 145 to 383, and independent keys from 100
to 241. The last independent-key run made one extra HTTP request across
100 calls. These figures cover fresh keys. Choose based on
[what you need to retry](../docs/operations.md#batch-retries).

### Mixing new keys and retries

`append_keyed` now writes the eight new records in one fragment when a
call alternates eight completed keys and eight new keys. Repeated keys
keep their original positions.

| Eight retries per call | Previous HTTP/call | Current HTTP/call | Previous p50 ms | Current p50 ms |
| --- | ---: | ---: | ---: | ---: |
| Recent keys | 40 | 26 | 432.08 | 85.67 |
| After reopening | 99 | 42 | 514.98 | 103.04 |

The recent case reads eight receipts and spends 18 PUTs on the new
records. After reopening, the writer discovers completed keys through
eight failed conditional creates. In this order, removing them shifts
all eight new record indices. The writer conditionally updates those
receipts before uploading, adding eight more requests. Other input
orders can require fewer corrections.

We compared the previous per-record fallback and the optimized writer
in three pairs of short RustFS 1.0.6 runs using
`bash benchmarks/rustfs.sh --idempotency --quick`. Each row used five
warm-ups and five timed calls with 1 KiB records and the latency profile.
The recent case reuses the same eight keys. The reopened writer sees a
different set of completed keys on every call. Replay verified the
positions and contents outside the timer.

Values are medians across runs. Request counts held in all three pairs.
Treat latency as indicative only. One optimized call after reopening
took 1.43 seconds, and some runs overlapped compilation.

A longer run exposed occasional eviction of the eight reused keys as new
keys filled the 256-entry history. Refreshing entries on use kept the
recent case at 26 requests per call over 100 measured calls. That final
run averaged 94 new records/s with recent keys and 70 after reopening.
The reopened case averaged 42 requests per call. The all-new 16-key
workload still used 34 requests per call.

### Earlier six-request baseline

The original five-run comparison used a fresh local RustFS 1.0.6 bucket
per run. These figures predate the change and were collected separately
from the paired measurements above.

| Operation, 1 KiB | p50 ms | p95 ms | Ops/s | HTTP/op |
| --- | ---: | ---: | ---: | ---: |
| `append` | 15.89 | 19.85 | 63 | 2 |
| `append_once`, new key | 27.37 | 33.03 | 35 | 6 |
| `append_once`, completed key | 0.52 | 0.76 | 1,827 | 1 |

## Profile benchmarks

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

## Sustained producers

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

### RustFS measurements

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

### Previous MinIO measurements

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

### Earlier profile comparison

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

## Mixed traffic

Use `--mixed` to see how a shared writer handles intermittent bursts and
how long a single append takes when the other producers stop. The example
uses the [RustFS runner](README.md#run-the-suite) and adds a fixed delay per HTTP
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

### RustFS results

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

## Writer contention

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

### Randomized retries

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

### Yielding between bursts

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

### Manifest recovery profile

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

### Refresh before recovery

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

### Adaptive refresh experiment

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

### Simulated HTTP latency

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

### Confirming a published fragment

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

## Collection contention

### Snapshot rollover during collection

When collection leaves one child in a snapshot, the child already has
the same storage key that a new parent would use. The collector now
points directly at that child. This avoids duplicate conditional writes
and can also change when the next parent fills up.

```sh
bash benchmarks/rustfs.sh cargo test --locked --test s3 snapshot_rollover_with_a_moving_cursor -- --nocapture
```

The test appends 64 single-record fragments with both thresholds set
to two. Starting at append 16, it collects every four appends and
keeps nine records. It checks replay, collects the remaining records
and verifies that no snapshot objects remain.

| Per run on RustFS 1.0.6 | Snapshot PUT attempts | Objects created | Duplicate attempts |
| --- | ---: | ---: | ---: |
| Before ([`ee033c0`](https://github.com/cachix/s3wal/commit/ee033c0cfeff58fa56dbb4d557f72f418eb3cb2d)) | 104 | 78 | 26 |
| Promote the surviving child | 72 | 72 | 0 |

We counted snapshot writes at the storage boundary in two pairs on
loopback, reversing the order in the second pair. Both pairs gave the
same counts. The small thresholds deliberately force deep trees.

With four competing keyed writers, two 12-round runs per version
created 217 snapshots in total before the change and 218 afterwards.
Writers can race to create the same object. The single-writer savings
did not carry over to that workload.

### Competing snapshot uploads

When another writer helps publish a fragment, both writers may try to
create the same snapshot. Writers using the same `Arc<dyn ObjectStore>`
now share an overlapping PUT for the same full object key. Each writer
still checks the manifest ETag on publication. Separate clients and
processes can still race. A later upload always goes back to storage
because collection may have deleted the object.

```sh
S3WAL_STRESS_ROUNDS=12 bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_writes_with_collection -- --nocapture
```

Four writers shared one client while a collector advanced retention.
Each run verified 108 keys and retried them after collection. Both
rollover thresholds were two. We ran four pairs on loopback RustFS
1.0.6, with each version going first twice. Totals include setup and
the final audit. Reads count GET and HEAD calls at the store boundary.

| Version | Snapshot PUTs | Created | Duplicate attempts | Manifest PUTs | Reads |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before ([`276df93`](https://github.com/cachix/s3wal/commit/276df93652e9efcedf7737366192ad394b872f12)) | 1,335 | 428 | 907 | 1,428 | 13,983 |
| Shared uploads | 610 | 440 | 170 | 1,525 | 14,216 |

Duplicate attempts fell 81%. Sharing adds no read before a PUT, but
the timing of races changes. These runs made 97 more manifest PUTs
and 233 more reads. The counts measure requests under forced rollover
and do not establish an overall speedup.

### Competing manifest writes

A writer that loses a keyed fragment create can race to publish the
same fragment as the winner. `MultiWriter` now waits up to 50 ms and
checks the manifest ETag before helping. On a conditional conflict this
HEAD replaces an immediate fragment GET. The writer still checks the
receipt and verifies which upload won before moving a pending claim.

```sh
S3WAL_STRESS_ROUNDS=12 bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_independent_clients -- --nocapture
```

Four writers and one collector used five separate RustFS clients for
one log. Each run checked 108 keys, including retries after collection.
Both rollover thresholds were two. We ran four pairs on loopback RustFS
1.0.6 with each version going first twice. Counts include setup and
audit. Reads count GET and HEAD requests. Conflicts count rejected
conditional manifest PUTs, including those from collection.

| Version | Manifest PUTs | Conflicts | Snapshot PUTs | All PUTs | Reads |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before ([`a24a8b2`](https://github.com/cachix/s3wal/commit/a24a8b2d81ff3122bd279d3b3a4e621316c94199)) | 1,468 | 1,005 | 1,375 | 7,370 | 14,754 |
| Check ETag after a conflict | 795 | 339 | 779 | 5,921 | 12,718 |

Manifest conflicts fell 66%. The workload finished faster in two pairs
and slower in two. Total time for the write and collection loop rose
from 26.4 to 30.4 seconds. Batch retries rose from 18 to 20 and collection
retries fell from 15 to 5. The extra wait can cost latency even when
there are fewer requests.

As a control we ran two more 12-round pairs with
`continuous_keyed_default_snapshots`, which shares one client. Neither
version uploaded snapshots. Manifest conflicts fell from 597 to 117,
total PUTs from 3,180 to 2,389 and reads from 6,362 to 5,014. The loop
took 13.8 seconds in total before the change and 15.9 seconds after it.

### Network delay during collection

Checking the ETag reduced manifest conflicts in every pair. It saved
18–19% of HTTP requests at 0 and 5 ms, but less than 1% at 30 ms.
Each version finished faster in two of four pairs at every delay.
At 30 ms, three pairs had higher p95 batch latency with the check.
These runs show no consistent throughput improvement.

We repeated the [competing manifest writes](#competing-manifest-writes)
workload with a fixed delay on each HTTP attempt. To reproduce a run,
use the same test and benchmark files for both versions and switch only
the library under `src/` between [`a24a8b2`](https://github.com/cachix/s3wal/commit/a24a8b2d81ff3122bd279d3b3a4e621316c94199) and [`66bee1b`](https://github.com/cachix/s3wal/commit/66bee1b2d609ed918169d237e31e57ca46c47d59).

```sh
S3WAL_STRESS_ROUNDS=12 S3WAL_BENCH_RTT_MS=30 \
  bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_independent_clients -- --nocapture
```

Four writers and one collector used separate clients on loopback
RustFS 1.0.6. Each run verified 108 keys after collection. At each
delay we ran four pairs across two fresh servers, with each version
going first twice. The [individual runs](collection-rtt.csv) include
the measured delay and retry counts.

| Added RTT (ms) | Version | Conflicts | HTTP/key | Keys/s | Batch p50 (ms) | Batch p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Before | 1,021 | 49.63 | 19.85 | 337 | 834 |
| 0 | ETag check | 327 | 40.60 | 19.65 | 337 | 791 |
| 5 | Before | 685 | 35.60 | 10.42 | 595 | 1,002 |
| 5 | ETag check | 104 | 28.89 | 11.27 | 514 | 1,145 |
| 30 | Before | 471 | 28.13 | 3.41 | 1,194 | 4,367 |
| 30 | ETag check | 62 | 27.92 | 3.47 | 1,772 | 4,604 |

Conflicts are rejected manifest writes summed over four runs. HTTP
attempts per key and keys/s use the combined write, replay and
collection loops, excluding setup and audit. Each latency column is
the median of four per-run percentiles. Each run timed 48 three-key
batches, including contention retries. The simulated delay adds to
the local service time. The measured mean additions were 5.32 and
30.51 ms. These tests do not model remote service times, bandwidth
limits or variable network delay.

### Waiting before the ETag check

Skipping the wait increased manifest conflicts in all 12 pairs.
At 5 ms, checking immediately lowered p95 batch latency in all four
pairs but used 12% more HTTP requests. One slow delayed run accounted
for 4.8 of the 5.3 seconds saved across those four pairs.

At 30 ms, the immediate check cut median batch latency sharply, but
p95 rose in three pairs. Individual run medians ranged from 324 ms
to 2.3 seconds across the two builds. These results support keeping
the current wait when limiting conflicts is a priority.

Both builds used [`12a8803`](https://github.com/cachix/s3wal/commit/12a8803160bb5f8da9ccb8043ca906a3d76dec58) and the [same independent-client workload](#network-delay-during-collection).
The delayed build waits twice the failed create duration, capped at
50 ms. The immediate build computed the same delay and skipped only
`tokio::time::sleep(delay).await` in `src/writer/once.rs`. Both still
check the manifest ETag and use the same conditional write to recover
an unpublished fragment.

| Added RTT (ms) | ETag check | Conflicts | HTTP/key | Keys/s | Batch p50 (ms) | Batch p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Delayed | 321 | 39.73 | 20.14 | 333 | 699 |
| 0 | Immediate | 799 | 47.82 | 19.29 | 402 | 754 |
| 5 | Delayed | 141 | 29.62 | 10.39 | 562 | 1,126 |
| 5 | Immediate | 548 | 33.26 | 11.89 | 570 | 994 |
| 30 | Delayed | 83 | 27.66 | 3.33 | 1,658 | 4,175 |
| 30 | Immediate | 292 | 27.26 | 3.40 | 335 | 4,506 |

We ran four pairs at each added round-trip time across two fresh
RustFS 1.0.6 servers. Each build went first twice. Conflicts are totals
over four runs. HTTP attempts per key and throughput cover the timed
loop across 432 keys per row. Batch latencies are medians of the four
per-run percentiles, each based on 48 batches including contention
retries. See the [individual runs](etag-wait.csv) for the measured
delays, request counts and retry counts.

### Halving the wait before the ETag check

The shorter wait lowered p95 batch latency in all four pairs at 5 ms
but raised it in three of four pairs at both 0 and 30 ms. At 30 ms,
the shorter wait lowered median latency by 18% while more than
doubling manifest conflicts. We kept the current delay.

Two slow runs with the current wait accounted for 31 of the 35 seconds
saved at 5 ms. With no added delay, the short wait finished faster in
three pairs but took 10.4 seconds longer in the fourth. That one run
brought aggregate throughput down by 11%.

Both builds used [`b072512`](https://github.com/cachix/s3wal/commit/b0725128e0aa5d4d3702c17f5dfb842c84b64dfe) and the [same workload](#network-delay-during-collection).
The current policy waits twice as long as the failed fragment PUT,
up to 50 ms. The short policy waits for one PUT duration, up to 25 ms.
Only the delay expression in `src/writer/once.rs` changed. Both builds
check the ETag before recovery.

| Added RTT (ms) | Wait | Conflicts | HTTP/key | Keys/s | Batch p50 (ms) | Batch p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Current | 434 | 43.99 | 6.86 | 929 | 2,115 |
| 0 | Short | 658 | 46.76 | 6.09 | 929 | 2,948 |
| 5 | Current | 362 | 36.76 | 3.97 | 1,028 | 5,081 |
| 5 | Short | 472 | 35.67 | 5.83 | 899 | 1,942 |
| 30 | Current | 129 | 27.24 | 2.62 | 2,199 | 4,763 |
| 30 | Short | 287 | 28.47 | 2.72 | 1,814 | 6,450 |

Each row combines four runs of 108 keys. Conflicts are totals, and
latencies are medians of four per-run percentiles. Each build ran
first twice across two fresh RustFS 1.0.6 servers. Host load varied.
At 5 ms the [measured delay per HTTP attempt](etag-short-wait.csv)
ranged from 5.37 to 8.44 ms, so the size of the gain is uncertain.

### Keyed writer fairness

Grouped retries reduced HTTP attempts in all eight final pairs, from
22,141 to 15,454 in total. Caller retries fell from 21 to one. Both
p95 and the longest wait fell in seven pairs. In the other pair, with
30 ms of added delay and continuous collection, the worst wait rose
from 5.64 to 8.58 seconds.

Faster batches did not consistently improve fairness. Other writers
finished more batches during a single wait in five pairs. The collector
usually limits how far a fast writer can get ahead, which makes the
unpaced case especially useful.

We ran [four independent writers](../docs/testing.md#keep-writers-and-collection-running-together)
for 12 rounds on RustFS 1.0.6. Each run checked 108 distinct keys in
replay and again after collection. The unpaced case deferred replay
and collection until all batches had finished. The other case ran
collection throughout. Both used the same small snapshots.

```sh
S3WAL_STRESS_ROUNDS=12 S3WAL_BENCH_RTT_MS=30 \
  bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_unpaced -- --nocapture
```

The baseline ([`cec3a51`](https://github.com/cachix/s3wal/commit/cec3a51b30796c2cb528d645b75e5058415e1684), labeled `reload` in the data) rereads
the receipt and manifest after moving a pending key to a new slot.
The first experiment reused the successful
update's ETag and the manifest just checked during recovery. At 30 ms
it lowered p95 in all four pairs, but reduced throughput in both
unpaced pairs. At 5 ms, p95 rose in two pairs.

The second experiment kept two or more displaced keys together for up
to four moves. It first verified that neither the batch nor any member
won the old slot, then updated every receipt conditionally. This reduced
requests and p95 in all four pairs, yet in the 30 ms unpaced run the
longest wait rose from 7.76 to 13.23 seconds. Peers finished 29 batches
during a single wait, up from 15.

Resolving a pending shared key separately kept the other claims
together. Even so, the unpaced peer count rose from 10 to 21 at 5 ms
and from 17 to 19 at 30 ms. We kept grouped retries with the same
16-attempt limit as single keys before falling back to individual retries.

| Collection | Added RTT (ms) | Policy | Peer batches | Longest (s) | p95 (s) | HTTP/key | Keys/s |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| At end | 5 | Baseline | 12, 14 | 2.92 | 1.29 | 29.3 | 9.00 |
| At end | 5 | Grouped | 11, 18 | 2.32 | 0.84 | 16.6 | 17.01 |
| At end | 30 | Baseline | 17, 16 | 7.12 | 5.28 | 19.1 | 3.65 |
| At end | 30 | Grouped | 15, 9 | 4.22 | 2.19 | 13.8 | 5.78 |
| Continuous | 5 | Baseline | 7, 6 | 5.27 | 2.61 | 26.9 | 8.86 |
| Continuous | 5 | Grouped | 10, 7 | 1.21 | 0.91 | 20.7 | 17.42 |
| Continuous | 30 | Baseline | 6, 8 | 5.64 | 4.70 | 27.2 | 2.89 |
| Continuous | 30 | Grouped | 7, 9 | 8.58 | 4.39 | 20.4 | 3.40 |

Each row combines two runs in opposite execution orders. Peer counts
show each run's maximum number of peer completions during one batch.
Longest is the worst wait across both runs. The p95 column takes the
median of the two run percentiles. Throughput and requests include
replay and collection.

The [run data](keyed-fairness.csv) includes per-writer times, peer counts
and caller retries in execution order. Servers A and B tested receipt
reuse, C tested group moves, D added separate handling of pending keys
and E and F tested 16 attempts. Host load varied. Some builds and tests
overlapped the runs, including the 30 ms collection pair on E. These
short runs cannot establish a bound on how long a writer may wait.

### Sustained keyed writers

All writers made progress, but one went **109.3 seconds** without a
completion in a two-minute run. With 32 writers and 30 ms of added
delay, the slowest writer finished two batches while the fastest
finished 21. In each 32-writer run, 30 of the 32 writers had at
least one gap of 30 seconds or more. Seven writers waited at least
a minute at 5 ms, and nine did at 30 ms.

We ran the [timed soak](../docs/testing.md#soak-independent-writers)
on RustFS 1.0.6 with the grouped retry policy from [`b9bf810`](https://github.com/cachix/s3wal/commit/b9bf8107adcdf51dc651c297098275b79806f6e1). Each writer
had its own S3 client. All producers competed on one log for 120 seconds
before finishing their outstanding work. Replay verified all 4,842
distinct keys across the six logs. After collection, a fresh writer
recovered every original position from the receipts.

| Added RTT (ms) | Writers | Batches | Per writer (min / median / max) | Longest gap (s) | Peer batches | Retries | HTTP attempts | Keys verified |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 8 | 875 | 96 / 106.5 / 123 | 21.4 | 133 | 247 | 70,471 | 1,890 |
| 5 | 16 | 182 | 6 / 11 / 17 | 72.3 | 86 | 193 | 36,215 | 414 |
| 5 | 32 | 160 | 2 / 5 / 8 | 77.6 | 114 | 786 | 80,213 | 393 |
| 30 | 8 | 355 | 28 / 42.5 / 73 | 42.8 | 122 | 51 | 24,720 | 800 |
| 30 | 16 | 346 | 12 / 24 / 26 | 39.8 | 108 | 251 | 47,921 | 751 |
| 30 | 32 | 254 | 2 / 7 / 21 | 109.3 | 230 | 792 | 82,801 | 594 |

Batches and gaps cover the timed window. The peer count is the most
batches that other writers finished during one append. That count, caller
retries, HTTP attempts and keys include the final in-flight batch per
writer. HTTP counts exclude setup, replay, collection and receipt checks.
See the [per-writer results](keyed-soak.csv) for the full distribution.

At 30 ms, going from eight to 32 writers raised HTTP attempts per
verified key from 31 to 139. The same trend appeared at 5 ms, from
37 to 204. Host load varied substantially, especially during the 5 ms
sweep. Each combination ran once on a shared machine, so these numbers
cannot isolate the effect of network delay or establish a safe writer
limit.

### Backoff after repeated slot losses

[Randomizing the next retry](../docs/operations.md#retry-a-write-safely)
reduced requests per key in every comparison. The longest gap between
completions fell in five of six cases. At 32 writers with 30 ms of
added delay, 13 writers went at least 30 seconds without a completion,
down from 30. The worst gap fell from 109.3 to 43.0 seconds.

There was a tradeoff at 32 writers with 5 ms of added delay. Fewer
writers stalled for 30 seconds, but throughput fell 10% and the longest
gap grew from 58.1 to 61.2 seconds.

| Added RTT (ms) | Writers | Policy | Batches | Writers with 30 s gaps | Longest gap (s) | Retries/batch | HTTP/key |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 5 | 8 | Baseline | 894 | 0 | 16.3 | 0.26 | 35.9 |
| 5 | 8 | Backoff | 915 | 0 | 7.4 | 0.03 | 29.8 |
| 5 | 16 | Baseline | 537 | 0 | 27.5 | 1.17 | 83.5 |
| 5 | 16 | Backoff | 569 | 0 | 20.3 | 0.55 | 70.6 |
| 5 | 32 | Baseline | 354 | 22 | 58.1 | 4.12 | 203.2 |
| 5 | 32 | Backoff | 319 | 17 | 61.2 | 2.81 | 168.5 |
| 30 | 8 | Baseline | 355 | 3 | 42.8 | 0.14 | 30.9 |
| 30 | 8 | Backoff | 483 | 0 | 13.3 | 0.01 | 21.2 |
| 30 | 16 | Baseline | 346 | 6 | 39.8 | 0.69 | 63.8 |
| 30 | 16 | Backoff | 406 | 0 | 25.1 | 0.28 | 47.2 |
| 30 | 32 | Baseline | 254 | 30 | 109.3 | 2.77 | 139.4 |
| 30 | 32 | Backoff | 368 | 13 | 43.0 | 1.40 | 102.3 |

We used the [two-minute soak](../docs/testing.md#soak-independent-writers)
on RustFS 1.0.6. Compare [`1064c37`](https://github.com/cachix/s3wal/commit/1064c3734aeb3a788dc52d7bc6d0b4042a13d800) with the same test and backoff enabled
in the library. Each row represents one run. We repeated the 5 ms
baseline after the backoff runs because the original had much higher
host load. The 30 ms baseline comes from the earlier sweep. Load still
varied, so treat the differences as local observations.

Batches and gaps cover the common two-minute window. Caller retries
per batch and HTTP attempts per distinct key include the final
in-flight work. Replay and post-collection checks passed for all
6,632 keys with backoff and 6,025 baseline keys. See the
[per-writer results](keyed-backoff.csv) for the distribution.

### Refresh before publishing a snapshot plan

The collector now conditionally reads the manifest before publishing a
plan that removes or rewrites snapshots. If an append has advanced the
log, an idle collector checks the plan against that newer manifest and
still uses a conditional write. Plans covering only direct fragments skip
the extra read.

In four pairs of 12-round runs with frequent rollover on loopback RustFS
1.0.6, refresh reduced retries from 27 to 4. Both variants used the same
deletion path. Each went first twice. Times are totals for the four runs.

| Refresh | Successful calls | Retries | Rejected manifest writes | Workload time |
| --- | ---: | ---: | ---: | ---: |
| Off | 48 | 27 | 27 | 55.3 s |
| On | 48 | 4 | 1 | 60.0 s |

Three retries with refresh happened before a conditional write. The
additional read reduced conflicts. These runs showed no overall speedup.

```sh
S3WAL_STRESS_ROUNDS=12 bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_writes_with_collection -- --nocapture
```

### Deletion costs

An uninterrupted collection reuses the plan, ETag and committed manifest
from the update. That saves two GETs before deletion. A collector resuming
deletion separately reloads both objects and checks the retention bounds.

In two pairs of eight-round runs covering both snapshot settings, object
removal took 11.47 of 12.46 seconds in the delete phase with bulk requests.
Individual deletes took 11.15 of 12.24 seconds and required a request per
key. These measurements used the original path with both GETs.

We also timed the standalone deletion phase for 1,993 retired objects
on fresh RustFS prefixes. We prepared a log of 1,002 single-record
fragments with both rollover thresholds set to two, retained the last
fragment and copied the objects and published plan to RustFS before
starting the timer. The two bulk requests took 27.38 and 15.49 seconds
when issued serially, and 27.28 and 21.05 seconds when overlapped. We
reversed the order for the second pair. Host performance varied. We kept
serial bulk requests because overlapping them showed no consistent gain.

### Original contention measurements

Frequent rollover produced 60 collection retries across four runs,
compared with 4 at the default thresholds. Every retry followed a
rejected conditional manifest write. Of the 60 retries, 53 resumed
a saved plan and 7 had to recompute it.

The collector plans against the manifest it opened. Reading and
rewriting snapshots gives writers more time to change that manifest
before the collector tries to publish. A fresh collector checks whether
the saved plan still applies before reusing it.

| Snapshots | Outcome | Calls | Resumed | Replanned | GETs | PUTs | Plan ms | Update ms | Delete ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | Success | 64 | 4 | 0 | 0 | 0 | 1599 | 1067 | 7638 |
| Default | Retry | 4 | 0 | 0 | 0 | 0 | 81 | 30 | 0 |
| Small | Success | 64 | 53 | 0 | 91 | 8 | 909 | 1025 | 11267 |
| Small | Retry | 60 | 0 | 7 | 605 | 174 | 3975 | 295 | 0 |

GETs and PUTs count snapshot operations during planning. Times are phase
totals for the row. The delete phase includes checking the committed
retention boundary and clearing the saved plan. It took the most time
on successful calls. No failed call reached deletion.

To run one pair, start with the [concurrent collection test](../docs/testing.md#keep-writers-and-collection-running-together).

```sh
S3WAL_STRESS_ROUNDS=16 bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed -- --test-threads=1 --nocapture
```

We used a debug build and one loopback RustFS 1.0.6 server with a
fresh prefix per run. Each configuration went first twice. Four keyed
writers and a collector advanced through 16 rounds per run, checking
144 unique keys before deletion and retrying them afterwards. Both
rollover thresholds were two in the small case. With defaults the
retained log stayed short enough to avoid snapshot work during planning.
These timings describe this workload and include local storage latency.

## Retired fragment cleanup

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

## Manifest rollover

### Binary manifest

The [v5 root](../docs/DESIGN.md#binary-manifest) cut manifest PUT bytes
by 78.7% at the same rollover thresholds. With the new defaults the
reduction reached 88.6%. That took four extra snapshot PUTs during the
replay and four extra snapshot GETs for a cold full scan.

Each [run](manifest-v5.csv) started empty and replayed the same 1,059
direct fragments from the [recorded WAL](../tests/s3_AA_construct_garbage/MANIFEST).
The 1,148 records occupied 2,211,931 encoded bytes. Manifest writes fell
from 13.91 times that size to 1.59 times. These ratios exclude fragment
and snapshot payloads. The HTTP column counts all PUTs during appends,
including one fragment and one conditional manifest update per batch.

| Root | Fragments per leaf | Children per parent | Manifest PUT bytes | Largest root bytes | Snapshot PUTs | Cold scan snapshot GETs | HTTP PUTs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| v4 JSON | 256 | 1,846 | 30,773,286 | 59,608 | 4 | 4 | 2,122 |
| v5 binary | 256 | 1,846 | 6,544,886 | 12,545 | 4 | 4 | 2,122 |
| v5 binary | 128 | 1,846 | 3,506,370 | 6,597 | 8 | 8 | 2,126 |
| v5 binary | 64 | 1,846 | 2,147,930 | 3,917 | 16 | 16 | 2,134 |
| **v5 default** | **128** | **128** | **3,506,370** | **6,597** | **8** | **8** | **2,126** |

The [replay](README.md#manifest-rollover) verified positions, record
counts and encoded lengths using synthetic payloads. The WAL has no
arrival timestamps. One producer waited for each acknowledgement and
immediately submitted the next batch. Each configuration ran once in
a development build with the latency profile on local RustFS 1.0.6,
tmpfs and 5 ms added per HTTP request. These runs measure traffic.
They cannot establish a production latency improvement.

**Long-history estimate.** None of the replay runs filled a parent.
The [size model](manifest_sizes.py) uses the historical manifest's last
sequence number to simulate 1,420,323 v5 publications from an empty log.
It assumes one fragment per append, an eight-byte writer name, no
concurrent writers, no collection and no receipt archive. It counts
encoded roots and snapshot writes without issuing requests.

| Fragments per leaf | Children per parent | Manifest PUT bytes | Largest root bytes | Snapshot PUTs | Deepest snapshot |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 1,846 | 73,072,155,056 | 102,901 | 5,551 | 2 |
| 128 | 1,846 | 68,814,530,358 | 96,904 | 11,102 | 2 |
| **128** | **128** | **11,944,257,374** | **16,642** | **11,182** | **2** |
| 128 | 64 | 8,828,112,174 | 12,477 | 11,271 | 3 |
| 64 | 128 | 10,471,396,069 | 15,628 | 22,366 | 3 |

At 128 fragments per leaf, grouping 128 children per parent instead of
1,846 saves about 57 GB of modeled root writes for 80 additional snapshot
PUTs. A fanout of 64 adds another level at this history length. A leaf
size of 64 doubles the measured snapshot requests on the short replay.
The 128 by 128 default balances these costs.

### Earlier JSON manifest

With 2,049 sequential 1 KiB appends, rolling over at 256 fragments cut
conditional manifest payloads by 86.9% compared with 2,048. It added
seven snapshot PUTs and seven snapshot GETs for a cold full scan.
The previous 256 default kept one full leaf within a copy page. Going to 128
saves another 26.6 MiB of manifest traffic and doubles the snapshot
request count for this workload.

| Fragments per leaf | Manifest PUT bytes | Largest manifest bytes | Snapshot PUT bytes | Snapshot PUTs | Cold scan snapshot GETs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 23,891,887 | 22,984 | 477,066 | 32 | 32 |
| 128 | 34,731,313 | 33,673 | 473,418 | 16 | 16 |
| 256 | 62,660,001 | 61,177 | 471,594 | 8 | 8 |
| 512 | 121,684,633 | 119,281 | 470,682 | 4 | 4 |
| 2,048 | 479,879,571 | 470,008 | 469,998 | 1 | 1 |

The [sweep](README.md#manifest-rollover) starts each threshold with
an empty log. These logical object counts exclude initialization. The
last append triggers a rollover at every threshold. All leaves still fit
under the root. Longer logs also pay for parent snapshots and a growing
list of root pointers. Batching changes the number of fragments produced
per record, so compare thresholds at the application's actual batch size.

The in-memory and RustFS runs agreed on the byte and object counts.
In one debug build run against RustFS 1.0.6 on tmpfs with 5 ms added
per request, the observed HTTP totals matched two PUTs per append plus
the snapshot writes. Host load varied substantially between trials.
The previous 256 default targeted lower write traffic. These timings do not
establish a latency improvement.

| Fragments per leaf | Append HTTP requests | Median append ms | p95 append ms |
| ---: | ---: | ---: | ---: |
| 64 | 4,130 | 59.67 | 112.62 |
| 128 | 4,114 | 62.28 | 112.36 |
| 256 | 4,106 | 68.46 | 136.99 |
| 512 | 4,102 | 43.05 | 85.17 |
| 2,048 | 4,099 | 60.97 | 160.31 |

### Replay of a recorded WAL tail

The [historical manifest](../tests/s3_AA_construct_garbage/MANIFEST)
contains 1,059 consecutive direct fragments spanning 1,148 records and
2,211,931 encoded bytes. Of those batches, 974 contain one record, 81
contain two and four contain three. A [replay](README.md#manifest-rollover)
with synthetic bytes verified every batch's position, count and encoded
length. The benchmark starts empty and omits the 693 earlier snapshot
pointers. It cannot reconstruct the original arrival times or concurrency.

On one pass in memory, the 256 threshold reduced JSON manifest writes from
127,935,380 to 30,773,286 bytes. The old threshold did not roll over
in that window. Repeating the tail twice on loopback RustFS produced
2,118 fragments and 2,296 records at each threshold.

| Fragments per leaf | Manifest PUT bytes | Largest manifest bytes | Snapshot PUT bytes | Snapshot PUTs | Cold scan snapshot GETs | Append HTTP requests |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 63,406,615 | 61,177 | 471,772 | 8 | 8 | 4,244 |
| 512 | 122,368,511 | 119,284 | 470,860 | 4 | 4 | 4,240 |
| 2,048 | 480,699,203 | 470,186 | 470,176 | 1 | 1 | 4,237 |

For this JSON workload, 256 cut manifest traffic by 86.8% relative
to 2,048 and 48.2% relative to 512. The tradeoff against 2,048 was
seven additional snapshot PUTs and seven additional snapshot GETs on a
cold full scan. This was one development build run on RustFS 1.0.6
using tmpfs, the latency profile and 5 ms injected per request. Host
load varied, so use the byte and request counts for comparison.

### Latency on the recorded tail

**Recorded inputs** came from 1,059 consecutive WAL fragments. The
[optimized replay](README.md#manifest-rollover) preserved their order,
record counts and encoded lengths using synthetic payloads.

**Timing assumptions** were necessary because the manifest has no
arrival timestamps. A single producer waited for each append to finish
and submitted the next batch without a deliberate pause. RustFS 1.0.6
ran on loopback with tmpfs. The benchmark used the latency profile and
added 5 ms per HTTP request. The timer covered each append call and
excluded payload generation, opening the writer and the final scan.

Each log started empty and replayed the tail once. Each threshold ran
three times, once in each slot in the trial order. The table shows the
median of each percentile over the three trials per threshold. The last
column shows the smallest and largest p95 in the [raw results](rollover-trace.csv).

| Fragments per leaf | Append p50 ms | Append p95 ms | Append p99 ms | Range of p95 ms |
| ---: | ---: | ---: | ---: | ---: |
| 256 | 42.08 | 82.46 | 120.10 | 71.75 to 84.09 |
| 512 | 45.73 | 87.15 | 146.99 | 84.22 to 104.72 |
| 2,048 | 49.55 | 80.45 | 103.32 | 74.36 to 92.86 |

The 256 threshold had a lower median append time than 2,048 in all three
trials. Its p95 was higher in two of the three. The 2,048 threshold
never rolled over in this window. At 256 there were four snapshot
writes per log. Manifest writes fell from 127,935,380 to 30,773,286
bytes in every trial.

Host contention was high. Even the cold scan at 2,048, with no snapshot
GETs, ranged from 0.18 to 2.41 seconds.
The earlier JSON results favored 256 for lower write traffic. They do not
establish a production latency improvement. Use a [timed trace](README.md#replay-a-timed-trace)
to include the wait between arrival and dispatch.

## Bounded scans and copy

An in-memory comparison against `47f0cc8` used 256 fragments of one
4 KiB record each, with both source rollover thresholds set to four.
Starting at position one, either a one-file or a one-byte limit reduced
snapshot GETs from 81 to 3. A one-record limit already took 3 GETs.
A full scan still took 81 GETs and returned all 256 fragments.

With all destination fragment PUTs paused, the original copy fetched
all 256 source fragments. The bounded copy fetched eight and waited.
The [regression tests](../tests/s3/costs.rs) cover file and byte limits,
oversized fragments and copies spanning multiple pages.

## Incremental receipt archive

For a single insertion at ten million keys, the merge replaced five
objects and wrote six, including a split leaf. Peak process memory
stayed under 21 MiB. The benchmark checks each sampled position and
verifies the number of obsolete nodes equals the tree depth.

| Keys | Depth | Cumulative elapsed s | Peak RSS KiB | 1,000 absent lookups ms | 100 historical lookups ms | Objects replaced / written |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 3 | 1.78 | 18,436 | 137 | 541 | 3 / 4 |
| 1,000,000 | 4 | 20.35 | 20,480 | 237 | 2,256 | 4 / 5 |
| 10,000,000 | 5 | 219.36 | 21,168 | 1,254 | 3,039 | 5 / 6 |

One [debug build run](README.md#incremental-receipt-archive) used a
local filesystem and ordered synthetic digests in chunks of up to
8,192. Elapsed time includes checks at earlier sizes. Absent probes
start with an empty writer cache. Historical probes then sample evenly
spaced keys using the same cache. The insertion falls in the first
full leaf. Randomly distributed groups may touch many more pages.
RSS is the Linux process high-water mark. This isolates archive work
and excludes network latency, persisted individual receipts, manifest
publication and retirement. Use the RustFS test for those costs.

## Receipt storage and recovery

These earlier figures describe a prototype flat index. The current
archive uses a tree and leaf filters. See the [online merge
protocol](../docs/operations.md#compact-completed-receipts).

On RustFS 1.0.6 a merge of 4,096 completed keys reduced receipt storage
from 968,011 bytes in 4,096 objects to 621,621 bytes in two objects.
The segment and index retained all positions and payload digests, including
after collection in the recovery tests. A cold retry used two GETs after
opening, and the next retry on the same writer used none. New keys can
also incur a segment read. The original offline merge
took 50.7 seconds on a busy local server and 25.3 seconds in a second
run, each with 4,097 GETs, six LISTs, three PUTs and five bulk deletes. Repeated merges also read the old archive.

The following estimates use **illustrative inputs** of $5 per million
PUTs or LISTs, $0.50 per million GETs, free deletes and $0.02 per decimal
GB-month. Substitute your own rates. Exclude transfer, version history,
minimum object charges, opening the log, conflicts and snapshot writes.

| Work per million records | Request cost |
| --- | ---: |
| Ordinary append, one record per fragment | $10.00 |
| One new key per record, one record per fragment | $20.00 |
| One key per atomic batch of 16 | $1.25 |
| Independent keys in groups of 16 | $10.63 |
| First merge of one million receipts, extrapolated | $0.51 |

For one million unique keys, extrapolating the small run gives about
236 MB ($0.0047/month) before and 152 MB ($0.0030/month) after merging.
These are receipt bytes only. At 1,000,000 new keys per day, 365 days
of merged history would take 89,112 segments plus one index, assuming
full segments except the last. History still grows with unique keys.
Grouping operations under one key saves more when whole-batch retries
fit the application.

The recovery benchmark interrupts one fresh `append_once`, reopens the log
and retries the same key. Counts include failed conditional requests.

| Interrupted after | Original requests | Reopen | Retry | Total |
| --- | ---: | ---: | ---: | ---: |
| Receipt claim | 1 | 2 | 6 | 9 |
| Fragment upload | 2 | 5 | 6 | 13 |
| Manifest publication | 3 | 2 | 6 | 11 |
| Receipt completion | 4 | 2 | 2 | 8 |

## Resource measurements

The isolated Linux residency sample started at 5,880 KiB RSS and reached
16,340 KiB with 2,048 open in-memory logs. After closing them, the test
alternated batches of ordinary and independently keyed 32 KiB records,
collecting every 2 MiB. All eight samples from 16 to 128 MiB ingested
reported 17,816 KiB RSS. This bounds what we observed on one allocator
and workload. The in-memory backend also retains receipts.

A separate blocked-store test held 24 replay streams on one handle.
Only 64 fragment operations reached the backend. Dropping the streams
freed capacity for replay from a new checkpoint.

## Replay and tailing

With 256 fragments on RustFS, cold replay finished in 723 ms compared
with 2,086 ms for a serial scan. Both issued 504 GETs. Prefetch reduced
elapsed time by overlapping fragment reads. Warm replay saved another
247 GETs by reusing snapshot metadata.

| Fragments | Serial ms | Cold ms | Warm ms | Warm seek ms | Cold GETs | Warm GETs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 81 | 38 | 24 | 17 | 13 | 9 |
| 64 | 549 | 196 | 141 | 78 | 122 | 65 |
| 256 | 2,086 | 723 | 501 | 274 | 504 | 257 |

The [scale test](README.md#replay-and-receipt-costs) used RustFS 1.0.6
with 5 ms injected RTT during replay. Each fragment held 16 eight-byte
records. Snapshot thresholds of two forced deep traversal. The serial
control loaded all descriptors and verified each fragment in sequence.
Cold replay used a fresh reader. Warm replay reused that reader, then
the seek started three records past halfway. All reads checked every
returned position and payload. At 256 fragments the first record arrived
in 79 ms cold and 14 ms warm.

In an earlier trial a 64-entry cache evicted small snapshots before
the following pass could reuse them. Raising the cap to 512 kept the
same 4 MiB memory budget. Larger histories can still evict metadata.
We kept fragment reads uncached so each replay verifies the stored
bytes. Eight-byte test records give little evidence for adding a
compression format.

With the injected delay turned off, an idle tail made six conditional
requests in two seconds. Appending and observing the next record took
598 ms including polling delay. Polling backs off to one second. These
are single runs on a shared host. Expect variation between runs.

## Admission under contention

The first sweep used the same two-minute workload as the
[earlier backoff tests](#backoff-after-repeated-slot-losses) with
conditional manifest reads, stale upload avoidance and a short pause
before a displaced winner claims new keys. HTTP requests per key fell
in all six comparisons. At 16 writers with 30 ms of added RTT, that
meant 32.9 requests per key compared with 47.2, and 446 completed
batches compared with 406.

Progress varied at high contention. In the first sweep, the worst
32-writer gap grew from 61.2 to 80.2 seconds at 5 ms, and from 43.0 to
55.3 seconds at 30 ms. The host was also running builds and tests.
We repeated both 32-writer cases separately with the final code,
which also reuses a single-key claim and witness after displacement.

| Added RTT ms | Writers | Run | Batches | Fewest per writer | Longest gap s | Writers with 30 s gaps | HTTP/key |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 5 | 8 | first | 730 | 81 | 11.4 | 0 | 25.2 |
| 5 | 16 | first | 572 | 22 | 18.2 | 0 | 61.4 |
| 5 | 32 | first | 300 | 4 | 80.2 | 18 | 152.8 |
| 30 | 8 | first | 490 | 53 | 9.3 | 0 | 15.5 |
| 30 | 16 | first | 446 | 22 | 25.9 | 0 | 32.9 |
| 30 | 32 | first | 313 | 6 | 55.3 | 22 | 99.1 |
| 5 | 32 | repeat | 468 | 9 | 45.4 | 9 | 125.4 |
| 30 | 32 | repeat | 336 | 7 | 42.8 | 12 | 96.6 |

In the isolated 5 ms run, 32 writers completed 468 batches, up from
319 in the earlier backoff run. At 30 ms they completed 336, down from
368. Worst gaps were 45.4 and 42.8 seconds. The variation across runs
is large enough that these numbers should guide workload-specific tests.

See the [per-writer results](keyed-admission.csv). Batches count only
completions in the common window. Requests and distinct keys include
the final drain. Reproduce a repeat with `S3WAL_SOAK_WRITERS=32` and
the [timed soak](../docs/testing.md#soak-independent-writers).

Use a shared writer or [partition by account](../examples/partitioned.rs)
when possible. These results do not establish bounded wait times.
Temporary writer ownership would require a durable fencing token checked
by every publisher and recovery path. An expired lease alone cannot stop
a delayed upload. We kept conditional creation and cooperative orphan
recovery and left lease-based scheduling out of the protocol.
