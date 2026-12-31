# Benchmarks

Run these commands from the repository root.

To [compare two writer revisions](../docs/testing.md#compare-writer-revisions)
on one runner, use the manual **Compare writer performance** workflow
or run `python3 benchmarks/compare.py <baseline-commit>` on Linux.

| Workload | What it measures |
| --- | --- |
| [Idempotent writes](results.md#idempotent-writes) | The cost of a new key and a retry compared with an ordinary append |
| [Writer profiles](results.md#profile-benchmarks) | How scheduling affects latency and throughput |
| [Sustained producers](results.md#sustained-producers) | Continuous appends on a shared writer |
| [Mixed traffic](results.md#mixed-traffic) | The first append after a burst |
| [Writer contention](results.md#writer-contention) | Independent writers competing for one log |
| [Keyed writer fairness](results.md#keyed-writer-fairness) | How many batches other writers finish while one batch waits |
| [Sustained keyed writers](results.md#sustained-keyed-writers) | Progress per writer with 8, 16 and 32 independent clients |
| [Writer handoff](results.md#writer-handoff) | Overlapping queue checks and reads with 8 and 32 writers |
| [Adaptive polling](results.md#adaptive-polling-under-pressure) | Writer progress and queue checks during five-minute runs |
| [Writers under pressure](results.md#writers-under-sustained-pressure) | Progress and request cost with two CPUs and competing readers |
| [Advisory tickets](results.md#advisory-tickets-for-keyed-writers) | Maximum gap and requests per key for 32 writers |
| [Admission under contention](results.md#admission-under-contention) | Requests, progress and stalls for competing writers |
| [Collection contention](results.md#collection-contention) | Where collection retries occur while keyed writers compete |
| [Retired fragment cleanup](results.md#retired-fragment-cleanup) | The time and requests needed to remove old fragments |
| [Replay and tailing](results.md#replay-and-tailing) | Serial, cold, warm and checkpoint replay, plus idle polling |
| [Manifest rollover](results.md#manifest-rollover) | Manifest traffic and snapshot requests for fixed batches and a recorded WAL tail |
| [Incremental receipt archive](results.md#incremental-receipt-archive) | Lookup, memory use and updates at up to 10 million keys |
| [Receipt storage and recovery](results.md#receipt-storage-and-recovery) | Compaction, crash recovery and estimated costs per million records |

## Manifest rollover

```sh
cargo bench --locked --bench wal -- --rollover
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh cargo bench --locked --bench wal -- --rollover
```

Each threshold gets a new log with 2,049 sequential 1 KiB appends.
Use `--quick` for 257 appends. Omit `TMPDIR=/dev/shm` to use local disk.
The meter counts conditional manifest PUT payloads and snapshot PUTs.
The transport counts actual HTTP requests, including retries, during
the append loop. A final full scan counts snapshot GETs separately.

To replay the batch sizes and encoded lengths from the
[historical manifest](../tests/s3_AA_construct_garbage/MANIFEST), run

```sh
cargo bench --profile dev --locked --bench wal -- --rollover-trace --quick
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh cargo bench --profile dev --locked --bench wal -- --rollover-trace
```

The quick run replays the 1,059 direct fragments once. The full run
repeats them twice in the same log so the old 2,048 threshold rolls over.
Each threshold starts empty. The benchmark divides synthetic payload bytes
evenly among each batch's records after accounting for the v2 envelope.
It verifies every starting position, record count and encoded size. The
final cold scan enumerates fragments without fetching their payloads.

Set `S3WAL_BENCH_ROLLOVER` to a positive fragment count to run a single
leaf size. The first command repeats the current default row of the
[binary manifest comparison](results.md#binary-manifest). The second
models a longer log without starting RustFS.

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 S3WAL_BENCH_ROLLOVER=128 \
  nice -n 15 taskset -c 0-3 bash benchmarks/rustfs.sh \
  cargo bench --profile dev --locked --features test-support --bench wal -- --rollover-trace --quick
python3 -B benchmarks/manifest_sizes.py
```

### Timing assumptions for the recorded tail

The manifest has no arrival timestamps. The replay uses one producer
that waits for each append to finish and submits the next batch without
an intentional delay.
`S3WAL_BENCH_RTT_MS=5` adds 5 ms to each HTTP request. See the
[measured latencies and limitations](results.md#latency-on-the-recorded-tail).

For latency measurements, use an optimized build. Each trial rotates
the threshold order and opens a fresh log per threshold. Four trials
put each of the four trace thresholds in every slot once. The p50, p95 and p99
cover individual append calls, including rollovers. The separate
`rollover_p50_us` covers only calls that wrote a snapshot.

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 S3WAL_BENCH_TRIALS=4 \
  bash benchmarks/rustfs.sh --rollover-trace --quick
```

### Replay a timed trace

Set `S3WAL_BENCH_TRACE` to a local JSON Lines file with one batch per
line. Use relative arrival times in microseconds, starting at zero
and in nondecreasing order. Each batch needs at least one record.
`payload_bytes` is the total unencoded payload size for the batch.
The benchmark synthesizes the contents. Leave out keys, paths and
payloads.

```jsonl
{"at_us":0,"records":1,"payload_bytes":2048}
{"at_us":0,"records":2,"payload_bytes":3072}
{"at_us":30000,"records":1,"payload_bytes":512}
```

```sh
S3WAL_BENCH_TRACE=/path/to/batches.jsonl S3WAL_BENCH_RTT_MS=5 \
  bash benchmarks/rustfs.sh --rollover-trace
```

Each threshold replays the file once per trial, even with `--quick`.
One producer processes batches in order. When a batch falls behind,
the next one keeps its original due time. The `arrival_p*_us` values
measure time from scheduled arrival to completion, including queueing
and scheduling delay. They model a single writer with a backlog.

## Incremental receipt archive

```sh
cargo test --locked --lib archive_scale -- --ignored --nocapture
```

Allow about 2 GB of temporary disk space. This exercises the actual page
builder and lookup code on a local filesystem. Use the RustFS workload
below for the end-to-end costs of receipt upload, merge and retirement.

## Replay and receipt costs

```sh
S3WAL_SCALE_FRAGMENTS=256 S3WAL_BENCH_RTT_MS=5 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 -- \
  scale_costs scale_recovery_requests --include-ignored --nocapture --test-threads=1
```

The test seeds 16 independent keys per fragment and forces small snapshots.
It compares a verified serial scan with cold, warm and mid-fragment replay.
The injected delay applies during replay. It also measures idle tailing and
[receipt storage and recovery](results.md#receipt-storage-and-recovery).
Request arrays count GETs, LISTs, deletes and other requests in that order.
Run the [residency sample](../docs/testing.md#reproduce-a-simulated-failure)
separately. See [resource measurements](results.md#resource-measurements).

## Run the suite

Use [`benchmarks/rustfs.sh`](rustfs.sh) to benchmark against
a fresh local RustFS server. Put `rustfs` on PATH (tested with 1.0.6).
The runner also uses Bash, Python 3 and curl with `--aws-sigv4` support.

```sh
bash benchmarks/rustfs.sh --quick
bash benchmarks/rustfs.sh --idempotency
S3WAL_BENCH_RTT_MS=20 bash benchmarks/rustfs.sh --idempotency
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
existing server, see [the test setup](../docs/testing.md#use-an-existing-server).
Historical results labeled MinIO were measured before the switch to RustFS.

Use `--idempotency` to compare ordinary 1 KiB appends, new keys, retries
on the same writer and retries after reopening. It also measures
[16-record batches](results.md#batching-keyed-writes) with one key per
batch or one per record. The [mixed-key rows](results.md#mixing-new-keys-and-retries)
alternate eight retries with eight new records. Only new records count
toward `records/s`, `MiB/s` and `HTTP/rec`. Use `ops/s` and `HTTP/op` for
rows that only retry completed keys. The standard suite includes these rows.

To model a slower network, set `S3WAL_BENCH_RTT_MS` with `--idempotency`.
The S3 transport waits half the requested delay before each HTTP call
and half after it. The `added_ms` column reports the measured mean delay
per request. Concurrent requests can overlap. The delay adds to the
backend's own response time. The same setting works with the
[concurrent writer and collection tests](../docs/testing.md#keep-writers-and-collection-running-together).

The suite also measures conditional appends, a 64-record batch, 16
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

For the optional [Casita publication benchmark](https://github.com/cachix/s3wal/tree/main/benchmarks/casita),
use a source checkout of both projects. It measures requests per committed
record and per imported root across four fragment intervals.
