# Benchmarks

Run these commands from the repository root.

To [compare two writer revisions](../docs/testing.md#compare-writer-revisions)
on one runner, use the manual **Compare writer performance** workflow
or run `python3 benchmarks/compare.py <baseline-commit>` on Linux.

| Workload | What it measures |
| --- | --- |
| [Shared receipt pages](results.md#shared-receipt-pages) | Requests, time and stored bytes for independent batches before and after compaction |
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
| [Cold receipt lookups](results.md#cold-receipt-lookups) | Latency, GETs and bytes for absent, historical and recently archived keys |
| [Concurrent receipt compaction](results.md#concurrent-receipt-compaction) | Time to publish overlapping groups against the same manifest |
| [End-to-end receipt compaction](results.md#end-to-end-receipt-compaction) | Listing, loading, publishing and retiring a group of completed receipts |
| [Appends during receipt compaction](results.md#appends-during-receipt-compaction) | Append p95 and p99 and receipts retired per second at different read limits |
| [Manifest retries and bulk deletion](results.md#manifest-retries-and-bulk-deletion) | Which requests overlap the slowest appends during compaction |
| [Receipt delete batch sizes](results.md#receipt-delete-batch-sizes) | Append stalls, compaction throughput and request counts at different batch sizes and concurrency limits |
| [Isolated receipt deletes](results.md#isolated-receipt-deletes) | Single bulk requests for existing and absent receipts on disk and tmpfs |
| [Distributed receipt updates](results.md#distributed-receipt-updates) | Reads and writes across a full merge cycle in a million-key archive |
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

## Shared receipt pages

Use a disk-backed temporary directory for the [local comparison](results.md#shared-receipt-pages).

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact scale::receipt_page_costs
```

[The test](../tests/s3/scale.rs) starts a new log for each workload. One
producer submits `order-i` keys with `i` as an eight-byte big-endian
payload. The next batch starts on acknowledgement of the previous one.
After the last batch, the writer compacts the receipts once. This
schedule and the payloads are synthetic. There is no injected delay.
The HTTP timeout is 120 seconds.

Each line reports batch count and width. The `write` and `compact`
arrays count GET, LIST, delete and other HTTP attempts in that order.
All other attempts in this test are PUTs. `before` and `after` report
object counts and body bytes under `idempotency/`. The timers cover
the append loop and the compaction separately. They exclude opening,
measuring the footprint, closing and reopening. The test checks every
returned position and retries the first, middle and last keys independently
after reopening.

## Cold receipt lookups

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
  cargo test --release --locked --lib cold_receipt_lookups -- --ignored --nocapture
```

Start with a million keys and add 57,344 more, either directly to the
tree or in seven runs of 8,192. Compare 256 absent keys, 256 hits in
the original million and 256 hits across the new keys. The `buffered`
case uses XOR filters for full run pages when construction succeeds.
The `bloom` control shares its base and uses 11-bit Bloom filters for
all runs. Probe both sets of filters with 100,000 absent keys.
The `uniform` control uses up to 16 children per directory and 11 bits
per key throughout. The `direct` case merges into the tree in one pass.
The `seed` case measures the original tree before adding new keys.
Each key rotates which layout goes first. A cold lookup starts
with empty writer caches and a known archive digest. The warm lookup
immediately retries that key. The HTTP connection pool is shared.
Opening a log, refreshing the manifest and building the indexes are
outside the measurements. GETs and bytes are totals over each row.
`http_gets` includes transport retries. Omit the RustFS wrapper and RTT
setting to measure the in-memory store.

## End-to-end receipt compaction

To reproduce the current layout from the [overflow comparison](results.md#compaction-after-two-large-bursts),
use a disk-backed temporary directory and leave `S3WAL_BENCH_RTT_MS` unset.

```sh
bash benchmarks/rustfs.sh cargo test --locked --lib receipt_compaction_end_to_end -- --ignored --nocapture
```

For a release build on tmpfs with 5 ms of simulated delay, run

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
  cargo test --release --locked --lib --features receipt-profile \
  receipt_compaction_end_to_end -- --ignored --nocapture
```

The test appends and compacts two groups of 8,192 keys in memory, then
appends 2,048 new keys. Set `S3WAL_COMPACT_KEYS` to any size from 1
through 8,192 to change the last group. Each of three trials restores
the resulting log into a fresh prefix, times `compact_receipts` and
verifies that no receipt rows remain on the claim pages. It checks every new
position, reopens the log and retries old and new keys and a conflict.
Setup and verification run outside the timer with no injected delay.

On RustFS, `load_us` covers listing and reading committed receipts up
to the first manifest GET. `publish_us` covers the manifest read,
archive work and conditional publication up to the first DELETE or
DeleteObjects request. `retire_us` covers deleting obsolete archive
objects and updating claim pages until the call returns. HTTP counts
include retries. Omit the wrapper and delay for an in-memory run,
which reports only total time.

## Appends during receipt compaction

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
  cargo test --release --locked --lib --features receipt-profile \
  append_during_compaction -- --ignored --nocapture
```

Each trial restores the [same log](#end-to-end-receipt-compaction)
and opens one default `Latency` writer. A single producer appends
one 1 KiB record at a time, starting the next call immediately after
the previous one returns. This synthetic schedule measures the
latency seen by a sequential producer. It does not model arrivals
at a fixed rate. The command adds 5 ms of round-trip delay to each
HTTP request during measurement.

The control (`reads=0`) runs 128 appends without compaction. The other
trials start one compaction on the same writer with a concurrency
limit of 8, 16 or 32 for claim page reads and retirement updates. Each setting runs once in
each position over four rounds. The final append counts even if it
finishes after compaction. `compact_us` ends at compaction completion.
`elapsed_us` and the HTTP counters include both operations through
the final acknowledgement. Setup, close and verification are excluded.

Each trial reports nearest-rank percentiles and sorted append times
in microseconds. Pool the samples for a setting before computing
percentiles across trials. Divide total appends by total elapsed time
and total retired keys by total compaction time for the two rates.
After reopening, the test verifies the exact positions and bytes of
all appends, checks receipt retirement and retries old and new keys.

## Manifest retries and bulk deletion

The [stall profile](../src/writer/once/archive/lookup/stalls.rs) uses
the same foreground workload at 16 reads. It requires an S3 endpoint
with bulk deletion. This now covers only obsolete archive objects,
typically one request in this workload. The serial control only affects
overlapping attempts. These commands run it twice on fresh loopback buckets.

```sh
logs=$(mktemp -d)
for run in 1 2; do
  TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
    cargo test --release --locked --lib --features receipt-profile \
    profile_compaction_stalls -- --ignored --nocapture > "$logs/$run.log" 2>&1 || exit 1
done
python3 benchmarks/receipt_stalls.py "$logs/1.log" "$logs/2.log" > "$logs/trials.csv"
```

Four rounds rotate four schedules. `normal` keeps the client's usual
DeleteObjects concurrency. `separated` holds the first delete after
archive publication until two more appends complete. This lets the
writer handle a stale manifest before deletion. `serial` allows one
DeleteObjects attempt at a time. `separated_serial` applies both
controls. All schedules finish deletion and verify the same log.
The controls live in the test HTTP connector.

Each `stalls` line records append intervals and selected HTTP attempts
in nanoseconds relative to trial start. The compactor's task scope
distinguishes its manifest GETs and PUTs from the writer's. The timers
include simulated delay through receipt of response headers. They
exclude the experimental wait and response body decoding. A status of
zero indicates a transport error.

The [summary script](receipt_stalls.py) rejects incomplete runs and
checks the requested separation and serialization. It assigns run
numbers in the order of the input logs. Retry time starts
at the first HTTP 412 response and ends at the next successful manifest
PUT response for that caller. `retry_append_us` covers the entire
longest append with a rejected manifest PUT. The `max_` fields describe
the slowest append in each trial, with a zero-based index. Delete
overlap uses the union of active request intervals. It can overlap
the writer's own HTTP time, so do not sum those columns.

The last three CSV fields group append durations by start time.
`loading` precedes the compactor's first manifest GET. `deleting`
means at least one DeleteObjects request was active. `other` includes
publication and gaps between requests. Every call retains its full
duration, including time after compaction returns.

## Receipt delete batch sizes

The [historical comparison](results.md#receipt-delete-batch-sizes)
measured deletion of one object per key. The current format retires
rows using conditional page PUTs. Use the [shared receipt page test](#shared-receipt-pages)
to measure the current implementation. To reproduce the historical
summaries from the saved trials, run the following commands.

```sh
python3 benchmarks/receipt_stalls.py --summary benchmarks/receipt-delete-batches.csv
python3 benchmarks/receipt_stalls.py --summary benchmarks/receipt-delete-pair.csv
```

### Isolated receipt deletes

Use the [isolated test](../src/writer/once/archive/lookup.rs) to check
whether slow DeleteObjects requests also occur with no active writer
or compactor. Run on a quiet Linux host and choose a disk-backed
directory for the first run.

```sh
logs=$(mktemp -d)
run_deletes() {
  TMPDIR="$1" python3 -B benchmarks/isolated_deletes.py --run "$logs/$2.log" > "$logs/$2.csv"
}
run_deletes "$logs" disk1 && run_deletes /dev/shm ram1 &&
  run_deletes /dev/shm ram2 && run_deletes "$logs" disk2
```

The [runner](isolated_deletes.py) builds before sampling CPU usage.
It records the share of CPU time used outside the benchmark over
the whole run, including setup and verification. It warns above
10% using the same threshold as the [writer comparison](../docs/testing.md#compare-writer-revisions).
Check for unrelated disk traffic too.

Each run creates 256, 1,000, 1,000 and 256 synthetic objects under
four fresh prefixes. Each object copies the bytes of a single-row
claim page to a distinct path shaped like the historical receipt keys.
This isolates backend behavior from compaction. For each prefix
it lists the keys, deletes them in one request, verifies an empty
listing and repeats the delete with the same keys. Each timed call
must use exactly one HTTP attempt. Timings include client processing
and reading the response body. Setup and verification are excluded.
This test uses a 120 s HTTP timeout and rejects simulated delay.

To see when RustFS is syncing files, run a separate diagnostic with
Linux `strace`. Use a new directory on tmpfs for each trace so trace
writes avoid the measured disk.

```sh
traces=$(mktemp -d /dev/shm/s3wal-sync.XXXXXXXX)
TMPDIR="$logs" python3 -B benchmarks/isolated_deletes.py --run \
  "$logs/disk-trace.log" --trace "$traces/disk" > "$logs/disk-trace.csv"
TMPDIR=/dev/shm python3 -B benchmarks/isolated_deletes.py --run \
  "$logs/ram-trace.log" --trace "$traces/ram" > "$logs/ram-trace.csv"
```

Omit `--run` to reanalyze existing logs. The script aligns the server's
`fsync` and `fdatasync` intervals with the client's wall clock. It
counts calls intersecting each request and reports their combined
wall time in `sync_active_us`, clipping at both ends and counting
overlap once. Elapsed time uses the monotonic clock. The analyzer
rejects a run if the two clocks disagree by more than 1 ms on any
request. If this happens, check host load and clock adjustments and
repeat the run with fresh log and trace paths. Tracing affects
timings and includes background work in the server process. Keep
these diagnostics separate from the untraced runs.

#### Trace deletion by pathname

For the repository's Linux RustFS 1.0.6 build, add `--paths` to
record file descriptor paths, renames and unlinks. Use fresh output
paths and keep the raw traces local. They include filesystem paths
and synthetic object names.

```sh
TMPDIR="$logs" python3 -B benchmarks/isolated_deletes.py --run \
  "$logs/disk-paths.log" --trace "$traces/disk-paths" --paths > "$logs/disk-paths.csv"
TMPDIR=/dev/shm python3 -B benchmarks/isolated_deletes.py --run \
  "$logs/ram-paths.log" --trace "$traces/ram-paths" --paths > "$logs/ram-paths.csv"
```

The [analyzer](rustfs_sync.py) follows temporary files through renames
and checks the [recovery sequence](results.md#what-rustfs-syncs-for-each-receipt)
for each key. It rejects missing or unexpected steps. Other server
versions and object layouts may require different checks. The
`receipt_active_us` column counts time with any matching sync active.
Syncs for different keys can overlap across phases, so adding the
three phase times can overcount. `other_syncs` counts calls that the
analyzer could not tie to these deletes.

## Concurrent receipt compaction

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
  cargo test --release --locked --lib concurrent_receipt_compaction -- --ignored --nocapture
```

One or two compactors each publish 8,192 completed keys to a fresh root
over the same million-key base. Two compactors share 4,096 keys and
use separate caches. Each of five trials alternates which read width
goes first. Width 1 checks siblings serially. Width 4 fetches up to four
siblings at once. Both use the current filters. Measure from the first
manifest read through conditional publication, retries and deletion of
obsolete archive objects. This excludes listing, loading and retiring
claim page rows. HTTP counters include retries. The benchmark
checks the exact union of run keys, payloads and positions after each
trial, then retries a historical key.

## Distributed receipt updates

```sh
TMPDIR=/dev/shm cargo test --release --locked --lib distributed_archive_costs -- --ignored --nocapture
TMPDIR=/dev/shm cargo test --release --locked --lib uniform_archive_costs -- --ignored --nocapture
```

The first command measures the current layout. The second uses uniform fanout
and Bloom filters with the same packed format. Both build one million entries
on a temporary local filesystem. Each step uses a fresh compactor
without a shared writer cache. Each trial merges a fresh batch of SHA-256 hashed operation IDs into the same base
root. It verifies all new entries and samples 100 old positions. Then it
compares eight successive 8,192-key updates using direct tree updates,
a single merge of all runs and a staged merge. Each starts at the same
root. The sustained case keeps adding full groups for a second cycle.
Steps with `added=0` finish pending ranges before the benchmark checks
that there are no runs left. Each step reports the bytes written
(`written`), GETs avoided by reusing verified objects (`reused`), bytes
saved (`saved`) and peak retained buffer capacity in bytes (`retained_peak`).
The `total`, `read`, `puts` and `gets` counters are cumulative.
The [results](results.md#distributed-receipt-updates) exclude position
checks, listing, retiring claim page rows and publishing the manifest.
Allow 1 GiB of temporary space. Omit `TMPDIR=/dev/shm` to use the system
temporary directory.

### Compaction CPU and allocations

```sh
cargo test --release --locked --lib --features receipt-profile receipt_merge_profile -- --ignored --nocapture
```

This Linux benchmark runs three trials on a single Tokio thread with an
in-memory store. Each case starts with a million keys. The `small` and
`uncached` cases add eight groups of 1,024 keys with and without directory
reuse. The `staged` case adds eight groups of 8,192 keys and finishes
the merge in seven idle steps. Each case starts with an empty cache.

The feature installs a counting allocator only in the Linux unit test
executable. Each step reports CPU nanoseconds from
`/proc/thread-self/schedstat`, allocation requests including reallocations,
total bytes requested, archive GETs and bytes read, and root size.
Scheduler accounting can round short steps, so compare totals over a
case. Requested bytes include temporary buffers and the full new size of
reallocations. They do not measure peak live memory. Input generation,
verification, receipt retirement and manifest publication are outside the
measurement. See the [results](results.md#distributed-receipt-updates).

## Incremental receipt archive

```sh
TMPDIR=/dev/shm cargo test --release --locked --lib archive_scale -- --ignored --nocapture
```

Allow about 2 GB of temporary space. Omit `TMPDIR=/dev/shm` to use the
default temporary filesystem. This exercises the actual page builder
and lookup code on a local filesystem. Use the RustFS workload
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
