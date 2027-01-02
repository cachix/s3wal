# Benchmarks

Run these commands from the repository root.

For a quick check of [request and byte budgets](../docs/testing.md#check-the-public-api-and-storage-costs)
across all writer profiles, run the cost tests in memory. With `--nocapture`
they print fragment and manifest bytes for each payload size.

```sh
cargo test --locked --features test-support --test s3 costs:: -- --nocapture
```

To [compare two writer revisions](../docs/testing.md#compare-writer-revisions)
on one runner, use the manual **Compare writer performance** workflow
or run `python3 benchmarks/compare.py <baseline-commit>` on Linux.
The same workload supports 0.1 and 0.2. To check a local redesign against
committed HEAD without starting RustFS, run
`python3 benchmarks/compare.py --check --worktree HEAD`.

| Workload | What it measures |
| --- | --- |
| [GC with interrupted writers](results.md#gc-with-interleaved-claims-and-interrupted-writers) | Repeated group and fragment reads across interleaved claims |
| [GC after keyed appends](results.md#preserving-keyed-writes-during-collection) | Full and partial collection on the original writer and on a fresh handle |
| [Shared receipt pages](results.md#shared-receipt-pages) | Requests, time and stored bytes for independent batches before and after compaction |
| [Reusing claim pages](results.md#reusing-claim-pages-after-compaction) | Claim PUTs, reads and submitted bytes as the log fills and after retirement |
| [Sharing batch completion](results.md#sharing-batch-completion) | All PUTs, retained receipt bytes, retries and compaction for eight 128-key batches |
| [Wide batches with competing writers](results.md#wide-batches-with-competing-writers) | Throughput, append latency, claim conflicts and shared completions for one, two and four writers |
| [Sharing completion after a page reload](results.md#sharing-completion-after-a-page-reload) | The same workload with shared completion enabled after a successful claim retry |
| [Queueing before wide claims](results.md#queueing-before-wide-claims) | First-batch waits, progress and receipt storage after a peer changes a page |
| [Checking for an idle queue](results.md#checking-for-an-idle-queue) | Ticket writes saved by a returning writer, tail latency and progress under contention |
| [Two-writer timing](results.md#two-writer-timing) | Time spent claiming pages, publishing and releasing tickets in sequential and concurrent comparisons |
| [Refreshing claim pages after waiting](results.md#refreshing-claim-pages-after-waiting) | Extra GETs, avoided PUTs and total requests for one, two and four writers |
| [Mixed batch sizes](results.md#mixed-batch-sizes) | Claim page GETs and rejected PUTs at different refresh thresholds |
| [Wide batch ticket deletion](results.md#wide-batch-ticket-deletion) | Handoff and filesystem costs of DeleteObjects and DELETE with two competing writers |
| [Fresh appends with simulated latency](results.md#fresh-appends-with-simulated-latency) | Time saved on manifest reads and the full append with 0, 5 and 30 ms of added delay |
| [Shared pages under contention](results.md#shared-pages-under-contention) | Conditional reads, page conflicts, ticket polls and progress for 8, 16 and 32 writers |
| [Ticket expiry](results.md#ticket-expiry) | Admission time, abandoned tickets and repeated cleanup attempts on disk |
| [Stalled ticket reads](results.md#stalled-ticket-reads) | Admission and writer progress when one ticket HEAD stalls |
| [Writer request timings](results.md#writer-request-timings) | Ticket, receipt and publication requests during the longest admission wait |
| [Ticket deletion on RustFS](results.md#ticket-deletion-on-rustfs) | Filesystem syncs for DeleteObjects and DELETE on disk and tmpfs |
| [Releasing a writer ticket](results.md#releasing-a-writer-ticket) | Writer progress with synchronous deletion, background deletion and an explicit release marker |
| [Recovering and batching ticket releases](results.md#recovering-and-batching-ticket-releases) | Crash recovery, bulk deletion and the cost of deferring cleanup until drain |
| [Releasing tickets through the manifest](results.md#releasing-tickets-through-the-manifest) | Ticket PUTs saved, extra HEADs and writer progress with a release ID in manifest metadata |
| [Isolating the manifest hint](results.md#isolating-the-manifest-hint) | Background deletion with and without release hints, paced polling and tickets still visible after a match |
| [Ticket polling at 30 ms](results.md#ticket-polling-at-30-ms) | Longer contention runs and recovery when the release hint changes before cleanup |
| [Tracing ticket expiry](results.md#tracing-ticket-expiry) | Correlate an expiring waiter's observations with the owner's queue position, publication and cleanup |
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

### Claim page writes

Run the [page reuse measurements](results.md#reusing-claim-pages-after-compaction)
on disk-backed RustFS without injected delay.

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --include-ignored --nocapture --test-threads=1 --exact \
  receipt_gc::shared_receipt_pages_bound_claims_and_retire_by_conditional_put \
  scale::claim_page_writes
```

The original page reuse runs predate [shared batch completion](#batch-completion-costs).
The current writer can complete eligible batches in a separate object,
so their claim page counts will be lower.
The [cycle test](../tests/s3/receipt_gc.rs) writes and compacts two
successive 513-key batches. A separate handle verifies each batch so
the producer's cache reflects compaction alone. The [growth test](../tests/s3/scale.rs)
appends 8,320 synthetic one-byte records using consecutive decimal
keys. It compacts once, checks every position from a fresh handle and
writes 128 more keys on the original handle. The producer waits for
each acknowledgement. The `start` column counts records appended
before the phase. The meter counts logical claim page requests and
PUT body bytes, including failed conditional writes. It excludes
manifest, fragment and immutable archive traffic.

For the control, use these tests on `1007a1e` with the previous
three-PUT bound per page and allow 64 claim GETs in the second cycle.
The [layout experiment](results.md#claim-page-layout) used the same
growth test with different digest prefix lengths and page capacities.

### Batch completion costs

Run the [batch completion workload](../tests/s3/scale.rs) with a
disk-backed temporary directory. This writer produces the `integrated`
rows in the [comparison](results.md#sharing-batch-completion).
The control includes claim page reuse and completes each page with
a separate PUT. The other rows record the earlier design experiments.

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact scale::receipt_completion_costs
```

Each prefix starts empty. With `seed=4096` the writer first appends
and compacts 4,096 keys. Then one producer submits eight batches of
128 new decimal keys, waiting for each acknowledgement. Every payload
is the single byte 23. The data and schedule are synthetic.

On the unseeded log the writer adds 16 single keys, retries the last
batch and collects all fragments. A new handle retries key 7 and a
handle opened before the writes retries key 516. The test also checks
that changing the payload of key 15 fails. For `cold_batch` a new
handle retries the third batch on the unseeded log or the last batch
on the seeded log. Both runs then compact and verify every
position on a fresh handle without any PUTs.

Each [CSV row](receipt-completion.csv) covers one phase. `gets`,
`lists`, `deletes` and `other` count HTTP attempts, including SDK
retries. A bulk delete counts once. `puts` and `put_bytes` count
logical PUT attempts and submitted body bytes across all objects,
including failed conditions. `claim_puts` and `claim_bytes` are the
claim page subset. The last two columns measure all objects under
`idempotency/` after one and eight batches. Blank cells mean the
footprint was not sampled. Opening, seeding, collecting, checking the
conflict and inspecting storage are outside the counts.

### Wide batches with competing writers

Run the [fixed-work test](../tests/s3/continuous/wide.rs) with a
disk-backed temporary directory. Set `S3WAL_WIDE_WRITERS` to 1, 2 or 4
to repeat the [comparison](results.md#wide-batches-with-competing-writers).
The total batch count must be a positive multiple of the writer count.

```sh
S3WAL_WIDE_WRITERS=4 S3WAL_WIDE_BATCHES=12 S3WAL_BENCH_RTT_MS=0 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --test-threads=1 --exact continuous::wide::keyed_batch_writers
```

Each invocation opens a fresh log with one client per `MultiWriter`
handle. All handles start together. Writer `w` submits batches numbered
`w`, `w + writers` and so on, waiting for each acknowledgement. Batch
`b` defaults to 128 consecutive `order-i` keys starting at `i = 128 * b`.
Each payload encodes `i` as eight big-endian bytes. The keys, payloads
and timing are synthetic.

The [trial rows](wide-writers.csv) cover the first start through the last
acknowledgement. `http` counts HTTP attempts including retries. `page_puts`
counts claim page PUT attempts and `conflicts` counts their 412 responses.
`groups` counts shared receipt objects before compaction. Outside the timer,
the test checks replay, compacts and retries every key from a fresh handle,
verifying that each position and the log end stay unchanged.

The [call rows](wide-writer-calls.csv) use the same clock for every writer
in a trial. Latency includes preparing entries and any caller retries.
`peers` counts other writers' completions during the call. Each trial
reports the largest such count and how many distinct writers finished a
batch in the first half of completions. Join the files on `run` and match
the two builds on `pair` and `writers`.

The first comparison used `1007a1e` with the [claim page reuse](#claim-page-writes)
change as its control. The integrated build shared completion only if
every primary accepted its first conditional write.

The [reload comparison](results.md#sharing-completion-after-a-page-reload)
uses the same [trial](reload-writers.csv) and [call](reload-writer-calls.csv)
columns. Its `direct` baseline is the previous integrated build. The
`reload` build allows shared completion after reloading the claim
page. To repeat the direct policy on that build, require
`shared && direct && attempts == 0` for `complete_together` in
[the batch writer](../src/writer/once/batch.rs).

The [admission comparison](results.md#queueing-before-wide-claims) uses
the same [trial](admission-writers.csv) and [call](admission-writer-calls.csv)
columns. The `prior` build used the reload policy above. The
`combined` build joins the queue before wide claims and reuses matching
cached completions on reload. For the prior behavior, use `turn.join(self, 0)`
in the wide branch, wait for the admission delay after joining, and
omit `reuse_completions` when refreshing a page. For the queue-only
pilot, omit just the completion reuse.

The [idle comparison](results.md#checking-for-an-idle-queue) uses
`ticket` for the previous combined build and `probe` for the current
writer. To reproduce the ticket policy, skip the idle check in
[`join_wide`](../src/writer/once/turn.rs) and always call `wait` for
the first admission attempt on a wide `MultiWriter` batch.

The main comparisons ran the builds back to back at each writer count. The
four pairs used writer counts in the orders 1/2/4, 4/2/1, 2/4/1 and
1/4/2. The baseline ran first in pairs 1 and 4.

The [repeat trials](idle-repeat-writers.csv) and [call samples](idle-repeat-writer-calls.csv)
use independent run numbers. They repeat the four pairs at two writers,
with a solo pair before the first and a four-writer pair after the
second. The solo pair ran the probe first. The four-writer pair ran the
ticket build first. A documentation build overlapped the first solo
probe run, so we added two solo pairs on a fresh local RustFS instance
after the build finished. The ticket build ran first in the second
solo pair and last in the third.

The extra columns count manifest GETs, LISTs, ticket PUTs and ticket
HEADs during the append loop.
Manifest GETs include post-claim checks after a page reload.

To isolate the cost of stale pages, run the [alternating writer test](../tests/s3/scale.rs).
Two `Latency` handles take turns appending eight batches in total. Each
batch has 128 consecutive decimal keys with a single byte of value 23.
The next append starts after acknowledgement, so no other writer can
take its slot. The meter includes failed conditional PUTs and counts
all bytes submitted. The test measures stored bytes under `idempotency/`
before and after compaction and checks all 1,024 positions on a fresh handle.

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact scale::alternating_writer_completion_costs
```

#### Profiling two writers

Set `S3WAL_WIDE_PROFILE=1` to collect HTTP timings from the append loop.
The test prints one `wide_http` line per completed attempt after verification.
Each line gives the operation, Tokio task and times from dispatch to
response headers or a transport error, in microseconds on the trial clock.

```sh
S3WAL_WIDE_PROFILE=1 S3WAL_WIDE_WRITERS=2 S3WAL_WIDE_BATCHES=12 S3WAL_BENCH_RTT_MS=0 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --test-threads=1 --exact continuous::wide::keyed_batch_writers \
  > wide.log 2>&1
python3 benchmarks/wide_profile.py wide.log
```

The [summarizer](wide_profile.py) expects one successful run with a
single publication and shared completion per batch. It rejects missing
request samples and overlapping publication turns. It splits elapsed
time into six intervals, summed across the run.

| Column | Interval |
| --- | --- |
| `start_us` | Trial start to the first admitted manifest GET |
| `tail_us` | Admitted manifest GET to the first claim page request |
| `pages_us` | First page request through the last page response, including gaps and retries |
| `publish_us` | Last page response through the manifest PUT response, including any tail recheck |
| `delete_us` | Ticket deletion overlapping the interval from publication to the next admitted GET or final acknowledgement |
| `gap_us` | Remainder of that interval, including the final drain |

An admitted GET supplies the publisher used for claiming. A manifest
GET before ticket creation, or a batch without a ticket, counts as an
idle check in `probes`. The `heads_in_pages` column counts ticket HEADs
started during the page interval. Their duration already overlaps the
other writer's work.

The [two-writer trials](idle-two-writers.csv) use the ticket and probe
builds above. Match rows by `mode` and `pair`. In sequential mode the
ticket build ran first in pairs 1, 4, 6 and 7. In concurrent mode both
processes launched together against separate prefixes on one server,
with the ticket process launched first in pairs 1 and 4. Each mode
started a fresh server. Each process measured its own elapsed time.

#### Claim page refresh

The [refresh trials](claim-refresh.csv) use the same profiled command
with one, two or four writers. The `direct` control used the idle check
and attempted the claim before refreshing a stale page. To repeat that
policy, set `refresh_primary` to `false` in the
[batch writer](../src/writer/once/batch.rs). The `refresh` build used
a 64-record threshold. Both builds still validate cached key collisions.

Run both builds back to back with writer counts 1, 2, 4, 2, 2, 4, 2, 1
on one local server. Run the control first at steps 1, 2, 6 and 7.
Match rows by `writers` and `pair`. The table uses the [repeat trial](idle-repeat-writers.csv)
columns plus `page_gets` and `missing_heads`. We counted completed
`page_get` samples for these trials. The benchmark now also prints
`page_gets` without profiling. Subtract completed `ticket_head` samples
from `ticket_heads` for the number of HEAD attempts without a timing.

#### Mixed batch sizes

Set `S3WAL_WIDE_WIDTHS` instead of `S3WAL_WIDE_BATCHES`. Each positive
integer gives one batch's key count. The list length must be a multiple
of the writer count. Keys start at the sum of all preceding widths.
Each `wide_call` includes the width and the first returned log offset.

```sh
S3WAL_WIDE_WRITERS=2 S3WAL_WIDE_PROFILE=1 S3WAL_BENCH_RTT_MS=0 \
  S3WAL_WIDE_WIDTHS=32,32,128,128,48,48,64,64,63,63,96,96 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --test-threads=1 --exact continuous::wide::keyed_batch_writers
```

In the [mixed trials](claim-mixed.csv) each of two writers submitted
the same sequence. Duplicate **each** number in the middle column for
the command above. Both writers started together and submitted the
next call after acknowledgement. All keys and timings were synthetic.

| Schedule | Widths per writer | Thresholds in run order |
| ---: | --- | --- |
| 1 | 32, 128, 48, 64, 63, 96 | off, 32, 48, 64, 96 |
| 2 | 96, 63, 64, 48, 128, 32 | 96, 64, 48, 32, off |
| 3 | 64, 32, 96, 48, 63, 128 | 48, 96, off, 64, 32 |
| 4 | 24, 56, 40, 80, 47, 48 | 32, 48, 64 |
| 5 | 48, 47, 80, 40, 56, 24 | 64, 48, 32 |
| 6 | 1, 16, 32, 48, 63, 64, 128, 3 | 48, 64, 32 |

Change `REFRESH_AFTER_RECORDS` in the [batch writer](../src/writer/once/batch.rs)
to repeat a threshold. We used the original 64-record build and a local
comparison build that varied this one number, using 4,097 for off.
Schedules 1 to 3 shared one RustFS server and 4 to 6 shared a second.
Each run used a fresh prefix. The HTTP totals include any extra polls.

#### Wide batch ticket deletion

Use the [profile command](#profiling-two-writers) with eight 128-key
batches. Set `S3WAL_WIDE_SINGLE_DELETE=1` to disable bulk deletion on
the test clients. The [four pairs](wide-delete.csv) used one server,
with DeleteObjects first in pairs 1 and 4. Sum the durations of the
`ticket_delete_objects` or `ticket_delete` samples for `delete_http_us`.
The space-separated values in `delete_samples_us` give the individual
attempt durations in dispatch order.
The phase columns come from `wide_profile.py`.

For the [two filesystem traces](wide-delete-sync.csv), set the batch
count to six and run once per API on fresh disk-backed servers with
the [path tracing settings](#ticket-deletion-on-rustfs). Analyze each
log with `python3 -B benchmarks/ticket_sync.py wide.log "$run/trace"`.
The analyzer checks the ticket transaction sequence for both workloads.

### Stale writer retries

Run the [archived batch retry test](../tests/s3/costs.rs) on a fresh
disk-backed bucket to reproduce the [retry measurements](results.md#stale-writer-retries).

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --nocapture --test-threads=1 --exact costs::archived_batch_retry_cost_scales_with_claim_pages \
  costs::fresh_batch_manifest_requests
```

One client opens before a peer appends and compacts 128 synthetic
one-byte records. Another opens after compaction. Both retry the same
batch. The first workload uses decimal keys 0 through 127. The second
takes the first 128 decimal keys whose SHA-256 digests start with six
zero bits, placing all claims on one page. The timer covers only
`append_keyed`. The counters cover logical claim page requests, including
failed conditional PUTs, and their submitted body bytes. The comparison
also counts manifest GETs and times fresh appends on separate logs
for 16 and 128 keys. The [first comparison](results.md#checking-the-archive-before-claiming)
used one batch on each empty log. The [follow-up](results.md#manifest-reads-for-new-batches)
adds a second batch on the same writer. Each batch uses new decimal
keys, starting at zero for the first batch and at the batch width for
the second. This exercises conditional creation and cached page updates.

### Fresh appends with simulated latency

Run the [latency comparison](results.md#fresh-appends-with-simulated-latency)
on a disk-backed temporary directory. This example measures the current
writer once at each delay.

```sh
cargo test --locked --features test-support --test s3 --no-run
bash benchmarks/rustfs.sh bash -ec '
  for ms in 0 5 30; do
    S3WAL_BENCH_RTT_MS=$ms cargo test --locked --features test-support \
      --test s3 -- --nocapture --exact costs::fresh_batch_manifest_requests
  done'
```

The [HTTP client](../tests/s3/requests.rs) adds half the requested delay
before and half after each HTTP attempt. Concurrent requests can overlap.
The test enables delay after opening the writer. Each line reports the
batch number (zero for the first append), total HTTP attempts, logical
manifest GETs and two times in microseconds. `us` covers the entire
`append_keyed` call. `manifest_us` sums the time spent awaiting the
manifest GET responses, including the injected delay and excluding any
subsequent body reads. It is already part of `us`.

To compare with `834bbeb`, use the same `tests/s3/costs.rs` and
`tests/s3/meter.rs` in that checkout. Change the expected manifest
GET count for 128 keys to two in the baseline test. Use separate build
directories and run both test executables against the same RustFS server.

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

## Shared pages under contention

The [writer soak](../docs/testing.md#soak-independent-writers) uses
three-key batches with one shared key per round. Each writer retries
one member, then starts the next batch without a pause. The input
sequence and timing are synthetic.

```sh
cargo test --locked --features test-support --test s3 --no-run
TMPDIR=/dev/shm S3WAL_SOAK_SECONDS=20 S3WAL_BENCH_RTT_MS=5 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support \
  --test s3 -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak
```

Each group runs on a separate log. The writer window covers simultaneous
appends with 5 ms added to every HTTP attempt. Count completed batches
and per-writer gaps inside that window. Count requests and distinct keys
through the last acknowledgement and shutdown. Opening, replay, collection
and the final retry audit are outside those counters.

Use the `soak_pages` line to distinguish HEAD requests for admission
tickets from rejected page PUTs. A 412 can arise from a competing update
or a create on an occupied page. A 304 validates the cached page without
returning a body. The byte count covers successful page downloads only.

For the [ticket expiry experiment](results.md#ticket-expiry), run the
[stranded ticket test](../docs/testing.md#soak-independent-writers)
with a disk-backed temporary directory. Compare `stale_deletes` for the
one planted ticket with `ticket_timeouts` for all tickets. The former
counts HTTP attempts, the latter counts decisions by writers. Client
retries can make these differ even with a single stalled ticket.
For a run with ordinary traffic, unset `S3WAL_SOAK_STALE_DELETE_MS`
and set `S3WAL_SOAK_SECONDS=30`.

To reproduce the [stalled ticket read](results.md#stalled-ticket-reads),
delay just the first admission HEAD across the 32 writers. Check
`soak_head` for cancellation and `soak_admission` for the longest wait.

```sh
TMPDIR=/dev/shm S3WAL_SOAK_HEAD_DELAY_MS=8000 S3WAL_SOAK_WRITERS=32 \
  S3WAL_SOAK_SECONDS=25 S3WAL_BENCH_RTT_MS=5 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support \
  --test s3 -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak
```

For the ordinary disk run, omit `S3WAL_SOAK_HEAD_DELAY_MS` and set
`TMPDIR` to a disk-backed directory.

## Writer request timings

Run the [operation profile](results.md#writer-request-timings) on a
quiet Linux host. Use a disk-backed temporary directory and two physical
cores including their hardware threads. Build once before measuring.

```sh
cargo test --locked --features test-support --test s3 --no-run
for single in 0 1 1 0; do
  TMPDIR=/tmp S3WAL_SOAK_PROFILE=1 S3WAL_SOAK_SINGLE_DELETE=$single \
    S3WAL_SOAK_SECONDS=25 S3WAL_SOAK_WRITERS=32 S3WAL_BENCH_RTT_MS=5 \
    taskset --cpu-list 0-3 bash benchmarks/rustfs.sh \
    cargo test --locked --features test-support --test s3 \
    -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak || exit 1
done
```

Adjust the CPU list and temporary directory for the machine. Compare
the [timing fields](../docs/testing.md#soak-independent-writers)
for `ticket_delete_objects` and `ticket_delete` alongside `page_update`,
`ticket_put` and `ticket_list`. The two delete modes use the same
writer and ticket rules. Each run starts a fresh server and bucket.

### Ticket deletion on RustFS

To reproduce the [filesystem trace](results.md#ticket-deletion-on-rustfs)
use the local Linux RustFS 1.0.6 launcher with `strace` installed. Run
one writer group per log. Each invocation needs a fresh trace directory.

```sh
cargo test --locked --features test-support --test s3 --no-run
run=$(mktemp -d)
TMPDIR=/tmp S3WAL_RUSTFS_SYNC_TRACE="$run/trace" S3WAL_RUSTFS_SYNC_PATHS=1 \
  S3WAL_SOAK_PROFILE=1 S3WAL_SOAK_SINGLE_DELETE=0 S3WAL_SOAK_WRITERS=8 \
  S3WAL_SOAK_SECONDS=8 S3WAL_BENCH_RTT_MS=5 \
  taskset --cpu-list 0-3 bash benchmarks/rustfs.sh \
  cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak \
  >"$run/soak.log" 2>&1 && python3 -B benchmarks/ticket_sync.py "$run/soak.log" "$run/trace"
```

Set `S3WAL_SOAK_SINGLE_DELETE=1` for DELETE. To compare against
memory-backed storage, set `TMPDIR=/dev/shm`. The analyzer expects
one successful creation per ticket, no planted tickets and one
complete recovery sequence per creation. Keep raw traces local.
The CSV summary omits temporary paths and object names.

For the [writer comparison](results.md#releasing-a-writer-ticket),
omit the two trace settings and use the ordinary writer profile.
Set `S3WAL_SOAK_TICKET_DELETE_MS=200` for the slow delete control.
This injects a delay before dispatch, so the ticket remains visible
during the extra wait. See the [soak controls](../docs/testing.md#soak-independent-writers).

The [disk repeat](results.md#ticket-handoff-under-lighter-cpu-load) uses eight
writers, 15 seconds, 5 ms of added RTT and the default DeleteObjects
API. Leave both ticket delete delay settings unset. Build the client
once per writer design and run one binary at a time. For the current
writer the equivalent command after building is

```sh
TMPDIR=/tmp S3WAL_SOAK_PROFILE=1 S3WAL_SOAK_WRITERS=8 \
  S3WAL_SOAK_SECONDS=15 S3WAL_BENCH_RTT_MS=5 \
  taskset --cpu-list 0-3 bash benchmarks/rustfs.sh \
  cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak
```

For comparison, keep the same client build profile and storage
directory across trials. Use the same order as the CSV. Start a fresh
server and bucket per trial. Count requests and batches through
drain and record the time to close all writers.

### Ticket cleanup comparison

The [release modes](../docs/testing.md#ticket-release-experiments)
share one test binary. The [cleanup](results.md#recovering-and-batching-ticket-releases),
[manifest](results.md#releasing-tickets-through-the-manifest) and
[polling](results.md#isolating-the-manifest-hint) comparisons rotate
the order so each mode runs once in each position. The
[longer comparison](results.md#ticket-polling-at-30-ms) runs each mode
twice and reverses the order on the second pass. On Linux,
choose four logical CPUs on two physical cores and a disk-backed
temporary directory. Leave the other soak controls unset. Select the
comparison by setting `comparison` to `cleanup`, `manifest`, `polling` or
`long`.

```sh
set -euo pipefail
binary=$(cargo test --locked --features test-support --test s3 --no-run \
  --message-format=json-render-diagnostics | python3 -c '
import json, sys
print(next(m["executable"] for m in map(json.loads, sys.stdin)
           if m.get("executable") and m["target"]["name"] == "s3"))')
logs=$(mktemp -d)
echo "$logs"
comparison=cleanup
seconds=15
rtt=5
case "$comparison" in
  cleanup) modes=(current marker drain batch  marker batch current drain
                  batch drain marker current  drain current batch marker) ;;
  manifest) modes=(current marker manifest  marker manifest current
                   manifest current marker) ;;
  polling) modes=(background manifest paced  manifest paced background
                  paced background manifest) ;;
  long) modes=(background manifest paced  paced manifest background)
        seconds=60
        rtt=30 ;;
  *) exit 2 ;;
esac
i=0
for mode in "${modes[@]}"; do
  i=$((i + 1))
  sleep 3
  TMPDIR=/tmp S3WAL_SOAK_RELEASE="$mode" S3WAL_SOAK_PROFILE=1 \
    S3WAL_SOAK_WRITERS=8 S3WAL_SOAK_SECONDS="$seconds" S3WAL_BENCH_RTT_MS="$rtt" \
    nice -n 10 taskset --cpu-list 0-3 bash benchmarks/rustfs.sh "$binary" \
    --ignored --nocapture --exact continuous::soak::keyed_writer_soak \
    >"$logs/policy$i.log" 2>&1
done
```

Compare `soak_admission waits` with `ticket_put` and
`ticket_delete_objects` attempts. One DeleteObjects request can remove
multiple tickets. Include the last sweep in HTTP totals and drain
time. `soak_release swept` counts tickets collected in that sweep.
For both hint modes, sum the per-writer `soak_hint` counters and compare
`probes` and `hits` with `manifest_head` and `ticket_head` attempts.
The final sweep checks the manifest once more. Compare `background`
with `paced` to hold the 2 ms pause between HEADs constant. Compare
`manifest` with `paced` to measure the cost of checking the ticket
after every missed hint. Count both kinds of HEAD per ticket, since
reducing one can increase the other.

For a separate expiry check, add `S3WAL_SOAK_STALE_DELETE_MS=0` to one
`paced` run with a four-second submission window. The planted ticket
has no matching hint. Check `stale_deletes` and `ticket_timeouts` and
leave this run out of the comparison.

To combine expiry with slow deletion at 30 ms, use the same test binary
for one separate run. This seeds a stranded ticket and adds 200 ms
before every ticket deletion, including expiry. Keep this run separate
from the six timed comparisons. The [controlled races](../docs/testing.md#ticket-release-experiments)
also force a second publication to clear or replace the release hint.

```sh
TMPDIR=/tmp S3WAL_SOAK_RELEASE=paced S3WAL_SOAK_PROFILE=1 \
  S3WAL_SOAK_WRITERS=8 S3WAL_SOAK_SECONDS=15 S3WAL_BENCH_RTT_MS=30 \
  S3WAL_SOAK_STALE_DELETE_MS=0 S3WAL_SOAK_TICKET_DELETE_MS=200 \
  nice -n 10 taskset --cpu-list 0-3 bash benchmarks/rustfs.sh "$binary" \
  --ignored --nocapture --exact continuous::soak::keyed_writer_soak
```

### Tracing ticket expiry

Use the test binary from the [cleanup comparison](#ticket-cleanup-comparison).
Keep the other soak variables unset. Each invocation starts a fresh
local RustFS bucket. Use 60 seconds to repeat the original workload
or 12 seconds to focus on startup. To reproduce the high-latency
experiment, set `S3WAL_SOAK_SECONDS=15` and `S3WAL_BENCH_RTT_MS=300`.
The timing of each expiry depends on scheduling and storage latency.

```sh
log=$(mktemp)
TMPDIR=/tmp S3WAL_SOAK_RELEASE=manifest S3WAL_SOAK_TICKET_TRACE=1 \
  S3WAL_SOAK_PROFILE=1 S3WAL_SOAK_WRITERS=8 S3WAL_SOAK_SECONDS=60 \
  S3WAL_BENCH_RTT_MS=30 nice -n 10 taskset --cpu-list 0-3 \
  bash benchmarks/rustfs.sh "$binary" --ignored --nocapture --exact \
  continuous::soak::keyed_writer_soak >"$log" 2>&1
grep -E '^soak_(expiry |admission |writers=)' "$log"
```

For a positive control add `S3WAL_SOAK_STALE_DELETE_MS=0` and use
a five-second window. The planted ticket should have phase `untracked`.
The [live-owner test](../tests/s3/continuous/soak/markers/trace.rs)
instead pauses an active writer before fragment creation. Run it with
`bash benchmarks/rustfs.sh "$binary" continuous::soak::markers::trace`.

For a recorded expiry, use its ticket number to find the owner's
events and the waiter's LISTs. For example, to inspect ticket 1, run

```sh
grep '^soak_ticket ' "$log" | grep -E ' (ticket|head)=1 '
```

Read the [trace fields](../docs/testing.md#ticket-release-experiments)
before interpreting the times. The wall time between two events can
include backoff or overlapping operations.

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
