# Testing s3wal

Run the in-memory suite and local HTTP tests from the repository root.

```sh
cargo test --locked
```

The checkout enables `test-support` for tests and benchmarks through a
development dependency. Applications only need the default features.
In the packaged crate, add `--features test-support` to enable the S3
integration suite and the `wal` benchmark. CI tests both the checkout
and the packaged crate, including all crash tests on RustFS 1.0.6.

## Check the public API and storage costs

```sh
cargo test --locked --test client
cargo test --locked --test simulation -- close_drains cancelled_key_reconciles
cargo test --locked --features test-support --test s3 costs:: -- --nocapture
```

These tests run in ordinary CI. The client tests replace a cursor between
GC preparation and publication, then reopen the log and verify the retained
records. Repeated open, append, collect, compact and close cycles check
that live Tokio tasks and store references return to baseline.

Across all three profiles, the simulator cancels calls immediately before
and after each storage write. Close must drain an admitted ordinary append
before any writer reopens the log. A cancelled keyed append must resolve
to one position even after reopening, collecting the contested slot and
compacting receipts.

The [cost tests](../tests/s3/costs.rs) count logical object store calls
and submitted body bytes. HTTP retries and elapsed time are excluded.

| Operation | Budget |
| --- | --- |
| `writer.reader()` | No store calls |
| `reader.info()` | One manifest GET |
| Uncontended ordinary append before snapshot rollover | Two PUTs, one fragment and one manifest, zero receipt bytes |
| v6 fragment and manifest compared with v5 | Same fragment size, zero extra bytes for ordinary appends, eight extra manifest bytes per keyed fragment |
| Completed retry on the original writer or after reopening a compacted archive | Zero PUTs |
| Reopened writer with live receipts after GC | At most four rejected claim creates for the four test keys, zero successful PUTs |
| GC with a named cursor | Zero LISTs |

`public_api_request_budgets` appends 16 B, 1 KiB, 64 KiB and 1 MiB in that
order on each fresh log. With writer ID `writer`, the fragment may add
up to 52 bytes and the first manifest may use up to 156 bytes. Each
additional fragment raises the manifest budget by 48 bytes. Compare the
fragment and manifest columns separately as the tail grows.

## Check storage compatibility

```sh
cargo test --locked --test storage_format
cargo test --locked --lib frozen
```

The integration tests restore a [frozen v5 log](../tests/fixtures/README.md)
and exercise replay, retry recovery, appends, collection and reopening.
They also restore a [packed receipt archive](../tests/fixtures/README.md#frozen-receipt-archives)
after collection and retry single records and an atomic batch before
and after another compaction. A [shared receipt](../tests/fixtures/README.md#frozen-shared-receipt)
with no retained fragment covers recovery before and after retirement.
The tests compare the encoded fragment, shared receipt and both binary roots byte for
byte with the captures. They also corrupt copies of the objects. Some
cases recompute the CRC32 to exercise the layout checks after decoding.

## Check the recovery model

The [recovery specification](recovery.md#bounded-model) covers a single
key and a pair of independently retryable keys. Each model enumerates its
reachable states. Seven negative controls require counterexamples when
individual checks are disabled in the models.

```sh
cargo test --locked --test recovery_model -- --nocapture
cargo test --locked --test s3 receipt_gc::
```

The second command exercises the real writer, including partial moves,
stale member indices and compaction during receipt completion. It uses
the in-memory store by default. Prefix it with `bash benchmarks/rustfs.sh`
to exercise the same cases against RustFS.

## Stress overlapping batches and maintenance

The [randomized test](../tests/s3/randomized.rs) runs eight seeds by
default. To run a longer check or repeat one workload, use

```sh
S3WAL_SEEDS=256 cargo test --locked --test s3 randomized:: -- --nocapture
S3WAL_SEED=42 cargo test --locked --test s3 randomized:: -- --nocapture
```

Each seed runs five rounds on a fresh in-memory store. Three to five
writers use `Latency`, `Throughput`, `MultiWriter` or a mix. They submit
overlapping keyed batches while two compactors, archive
cleanup and garbage collection run. The test delays GETs and PUTs, fails
some PUTs before sending them, loses successful replies and cancels calls.
It prints the seed before each workload and total fault counts at the end.
The seed selects the workload. Exact request timing can vary.

A reference log checks each acknowledgement against replay before a
writer can recover an orphan or retry a key. Replay must end at the next
position reported by `reader.info()`. After reopening, the test
retries every key, checks that positions and payloads still agree, and
scrubs the retained log. Collection only retires fully retried rounds.
After final compaction and cleanup, one batch retries all keys in reverse
order, including keys whose records were collected.

## Reproduce a simulated failure

```sh
cargo test --locked --test simulation
S3WAL_SEED=1 cargo test --locked --test simulation seeded_recovery -- --nocapture
```

For broader coverage, run the following checks separately.

```sh
S3WAL_SEEDS=512 cargo test --locked --test simulation seeded_recovery
PROPTEST_CASES=16384 cargo test --locked --lib durable_decoders
cargo test --locked --test profiles resource_plateau -- --ignored --nocapture
```

The decoder test mutates the frozen fragment, receipt, snapshot and
manifest fixtures, recomputing CRCs to reach the inner parsers. The
residency sample opens 2,048 idle in-memory logs, closes them and samples
Linux process RSS and live Tokio tasks while ingesting and collecting
128 MiB. Run it alone.

The default run exercises 16 seeds. Each seed pauses a writer before and
after each of four writes, covering the key claim, fragment upload,
manifest publication and receipt completion. A second writer intervenes
while the first request is paused. The seed controls which key it uses,
whether the first request resumes, times out or is cancelled, and when
to collect records and compact receipts. After each restart, the test compares positions and
retained records with a reference log. Failures print the seed.

A separate test covers both batch APIs at the same four writes, before
and after storage, with cancellation, timeout and normal completion.
These 48 cases include a competing retry of a record whose bytes match
another record in the batch. Another test overlaps two groups of 20 keys
and checks every position after reopening.

Mixed batches also exercise 18 interruptions during index correction,
upload and publication. A separate race holds an individual retry's
receipt read until the batch has changed that record's index and
published the fragment.

The suite also checks request counts for new, recent and reopened keys,
recovery with stale manifests, and retries after a key leaves the local
history. The simulation controls request ordering in memory. The RustFS tests
below cover process and server failure.

## Race keyed retries against garbage collection

```sh
cargo test --locked --test s3 receipt_gc::
bash benchmarks/rustfs.sh cargo test --locked --test s3 receipt_gc::
```

These tests pause a retry while it reads a receipt, snapshot or fragment.
A second writer can complete or move the claim before collection. The
tests check the original retry and a fresh writer against the retained
records. They also verify that damage to a live object still surfaces.

Other cases pause a snapshot PUT while a second writer tries to create
the same object. They check that the second writer can take over after
a failure or cancellation, and that deleting a snapshot allows a fresh
upload. Separate clients and prefixes proceed independently.

## Keep writers and collection running together

```sh
cargo test --locked --test s3 continuous_keyed -- --test-threads=1 --nocapture
S3WAL_STRESS_ROUNDS=64 bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed -- --test-threads=1 --nocapture
```

Four `MultiWriter` handles compete for one shared key, add two private
keys each and retry one record individually in every round. The default
snapshot test and `continuous_keyed_writes_with_collection` share one
object store client. `continuous_keyed_independent_clients` opens a
separate RustFS client per writer and another for collection and replay.
In memory, separate wrappers share one backing store.

The [wide batch test](../benchmarks/README.md#wide-batches-with-competing-writers)
records each writer's start and acknowledgement times for fixed or
[mixed batch sizes](../benchmarks/README.md#mixed-batch-sizes) and
checks all positions after compaction. Its optional
[HTTP profile](../benchmarks/README.md#profiling-two-writers) measures
claim page work and ticket release on the same clock. The admission
tests in [receipt_gc.rs](../tests/s3/receipt_gc.rs) hold a fresh
`MultiWriter` behind a ticket before its first 17-key claim and check
that a 16-key batch on an idle writer skips the queue.
The [idle queue tests](../tests/s3/receipt_gc/idle.rs) force the LIST
and manifest GET to overlap, advance the tail without a ticket, fail a
LIST and introduce a competing writer on either side of the check.
They count ticket PUTs and verify both positions after a displaced
batch moves and its receipts are compacted.
The [claim refresh tests](../tests/s3/receipt_gc/refresh.rs) put one
key on each primary, force a queue handoff and count page requests
after predecessors with 47 and 48 records.
They also compact after the waiter's tail read and before it reads
the emptied pages, then verify the original positions on retry.

`continuous_keyed_unpaced` uses the same independent clients but lets
each producer finish all its rounds without waiting for the others.
Replay and collection run once at the end. Use this control to see
whether a fast writer pulls ahead when the collector stops pacing it.

All cases except the default snapshot test set both rollover thresholds
to two. Run them sequentially so each has the server to itself. Each
runs six rounds by default. Set `S3WAL_STRESS_ROUNDS` to three or more
to change the duration.

A reader compares replay with acknowledged positions and advances its
cursor only through records all writers have progressed past. The
collector retires that prefix while producers continue. Once all
fragments are gone, a fresh writer retries every key and checks that
the original positions survive without changing the manifest.

To simulate network delay, set `S3WAL_BENCH_RTT_MS` with an S3 endpoint.
For example, run the [independent client comparison](../benchmarks/results.md#network-delay-during-collection)
with 30 ms added to each HTTP attempt.

```sh
S3WAL_STRESS_ROUNDS=12 S3WAL_BENCH_RTT_MS=30 \
  bash benchmarks/rustfs.sh cargo test --locked --test s3 continuous_keyed_independent_clients -- --nocapture
```

The timed loop starts when the writers are released and ends after the
writers close and collection finishes. It excludes setup and the final
audit. `http` counts all HTTP attempts in this interval, including retries.
`added_ms` is the mean measured delay per attempt. `keys_per_s` counts
distinct keys, including each shared key once. Batch p50 and p95 measure
one three-key append through any contention retries. The separate
single-key retry and time waiting for the collector are outside that
batch sample but count toward the loop time.

Each writer reports its total time inside those batches (`active_ms`),
its longest batch (`max_ms`) and caller retries. `max_peer_batches` counts
the most batches that other writers finished during any one of this
writer's batches, including retries. The longest wait and the highest
peer count can occur on different batches. Compare writers within a run
because host load and collection pacing can change between runs.

The [upload counts](../benchmarks/results.md#competing-snapshot-uploads)
cover the whole run, including setup and audit. Subtract
`snapshot_creates` from `snapshot_puts` to count unsuccessful attempts.
The other counters track total PUTs, manifest PUTs, manifest conflicts
and total GET and HEAD requests across all clients.

The [collection profile](../benchmarks/results.md#collection-contention)
separates successful calls from calls the workload retries. It counts
manifest refreshes, conditional write conflicts, failed plan
preconditions, saved plans resumed or discarded, and snapshot GET and
PUT attempts during planning. The `rebases` counter records how often
GC adopted a newer tail before reserving retention. A rejected
conditional write followed by a successful retry counts as one
manifest conflict in the successful call. A call that loses both
attempts contributes two conflicts to the retry group.
Phase times are totals across calls in
each group. The object deletion and plan reset times are included in
the delete phase. Timings exclude opening the collector, cursor updates
and recovery outside the three phases.

## Exercise online compaction

```sh
cargo test --locked --test simulation -- compaction sweep
cargo test --locked --lib writer::once::archive
cargo test --locked --test s3 receipt_retirement
bash benchmarks/rustfs.sh cargo test --locked --test s3 shared_receipt_pages
bash benchmarks/rustfs.sh cargo test --locked --test s3 receipt_gc::groups -- --test-threads=1
bash benchmarks/rustfs.sh cargo test --locked --test s3 receipt_compactor_crash -- --ignored
bash benchmarks/rustfs.sh cargo test --locked --test s3 two_compactors
cargo test --locked --test metrics
```

The retirement tests pause concurrent updates, cancel compaction and
inject a failure after a partial update. They verify the original
positions on retry. The request count test writes two batches of 513
keys with one claim per page and one completion per batch. Both
compactions delete their batch receipt. The second also deletes obsolete
archive objects. The [batch benchmark](../benchmarks/README.md#batch-completion-costs)
measures requests and storage before and after compaction.

The [batch tests](../tests/s3/receipt_gc/groups.rs) interrupt publication
and retirement, race two compactors, and overlap a new batch with a
compactor publishing the previous one. They check retries after
collection, including a retry paused while the fragment disappears.
One test interrupts four 32-key batches before their receipts are stored.
It pauses GC during repair while two writers finish an old claim and
append 64 records. It verifies that GC encounters a stale page update,
that the new records survive collection and that all 192 keys return
their original positions after the remaining records are collected.

The claim page reload tests distinguish three cases.
Retiring unrelated keys permits a shared receipt after the manifest
check. Archiving the proposed keys returns their original positions.
Losing the slot forces the moved batch to complete on its pages.
Another test forces a stale page update that adds a neighbor while
shortening two previously completed members. It checks the stored rows
and reopens after compaction to verify all positions.

The archive tests abandon a range merge before publication, rotate the
root during cleanup and finish the merge with idle compaction calls.
They also check conflicting retries and new groups arriving during a
merge. Packed page tests compare every split with an ordered map,
including batch tags and overlapping entries. Directory tests reject
invalid routing links and filter tags, count GETs after a branch changes
and check that a corrupt candidate page still fails verification.
The [million-key benchmark](../benchmarks/README.md#distributed-receipt-updates)
measures peak and total I/O through the last pending range. Use the
[Linux profile](../benchmarks/README.md#compaction-cpu-and-allocations)
to separate CPU time and allocation volume from storage latency.

The simulations delay a conditional claim across two generations and
collection, then race two manifest updates. They exercise both publication
orders for cleanup and compaction and lose acknowledgements on both sides
of the cleanup commit. The crash test kills a compactor at each durable
transition and checks that cleanup preserves every key while returning
the archive to one page and one root. The RustFS race keeps a stale
writer open while another writer, two compactors and GC run. The tracing
test checks measurement names and excludes application keys and prefixes.

## Soak independent writers

Use the [timed soak](../benchmarks/results.md#sustained-keyed-writers)
to check whether a writer stalls while peers keep appending. It runs
8, 16 and 32 independent `MultiWriter` clients in sequence, each group
on a fresh log. Set `S3WAL_SOAK_SECONDS` to the duration per group.
The default is one second for the smoke test in CI. To repeat a single
group set `S3WAL_SOAK_WRITERS` to 8, 16 or 32.

```sh
S3WAL_SOAK_SECONDS=120 S3WAL_BENCH_RTT_MS=5 \
  bash benchmarks/rustfs.sh cargo test --locked --test s3 keyed_writer_soak -- --ignored --nocapture
```

All writers start together. Each batch contains one shared key for the
writer's current round and two private keys. Writers retry contention
with the same keys, retry one member individually, then immediately
start another batch until the common deadline.

- `completed` counts batches acknowledged by the deadline. `gap_ms` is the
  longest interval without a completion inside the window, including
  the start and end. `gap_start_ms` gives the start of the first such
  gap relative to the common start. A writer with no completions gets
  the full window.
- `drained` counts batches that finished late. `wait_ms` and `peers`
  give the longest batch and most peer completions during one batch,
  including late finishes. `retries` counts caller retries on contention.
- `http` covers writes, reads, retries and writer shutdown through the
  drain. `soak_requests` splits this total into GET, LIST, deletes and
  other requests (including PUT and HEAD).
- `soak_pages` counts claim page GETs and PUTs within that total.
  `unchanged` counts GETs returning 304. `bytes` sums reported
  Content-Length values for page GETs returning 200. `conflicts` counts
  page PUTs returning 412, including attempts to create existing pages.
  `ticket_heads` counts HEAD requests on admission tickets. The HTTP
  profile reports manifest HEAD requests separately as `manifest_head`.
- `soak_latency` reports the sum and maximum of HTTP execution times
  in microseconds, from dispatch through the response headers or error.
  These exclude injected delays. `create_conflicts` counts the subset
  of rejected page PUTs that sent If-None-Match.
- `soak_admission` counts admission attempts and reports their combined
  and longest durations. `ticket_timeouts` counts attempts to clear an
  unchanged head. Multiple writers can observe the same ticket.
  `admission_timeouts` counts writers that exhausted their queue budget.
  `append_ms` sums batch latency, including caller retries. Times include
  the drain and overlap across writers.

The test removes the simulated delay before replaying the log,
collecting it and verifying every receipt from a fresh writer.

The watchdog allows another three minutes per group for setup, draining
and verification. Inspect the distribution even if all checks pass.

Set `S3WAL_SOAK_PROFILE=1` to [profile HTTP operations](../benchmarks/README.md#writer-request-timings)
on an S3 endpoint. The test stores one timing sample per completed
attempt in memory and prints a `soak_operation` line per operation after
the writers drain. Use short runs for profiling. The test checks the
attempt count, sum and maximum against the ordinary counters.

- `attempts` includes retries. `cancelled` counts attempts dropped before
  the HTTP client returned, including cancellation during a pre-dispatch
  delay. These attempts contribute no duration sample. `conflicts` counts
  HTTP 412 responses and `errors` counts transport failures.
- `total_us`, `p50_us`, `p95_us`, `p99_us` and `max_us` use the same
  timing boundaries as `soak_latency`. Percentiles use nearest ranks
  among completed attempts and read zero when none completed.
- `wait_us` measures how much of the longest admission wait had at least
  one request of this kind in flight across all writers. `own_us` limits
  that measurement to the waiting writer's task. Both measurements
  clip each completed request to the wait and count overlapping time
  once per kind. Different kinds can overlap. The wait ends when
  tracing observes the admission timer and includes simulated latency
  and polling sleeps that the HTTP timings exclude.

Set `S3WAL_SOAK_SINGLE_DELETE=1` to disable bulk deletion for the soak's
S3 clients. The default client can send DeleteObjects for one ticket
(`ticket_delete_objects`). The control sends DELETE (`ticket_delete`).
The setting applies to verification too, outside the measurements.

To stall the first admission HEAD in each group, set
`S3WAL_SOAK_HEAD_DELAY_MS` to the delay in milliseconds. The
[stalled read experiment](../benchmarks/results.md#stalled-ticket-reads)
uses 8,000 ms. The transport counts the attempt before sleeping.
`soak_head` reports `finished=0` if the writer cancelled the delay
before dispatch and `finished=1` if the sleep ran to completion.
The test fails if no ticket HEAD occurs. All ticket delay options
require an S3 endpoint.

Set `S3WAL_SOAK_TICKET_DELETE_MS` to delay every admission ticket
deletion before HTTP dispatch. This affects both delete APIs, including
expiry and retries. It delays visibility to other writers. The sleep
counts toward elapsed time and stays outside HTTP timing samples.
`soak_ticket_delete` reports the delay and number of attempts. Zero
counts without adding delay. The test requires at least one such
attempt when this option is set. Every soak checks that the admission
queue is empty after all writers close, before collecting the log.

To simulate a writer that abandoned its ticket, set
`S3WAL_SOAK_STALE_DELETE_MS`. This inserts one older ticket before the
writers start and delays each attempt to delete it by the given number
of milliseconds. Zero seeds the ticket without adding a delay. The
`stale_deletes` field counts HTTP attempts against that ticket, including
DeleteObjects requests. The run fails if no writer tries to remove it.

```sh
S3WAL_SOAK_WRITERS=32 S3WAL_SOAK_SECONDS=10 S3WAL_BENCH_RTT_MS=5 \
  S3WAL_SOAK_STALE_DELETE_MS=500 bash benchmarks/rustfs.sh \
  cargo test --locked --features test-support --test s3 \
  -- --ignored --nocapture --exact continuous::soak::keyed_writer_soak
```

For an overnight run, `bash benchmarks/soak.sh` repeats full audited rounds
for at least eight hours, using a fresh local RustFS server each round.
Pass a duration in seconds to shorten the run. The script always completes
the last round and stops on the first failure.

### Ticket release experiments

The keyed writer soak accepts `S3WAL_SOAK_RELEASE`. This variable only
affects the test clients. Omitting it or choosing `current` runs the
ordinary writer. The [test store](../tests/s3/continuous/soak/markers.rs)
supports three modes that replace each empty admission ticket with a
one-byte release marker using the ETag returned by creation. A missing
ETag or failed marker update falls back to ordinary deletion. Expiring
a different writer's ticket always uses the ordinary delete path.

| Mode | Cleanup after a successful marker PUT |
| --- | --- |
| `marker` | Start a background delete for this ticket. |
| `batch` | Adopt the trailing partial group of earlier markers from the last LIST. If this ticket completes a group of 16, start a bulk delete. |
| `drain` | Leave all markers for the final sweep. Use only in a bounded test. |

The [polling comparison](../benchmarks/results.md#isolating-the-manifest-hint)
uses three modes that leave tickets empty. All three schedule a background
delete when the owner releases its ticket, including on turns without a
manifest update.

| Mode | How the immediate successor checks its predecessor |
| --- | --- |
| `background` | Check the ticket itself. Writers neither publish nor read release hints. |
| `manifest` | Check the manifest first. After each miss, immediately check the ticket. |
| `paced` | Check the manifest up to three times, then check the ticket. Pause 2 ms between HEADs, matching the ordinary successor. |

Both hint modes attach the owner's 48-digit hex ticket ID to conditional
manifest updates as `x-amz-meta-s3wal-release`. The first successful update
can end its queue priority, even when publishing recovery work. An exact
match lets a peer skip only that ticket in its final queue LIST. All
fragment, receipt and manifest conditions still apply.

An unreadable manifest triggers an immediate ticket check. A missing
or replaced ID counts as a miss. Pacing can delay discovery of a physical
delete when the hint is gone. All probes share the original two-second
deadline for that predecessor. The restart sweep can collect only the
empty ticket named by the latest hint. Other stranded empty tickets
follow ordinary expiry.

Each `soak_hint` line counts one writer's successful updates carrying
an ID (`published`), manifest lookups while waiting (`probes`) and exact
matches (`hits`). The `visible` count records matches where the first
subsequent LIST still returned that ticket before filtering. This gives
a lower bound on releases observed before deletion without adding a HEAD.
The sweep's HEAD contributes to the HTTP profile outside the writer counters.

Set `S3WAL_SOAK_TICKET_TRACE=1` with `background`, `manifest` or `paced`
to [investigate an expiry](../benchmarks/README.md#tracing-ticket-expiry).
The test holds a timeline in memory and prints it after drain. Use short
runs. It records existing store operations without issuing extra requests.

- `soak_expiry` names the ticket, waiter and owner when the waiter
  attempts deletion. The owner's last known phase is `queued`, `at_front`,
  `published`, `released` or `deleted`. A planted ticket has no owner
  and appears as `untracked`. `front_ms` measures time since the owner's
  LIST first showed it at the front. The expiry deadline runs on the
  waiter's observations, which can start earlier.
- `soak_ticket` gives each ticket a number in key order for this run.
  `writer` identifies the client observing the event. A LIST row uses
  the writer's ticket, the first visible ticket (`head`) and the count
  of predecessors (`ahead`). Hint observations and expiry attempts
  use the predecessor's ticket. Other operations use the owner's ticket.
- `at_us` is relative to the common start. For completed store operations
  `elapsed_us` includes the injected RTT. `ok=0` includes expected outcomes
  such as missing keys and conditional write conflicts. Events with zero
  duration mark observations. For example, `expire` records the attempt
  and `ok=1` says nothing about the outcome of that delete. The owner's
  `delete` event records completion of background cleanup.
  Cancelled operations can lack a completion.
  A successful manifest PUT marks when the owner received the response.
  Another client can observe the change earlier.

Each writer waits for its previous cleanup before creating another
ticket and at shutdown. The experiment sweeps released tickets before
opening the writers and again after they all close. The final sweep,
its HTTP requests and outstanding deletes count toward the measured
time through drain. `soak_release` reports the mode and how many tickets
the final sweep removed. The empty queue assertion uses the underlying
store so any leftover ticket fails the test.

Run the [recovery checks](../benchmarks/results.md#recovering-and-batching-ticket-releases)
including a child process that exits after the conditional marker PUT
or the manifest update and before cleanup. For each case the parent starts
a fresh client, runs the sweep twice, retries the keys and verifies replay.

The same command runs two [delayed deletion tests](../tests/s3/continuous/soak/markers/races.rs).
Both pause a publisher's background delete while another writer commits.
They let the next writer miss three manifest probes and check the physical
ticket before continuing.

- An ordinary writer clears the hint. The test resumes deletion after
  the waiter confirms the ticket still exists.
- A queued writer replaces the hint with its own ID. The test holds the
  original delete until the waiter expires the old ticket and publishes.
  The duplicate delete must leave the new ticket intact.

Both cases check the underlying queue, retry the last three keys through
a fresh writer and verify the full replay. The 15-second timeout is a
test watchdog. The writer uses its ordinary two-second expiry deadline.

```sh
bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 \
  -- --include-ignored --test-threads=1 continuous::soak::markers
```

### Add sustained resource pressure

```sh
bash benchmarks/pressure.sh
```

This Linux runner requires `taskset` and two available CPUs. It confines
the clients and a disposable RustFS process to the same pair of logical
CPUs. Two more clients continuously fetch separate 256 KiB objects until
the 32 writers finish draining. The added RTT and writer HTTP counts
exclude the background clients. Each run reports their completed reads
and elapsed time in `soak_pressure`. Both 5 and 30 ms runs use the same
binary and a fresh bucket. Each defaults to 120 seconds. Set
`S3WAL_SOAK_SECONDS` to change that duration. To run five minutes at
each latency, use

```sh
S3WAL_SOAK_SECONDS=300 bash benchmarks/pressure.sh
```

## Compare writer revisions

Run **Compare writer performance** from GitHub Actions. Select the ref
to test and enter a trusted baseline commit or tag. The manual workflow
builds and runs both revisions on one fresh Ubuntu runner. Normal CI
runs only the comparison script's unit tests.

The [runner](../benchmarks/compare.py) supports the 0.1 and 0.2 APIs.
By default it compares a trusted baseline commit or tag with committed
HEAD. Use `--worktree` to compare against your local crate, including
new source files. For a quick compatibility check, run either command
from the repository root. These checks use Git, GNU tar, Cargo and
Python 3.10+ on Linux. They skip RustFS and timed trials.

```sh
python3 benchmarks/compare.py --check bench/writer-before-handoff
python3 benchmarks/compare.py --check --worktree HEAD
```

For measurements, use an idle host with coreutils, taskset, curl,
RustFS 1.0.6 and a writable `/dev/shm`. For example, to compare the
local redesign against the 0.1.0 release, run

```sh
python3 benchmarks/compare.py --worktree v0.1.0
```

Both sides use their own library and lockfile. The runner takes one copy
of the [pressure workload](../tests/s3/continuous/soak.rs) and RustFS
launcher from the checkout, including any local edits to those files.
It builds the workload as a temporary Cargo example using the package
version to select the [0.1](../benchmarks/compare/v01.rs) or
[0.2](../tests/s3/pressure_api.rs) imports and reader methods.
Both binaries must pass the same replay, collection and keyed retry audits.
The runner checks that Cargo rebuilt each library and driver, even when
both revisions have the same version. Only compare trusted code.

Each trial uses the 32-writer pressure workload and a fresh RustFS bucket
on tmpfs. For each of 5 and 30 ms of added RTT, the order is baseline,
HEAD, HEAD, baseline. Allow 16 minutes of timed work plus compilation,
setup, drain and audits. Use `S3WAL_SOAK_SECONDS=5` for a smoke test.
The runner ignores other inherited `S3WAL_SOAK_*` experiment settings.

The workflow saves a job summary and a `writer-comparison` artifact.
Local results go to a new `target/comparison-*` directory by default.
Keep `environment.json`, `runs.csv`, `summary.md` and the raw logs together.
The environment records both API versions and the SHA-256 digest of the
shared driver sources, selected bindings and launcher. Local candidates use
a `worktree-` digest of `Cargo.toml`, `Cargo.lock`, `README.md`, `src/` and
`benches/` in place of a commit ID. Save those changes to reproduce a run.
The summary reports the mean batch rate and the longest gap across both
trials for each revision and RTT. The logs include individual writers.

Two logical CPUs on different cores run the clients and server.
Affinity alone cannot reserve the cores. For each trial, the runner
subtracts child process CPU time from busy time on those CPUs, adds
busy time on their sibling threads and divides by the two CPUs' elapsed
capacity. The estimate includes setup and audit. It can exceed 100%
because work on sibling threads also counts against the two selected
CPUs. The CSV records each component in seconds. If any trial exceeds
10%, the comparison exits unsuccessfully and marks the results
inconclusive. Keep those logs and repeat on a quieter host. The check
cannot detect every source of interference, including thermal throttling
or contention for memory bandwidth.

## Run the S3 suite on RustFS

Put `rustfs` on PATH. The runner also needs Bash, Python 3 and curl with
`--aws-sigv4` support. This command includes the process and server crash tests and
discards the local bucket when it finishes.

```sh
bash benchmarks/rustfs.sh cargo test --locked --test s3 -- --include-ignored
```

Cargo skips the crash tests by default. The compaction test terminates a
child after each successful segment, index, manifest and deletion request,
before the client receives its response. A fresh writer verifies positions
before and after resuming maintenance.

The writer crash test uses a
shared bucket and stops a writer before and after fragment upload, after
manifest publication, and after acknowledgement. It also interrupts
orphan recovery on both sides of the conditional manifest write.

To run just the keyed writer crash test, use

```sh
bash benchmarks/rustfs.sh cargo test --locked --test s3 keyed_writer_process_crash -- --ignored --nocapture
```

The test stops a writer before its first PUT, after each successful PUT
but before the client sees the response, and after the API returns.
It covers single keys, atomic batches, groups with an existing key and
a pending claim whose slot was taken by an unrelated upload. Identical
payloads make a wrong key-to-position mapping visible in the assertions.

Before reopening, the parent checks the stored receipts, fragment and
manifest. Two fresh writers then race on the same conditional receipt
write. A third writer verifies retries, conflicts, replay and the next
append after another reopen.

Each server crash test starts a private loopback RustFS process with
temporary credentials and storage. These tests ignore `S3WAL_TEST_ENDPOINT`.

The single-writer test uses a TCP relay to interrupt fragment and
manifest PUTs halfway through the body or after RustFS accepts the write.
One outage lasts through the writer's readback,
which must report `Indeterminate`. The test restarts RustFS on the same
data directory and checks replay and the next append without resubmitting
the record. This exercises process failure while the host stays running.

The receipt test stops RustFS halfway through a receipt PUT and again in a
separate run after RustFS reports success but before the writer sees it.
It covers claims, changes to a batch member's index, moving a claim to a
new slot and completing a receipt. A partial write must leave the previous
bytes and ETag intact, or leave the key absent on creation. An accepted
write must survive byte for byte. Two writers then retry against the
restarted server and check the returned positions against replay.

To run just these 24 cases, put `rustfs` and `curl` on PATH and run

```sh
cargo test --locked --test s3 receipt_writes_survive_restarts -- --ignored --nocapture
```

The batch restart test collects the original fragment, kills RustFS
and reopens the log on the same disk. It retries every member before
and after compaction, then checks the next append position.

```sh
cargo test --locked --test s3 batch_receipt_survives_restart -- --ignored
```

The concurrent test runs four independent `MultiWriter` clients against one
log. In each of four rounds they race for the same position. The test
records which fragment RustFS accepted, kills the server and simulates
lost responses for all four writers. It alternates immediate restarts with
outages that last through readback. The same handles then make 12 more
append attempts each. After each race, each burst and a final restart,
the test compares replay against the accepted uploads and the outcomes
reported to callers. It checks for gaps, duplicates and changes to earlier
records. Contention makes the number of records vary across runs.

The randomized crash test runs three to five writer processes on a private
RustFS server. Each writer first records an acknowledged position. They
then race overlapping keyed batches. The parent kills one writer and
stops RustFS while a second writer is paused. The seed selects the
batches, profiles and two different stopping points among receipt
claim, conditional page update, fragment upload and manifest publication.
The test holds a successful PUT response at each stopping point. When a
peer publishes all of a writer's fragments, that writer can finish without
winning a manifest PUT. In that case the publication stop happens just
after the batch returns.

After restarting RustFS, the parent checks fragment ETags and compares
acknowledgements with read-only replay. Opening a writer must then publish
any orphan before the parent retries individual keys. The test checks
positions and scrubs the log again after a second hard restart. These
are process crashes on a running host. The test does not simulate loss
of the host's filesystem cache.

CI runs four seeds. To run more or repeat the workload for one seed,
put `rustfs` and `curl` on PATH and run

```sh
S3WAL_SEEDS=32 cargo test --locked --test s3 randomized_process_crashes -- --ignored --nocapture
S3WAL_SEED=3 cargo test --locked --test s3 randomized_process_crashes -- --ignored --nocapture
```

The seed fixes the inputs. Scheduling and the winning writer can vary.

The garbage collection test interrupts a writer and collector together
after saving the collection plan, publishing the manifest, deleting one
fragment, and completing a bulk delete. Before recovery it checks which
keys survived each restart. Two writers then race with the resumed
collector to recover an unpublished fragment and append new records.
The test verifies replay, the retention boundary and physical deletion
after each round and one final restart.

The maintenance test stops a collector, a receipt compactor and RustFS
together. It runs each of the three collection stages against each of
the four compaction stages, for 12 cases.

| Job | Stop after RustFS accepts |
| --- | --- |
| Collection | Saving the plan, publishing the retention boundary or deleting retired fragments |
| Compaction | Storing the archive page and root, publishing the root, deleting the previous generation or retiring archived rows from a shared page |

The compactor prepares its proposal first. When collection publishes a
new boundary before compaction publishes its root, the test requires
RustFS to reject the stale manifest update. Both processes die while
the HTTP clients hold successful responses. After restarting RustFS,
the test inspects the saved plan, manifest, replay and remaining objects
and retries every key before resuming either job. It then completes
maintenance, runs archive cleanup twice and retries all keys again
against the surviving archive.

```sh
cargo test --locked --test s3 collection_and_compaction_crash_together -- --ignored --nocapture
```

To run all six server crash tests, put `rustfs` and `curl` on PATH and run

```sh
cargo test --locked --test s3 rustfs_restart -- --ignored
```

## Use an existing server

For an existing RustFS or compatible S3 server, create a disposable
bucket named `s3wal-tests` in `us-east-1`, set `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` to the test credentials, and run

```sh
export S3WAL_TEST_ENDPOINT=http://127.0.0.1:9000
cargo test --locked
cargo bench --locked --bench wal -- --quick
```

Each test uses a unique prefix. Discard the bucket after testing.
