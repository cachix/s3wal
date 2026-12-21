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

## Check storage compatibility

```sh
cargo test --locked --test storage_format
cargo test --locked --lib frozen_v2
```

The integration tests restore a [frozen v2 log](../tests/fixtures/README.md)
and exercise replay, retry recovery, appends, collection and reopening.
They also corrupt copies of individual objects to test rejection. The unit
tests compare the writer's fragment bytes and JSON manifest fields with
the same capture.

## Check the recovery model

The [recovery specification](recovery.md#bounded-model) covers a single
key and a pair of independently retryable keys. Each model enumerates its
reachable states. Five negative controls require counterexamples when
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
writers use `Latency`, `MultiWriter` or a mix of both. They submit
overlapping keyed batches while two compactors, archive
cleanup and garbage collection run. The test delays GETs and PUTs, fails
some PUTs before sending them, loses successful replies and cancels calls.
It prints the seed before each workload and total fault counts at the end.
The seed selects the workload. Exact request timing can vary.

A reference log checks each acknowledgement against replay before a
writer can recover an orphan or retry a key. After reopening, the test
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
Linux process RSS while ingesting and collecting 128 MiB. Run it alone.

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
PUT attempts during planning. Phase times are totals across calls in
each group. The object deletion and plan reset times are included in
the delete phase. Timings exclude opening the collector, cursor updates
and recovery outside the three phases.

## Exercise online compaction

```sh
cargo test --locked --test simulation -- compaction sweep
cargo test --locked --lib sweep_keeps_shared_descendants
bash benchmarks/rustfs.sh cargo test --locked --test s3 receipt_compactor_crash -- --ignored
bash benchmarks/rustfs.sh cargo test --locked --test s3 two_compactors
cargo test --locked --test metrics
```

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
  other requests (including PUT and HEAD). The test removes the
  simulated delay before replaying the log,
  collecting it and verifying every receipt from a fresh writer.

The watchdog allows another three minutes per group for setup, draining
and verification. Inspect the distribution even if all checks pass.

For an overnight run, `bash benchmarks/soak.sh` repeats full audited rounds
for at least eight hours, using a fresh local RustFS server each round.
Pass a duration in seconds to shorten the run. The script always completes
the last round and stops on the first failure.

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

To run locally, use an idle Linux host with Git, Cargo, Python 3.10+,
GNU tar and coreutils, taskset, curl, RustFS 1.0.6 and a writable
`/dev/shm`. From the repository root, for example, run

```sh
python3 benchmarks/compare.py bench/writer-before-handoff
```

The [runner](../benchmarks/compare.py) compares the baseline against
committed HEAD. It builds both in a temporary directory with their own
lockfiles and the same S3 tests from HEAD. Both revisions must support
that harness. The working tree stays untouched apart from the results
directory. Only compare trusted code.

Each trial uses the 32-writer pressure workload and a fresh RustFS bucket
on tmpfs. For each of 5 and 30 ms of added RTT, the order is baseline,
HEAD, HEAD, baseline. Allow 16 minutes of timed work plus compilation,
setup, drain and audits. Use `S3WAL_SOAK_SECONDS=5` for a smoke test.

The workflow saves a job summary and a `writer-comparison` artifact.
Local results go to a new `target/comparison-*` directory by default.
Keep `environment.json`, `runs.csv`, `summary.md` and the raw logs together.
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
creation, receipt update, fragment upload and manifest publication.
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
| Compaction | Storing the archive page and root, publishing the root, deleting the previous generation or deleting individual receipts |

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

The archive split test builds two full pages with 8,192 keyed appends
and compaction in memory. It copies the resulting objects into a fresh
RustFS prefix for each case. Adding one key forces the compactor to split
one page and reuse the other. The collector deletes the fragments for
all 8,192 original keys while the compactor holds an older manifest.

Six cases interrupt compaction after either new page, the new root,
manifest publication, deletion of the old pages or retirement of the
individual receipt. Two cases also interrupt cleanup after it publishes
a replacement root or deletes unreachable objects. The test checks the
shared page's identity, retries all 8,193 keys before and after recovery,
and verifies that only the final root and its three pages remain.

```sh
cargo test --locked --test s3 crashes_during_archive_splits -- --ignored --nocapture
```

To run all seven server crash tests, put `rustfs` and `curl` on PATH and run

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
