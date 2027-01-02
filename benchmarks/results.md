# Benchmark results and experiments

See the [benchmark guide](README.md) for setup and a list of workloads.
Run all commands from the repository root. Results depend on the machine,
backend and simulated latency. The older MinIO measurements are included
for historical comparison.

## Preserving keyed writes during collection

Collecting four batches of 128 keys took **14 HTTP requests** with the
original writer and **16** with a fresh collector, down from 81 in both
cases. The writer can reuse its proof that it completed the tail. A
fresh collector read one claim page and one immutable group.

The [workload](../tests/s3/costs.rs) appends 4 KiB per record under
decimal keys starting at zero. It advances the cursor, times GC alone,
then reopens and retries every key to check its original position.
Partial GC retires the first three of four batches. The baseline uses
the earlier v6 implementation that scanned all marked pages. Both
versions use the same fragment format and one manifest bitmap.

| Keyed appends | GC handle | HTTP requests before / after | Median ms before / after |
| --- | --- | ---: | ---: |
| 16 × 1 | Original | 26 / 14 | 153 / 136 |
| 16 × 1 | Fresh | 26 / 15 | 159 / 136 |
| 4 × 128 | Original | 81 / 14 | 251 / 145 |
| 4 × 128 | Fresh | 81 / 16 | 220 / 138 |
| 4 × 128, partial GC | Original | 80 / 14 | 209 / 121 |
| 4 × 128, partial GC | Fresh | 80 / 14 | 219 / 121 |

The [raw results](receipt-gc.csv) include three runs per configuration
using debug builds, local RustFS 1.0.1 on tmpfs, two logical CPUs and
5 ms of added delay per GC request. Each trial used a fresh prefix.
Request counts repeated exactly. The sets of trials ran separately on
a shared host, so the timing differences are indicative.

Reopening the writer before every append loses its local proof. With
four 128-key batches, one page identified four groups covering the
entire range. Full GC took 19 requests and partial GC took 18. With
16 single-key appends there were no shared groups and GC took 26
requests. These results depend on the key distribution. A gap in group
coverage can require scanning all 64 primaries plus overflow pages.

Run the current version with the following command. Set
`S3WAL_BENCH_REOPEN=1` to reopen between appends. The CSV column
`cold` indicates a separate handle for GC.

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 nice -n 16 taskset -c 0-1 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support \
  --test s3 -- --ignored --exact costs::receipt_gc_workloads --nocapture
```

### GC with interleaved claims and interrupted writers

With four interrupted 128-key batches, GC read **four fragments** and
made 154 HTTP requests. The previous scan read those same fragments
394 times and made 1,324 requests. Both scans visited 64 primary pages.
The improvement comes from reusing verified uploads across those pages.

The [interleaved workload](../tests/s3/receipt_gc/groups.rs) reopens
the writer before each batch and uses 4 KiB records. In the interrupted
cases it cancels every write after manifest publication and before
storing the shared receipt. A fresh collector retires the entire log.
Another handle retries every key, checks all original positions and
checks that the log did not grow.

| Batches × keys | Interrupted | Group GETs before / after | Fragment GETs before / after | HTTP requests before / after | GC ms before / after |
| --- | --- | ---: | ---: | ---: | ---: |
| 16 × 32 | No | 381 / 16 | 0 / 0 | 459 / 94 | 3,473 / 352 |
| 2 × 128 | Yes | 124 / 2 | 124 / 2 | 514 / 148 | 4,377 / 992 |
| 4 × 128 | Yes | 394 / 4 | 394 / 4 | 1,324 / 154 | 11,521 / 1,068 |
| 16 × 32 | Yes | 483 / 16 | 483 / 16 | 1,591 / 190 | 13,104 / 1,351 |

The [raw results](receipt-gc-interleaved.csv) compare the previous v6
scan with a four-group cache and one decoded fragment against a scan
with 32 group entries and up to 32 verified slots. Each slot keeps
digests instead of record bodies. Group GET counts include misses.
Evictions can cause repeated reads when the working set is larger.

These debug builds used local RustFS 1.0.1 on tmpfs, two logical CPUs
and 5 ms of added delay per GC request. The baseline ran once. The
updated build ran three times with identical request counts. The table
uses its median elapsed time. Only GC was timed. The runs used separate
fresh prefixes on a shared machine.

```sh
TMPDIR=/dev/shm S3WAL_BENCH_RTT_MS=5 nice -n 16 taskset -c 0-1 \
  bash benchmarks/rustfs.sh cargo test --locked --features test-support \
  --test s3 -- --ignored --exact receipt_gc::groups::interleaved_gc_workloads --nocapture
```

### Append overhead

The [retirement cost test](../tests/s3/costs.rs) compares one append on
an empty v5 or v6 log followed by collection on the same writer. It
counts logical object-store requests in memory with 4 KiB per record.
The ordinary append contains one record. Keyed calls use `append_keyed`
with decimal keys starting at zero. All callers finish before GC starts.

| Keys | Append PUTs in either format | Fragment + manifest bytes v5 / v6 |
| ---: | ---: | ---: |
| 0 | 2 | 4,302 / 4,302 |
| 1 | 4 | 4,302 / 4,310 |
| 16 | 26 | 65,802 / 65,810 |
| 128 | 62 | 525,002 / 525,010 |

Neither collector read fragments or accessed receipts in these runs.
In the [128-key cancellation test](../tests/s3/receipt_gc/groups.rs),
GC issued one group GET. It also read the fragment once when the
publisher stopped before storing the group, and skipped the fragment
when the group existed.

The byte column excludes claim and group bodies. A partial set of
shards costs eight bytes per manifest rewrite, regardless of the number
of fragments or keys. An empty set and the full set fit in the flags.

```sh
cargo test --locked --features test-support --test s3 retirement_uses_a_fixed_shard_mask -- --nocapture
```

## Shared receipt pages

A 2,048-key append followed by one compaction took **264 HTTP requests**
with shared pages, down from **6,157** with individual objects (95.7%
fewer). For a single 16-key batch the saving was one request. The
[raw counts, bytes and timings](receipt-pages.csv) compare the previous
unreleased v3 layout with v4. The older keyed benchmarks starting at
[writer handoff](#writer-handoff) predate shared pages.

| Batches × keys | Append PUTs v3 / v4 | Compaction requests v3 / v4 | Total requests v3 / v4 | Bytes before compaction v3 / v4 |
| --- | ---: | ---: | ---: | ---: |
| 1 × 16 | 34 / 26 | 22 / 29 | 57 / 56 | 3,725 / 2,963 |
| 32 × 16 | 1,088 / 972 | 518 / 133 | 1,638 / 1,137 | 120,055 / 86,228 |
| 1 × 512 | 1,026 / 130 | 518 / 133 | 1,545 / 264 | 119,690 / 86,228 |
| 1 × 2,048 | 4,098 / 130 | 2,058 / 133 | 6,157 / 264 | 480,107 / 340,717 |

Both writers issued one additional manifest GET per batch. With v4
the two larger batches each touched 64 claim pages. The writer claimed
and completed each page once. The fragment and manifest each took
one more PUT. The compactor read those 64 pages and replaced them
after publication. It issued no deletes on these fresh logs.

The page writes have a cost. With 16 keys the compactor made seven
more requests. Empty pages persist and later scans read them. At
2,048 keys v4 retained 66 objects totaling 154,352 bytes after
compaction. The two immutable archive objects used 152,432 bytes in
both layouts. The remaining 1,920 bytes were 64 empty pages. Larger
bursts can create permanent overflow pages. Concurrent writers can
also conflict on a shared page even when their keys differ.

The [workload](README.md#shared-receipt-pages) ran once per layout on
disk-backed loopback RustFS 1.0.6 in an unoptimized build. One producer
waited for each acknowledgement. The batches, payloads and schedule
were synthetic, with no added network delay. Opening, listing the
footprint and verifying retries were outside the request counts.
Two earlier attempts to delete individual objects exceeded the default
30-second timeout. Both measured runs used 120 seconds per request.
Host load varied substantially between runs. The elapsed times in the
CSV are observations from this machine and cannot establish a latency
improvement.

### Reusing claim pages after compaction

The next append on the same writer used **30% to 33% fewer claim
page PUTs** in two local RustFS workloads. Previously, a page changed
by compaction could cost a failed conditional write and a GET before
the writer could claim it again. The compactor now saves the resulting
page and ETag when the handle is idle. Both the initial claim and the
completion still use conditional writes.

| Append | Claim PUTs before / after | Claim GETs before / after | Submitted bytes before / after |
| --- | ---: | ---: | ---: |
| 513 keys on a fresh log | 128 / 128 | 0 / 0 | 284,591 / 285,001 |
| 513 new keys after compacting 513 | 192 / 128 | 64 / 0 | 574,719 / 288,804 |
| 128 new keys after compacting 8,320 | 251 / 176 | 75 / 0 | 579,354 / 78,452 |

The larger workload left 182 claim pages. Retirement itself took 182
GETs and 182 PUTs in both builds. The next batch reused 88 pages,
including overflow pages. The cache keeps up to 64 primary pages and
256 empty first-level children. Writers still reload after a conflict.
An independent compactor cannot refresh another handle's cache.

The [raw counts](claim-page-writes.csv) compare `1007a1e` (`control`)
with the updated writer (`reuse`). Each [workload](README.md#claim-page-writes)
ran once per build on a fresh prefix on the same disk-backed loopback
RustFS 1.0.6 server. Both unoptimized builds used two CPUs and no
injected delay. The request counts before compaction matched across
all batch sizes. Serialized pending receipts vary in byte length.

### Sharing batch completion

One immutable receipt per eligible batch cut PUTs by **48%** for
eight 128-key batches. On the first batch both versions claimed 59
pages and published one fragment and one manifest. Completing those
keys took 59 more page PUTs in the control and one batch PUT in the
integrated writer, reducing total PUTs from 120 to 62.

| Archived keys at start | Writer | Append PUTs | Append GETs | Append PUT bytes | Receipt bytes after eight batches | Compaction PUT bytes |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Control | 902 | 8 | 1,599,060 | 170,733 | 80,616 |
| 0 | Integrated | 467 | 8 | 996,760 | 271,500 | 80,616 |
| 4,096 | Control | 890 | 10 | 1,639,009 | 477,616 | 384,546 |
| 4,096 | Integrated | 461 | 10 | 1,016,787 | 577,231 | 384,546 |

The [raw counts](receipt-completion.csv) label the paired runs
`control` and `integrated`. Both versions include the page reuse
change above. The table sums `first` and `next_seven` for appends.
Including the measured compaction, HTTP attempts fell from 1,043 to
618 on the empty log and from 1,037 to 618 on the seeded log. These
sums exclude intervening single writes and retries, which have separate
rows. Compaction added eight GETs, one LIST and one bulk delete in
each run. Compaction PUT counts and bytes were unchanged.

After eight batches on an initially empty log, receipts occupied
**59% more storage** before compaction. The batch objects store 64
bytes per record plus 33 bytes per batch. Claim pages can still contain
the larger pending rows. A cold retry of the latest seeded batch used
one extra GET for the batch receipt. After compaction, a fresh handle
verified every position with zero PUTs in both workloads.

#### Alternatives tested

The earlier `baseline` run used the same page completion design as
`control`. The two prototypes compared immediate archive publication
(`archive`) with separate batch objects (`object`). Both reduced
PUTs while leaving larger pending rows on disk. The `_fold` variants
also shortened completed rows in the local cache so later conditional
writes carried fewer bytes. For example, on an empty log `object`
submitted 1,661,375 bytes and `object_fold` submitted 993,026.

* Immediate archiving let a fresh writer retry the third batch after
  collection in two GETs and zero PUTs. Page completion and batch
  receipts took 56 GETs and 55 conditional PUT attempts. Starting with
  a full archive page, `archive_fold` submitted 3,721,057 bytes on
  append and added eight bulk deletes.
* Publishing batch receipts and claim rows separately in `object_fold`
  raised compaction bytes to 157,098 and 766,148. The `object_merge`
  prototype merged them before publication. The integrated version
  keeps that approach, uses an ordered [batch format](../src/writer/once/archive/group.rs)
  and marks eligible pending rows. See the [recovery checks](../docs/recovery.md#independently-keyed-batches)
  for retries racing collection and compaction.

Each [workload](README.md#batch-completion-costs) ran once per variant
on a fresh prefix on disk-backed loopback RustFS 1.0.6. The final pair
ran on one server, control first. The unoptimized builds used two CPUs,
one producer and no injected delay. Serialized pending rows vary in
length. These measurements cover requests and storage.

### Wide batches with competing writers

The first implementation shared completion only when every primary
accepted its first conditional write. **One writer used it for all 48
batches. Two and four writers used it for none of their 96 batches.**
The follow-ups measure [sharing after reload](#sharing-completion-after-a-page-reload)
and [queueing before claiming](#queueing-before-wide-claims).

| Writers | Build | Records/s | p50 ms | p95 ms | HTTP attempts/batch | Claim PUTs returning 412 | Shared completions |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 239.7 | 554.7 | 780.4 | 111.8 | 0% | 0/48 |
| 1 | Integrated | 413.9 | 314.3 | 460.3 | 58.4 | 0% | 48/48 |
| 2 | Control | 190.5 | 1,255.2 | 1,943.4 | 266.4 | 32.4% | 0/48 |
| 2 | Integrated | 195.9 | 1,272.8 | 1,700.7 | 267.8 | 32.4% | 0/48 |
| 4 | Control | 149.2 | 3,160.7 | 4,414.1 | 408.0 | 38.6% | 0/48 |
| 4 | Integrated | 138.1 | 3,290.2 | 4,763.8 | 408.5 | 38.5% | 0/48 |

The keys were distinct, but each batch touched 49 to 59 of the 64
primary claim pages. Any two batches had at least 40 pages in common.
Even one stale page forced this implementation to finish the batch
on its pages.

With one writer, HTTP attempts fell from 1,342 to 701 per trial and
throughput rose in every pair (+39% to +87%). With two and four writers,
request counts were similar between builds. Paired throughput changes
ranged from −26% to +49% with two writers and −25% to +6% with four.
Those timings give no consistent evidence of a benefit under contention.

All writers finished a batch among the first six acknowledgements in
every trial. At most one other batch finished during a call with two
writers, and at most three with four. No call needed a caller retry.
All 24 trials verified replay and every key's position after compaction.

The [workload](README.md#wide-batches-with-competing-writers) used
`MultiWriter` for both builds, including the single writer. Each trial
appended 12 synthetic batches of 128 keys to a fresh log. Both builds
included page reuse. Only the integrated build supported shared completion.
The [four pairs](wide-writers.csv) ran sequentially on one disk-backed
loopback RustFS 1.0.6 server with no added latency. Each build ran
first twice. The server and unoptimized clients shared two CPUs.
Throughput is the median of four trial rates through the final
acknowledgement. Latencies are nearest-rank percentiles across the
[48 calls per row](wide-writer-calls.csv). With this small sample,
the third slowest call determines p95.

### Sharing completion after a page reload

The writer rechecks the manifest after a claim page reload.
If every primary inserts all its proposed rows and the batch wins its
original slot, the writer can still use one batch receipt. This saved
**17.5% of HTTP attempts with two writers and 11.7% with four**.
Four-writer p95 increased even as median latency fell.

| Writers | Build | Records/s | p50 ms | p95 ms | HTTP attempts/batch | Claim PUTs | Shared completions |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Direct | 431.0 | 272.1 | 541.6 | 58.4 | 2,612 | 48/48 |
| 1 | Reload | 537.3 | 243.4 | 427.1 | 58.4 | 2,612 | 48/48 |
| 2 | Direct | 158.9 | 1,370.8 | 2,625.2 | 252.3 | 7,677 | 3/48 |
| 2 | Reload | 227.9 | 872.6 | 1,945.0 | 208.1 | 5,478 | 40/48 |
| 4 | Direct | 150.1 | 3,101.5 | 3,817.6 | 414.7 | 9,917 | 0/48 |
| 4 | Reload | 171.7 | 2,412.7 | 4,480.9 | 366.1 | 8,104 | 32/48 |

These [24 new trials](reload-writers.csv) repeat the [same workload](README.md#wide-batches-with-competing-writers),
build order, local RustFS setup and aggregation above. Direct is the
previous integrated writer. Reload still waited for contention before
queueing and discarded cached answers on a page change. Claim PUTs
sum all four trials, including failed attempts. With two writers, 412
responses fell from 2,166 to 1,932. With four they fell from 3,830 to
3,610. Most of the savings came from skipping completion writes.

Throughput rose in every pair. Even the single writer ran 4% to 58%
faster with identical requests and no reloads. Host timing varied
enough that the request savings are the stronger result.

The [call timings](reload-writer-calls.csv) show where the longest
waits occurred. With four writers, the five slowest calls on each
build were a writer's first batch. In three of four reload trials,
four peer batches finished while a call waited. The previous maximum
was three. With two writers, each build had one trial in which one
writer finished all six batches before its peer's first acknowledgement.
All trials passed replay and post-compaction retries. No caller had
to resubmit a batch during the timed run.

#### Alternating two writers

The [alternating test](README.md#wide-batches-with-competing-writers)
isolates stale pages without losing a publication slot. Two handles
took turns appending eight batches of 128 keys. Each build ran once
on a fresh prefix on the same local RustFS server, Direct first.

| Build | Shared completions | Claim GETs | Append PUTs | Append PUT bytes | Receipt bytes before compaction | Receipt bytes after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct | 1/8 | 339 | 1,183 | 2,661,433 | 205,986 | 79,216 |
| Reload | 8/8 | 339 | 806 | 2,558,943 | 454,309 | 79,216 |

Sharing after reload saved 32% of append PUTs but only 4% of submitted
bytes. A writer can shorten its own completed rows in its cache. A
peer reloading the page can still see the larger pending rows and
carry them into its next PUT. Together with the batch receipts these
rows occupied **2.2 times as much space before compaction**. Both
compactions used 67 PUTs and 79,770 PUT bytes. A new handle verified
all positions with zero PUTs in each case.

### Queueing before wide claims

The previous `MultiWriter` could start a second batch while other
writers were still moving their first claims. Joining the advisory queue
before claiming more than 16 candidate keys reduced the longest first
batch from **6.58 to 1.59 seconds** across the four-writer trials.
Each writer finished once before any writer finished twice in every
new two- and four-writer trial. Tickets still allow races.

| Writers | Build | Records/s | p50 ms | p95 ms | HTTP attempts/batch | Most peer completions during a call | Shared completions |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Prior | 449.6 | 278.0 | 323.8 | 58.4 | 0 | 48/48 |
| 1 | Combined | 381.8 | 325.6 | 382.8 | 61.4 | 0 | 48/48 |
| 2 | Prior | 304.5 | 779.7 | 1,580.2 | 220.1 | 3 | 40/48 |
| 2 | Combined | 355.0 | 665.5 | 1,067.5 | 194.6 | 1 | 48/48 |
| 4 | Prior | 265.6 | 1,541.0 | 4,432.5 | 350.5 | 6 | 33/48 |
| 4 | Combined | 367.1 | 1,355.8 | 1,732.2 | 227.6 | 3 | 48/48 |

These [24 trials](admission-writers.csv) used the [same synthetic workload](README.md#wide-batches-with-competing-writers),
paired order and two-CPU disk-backed RustFS setup above. Each row
reports median throughput across four trials and nearest-rank latencies
across [48 calls](admission-writer-calls.csv). All trials verified
replay and every archived position. All timed calls completed without
caller retries. Local timings varied. The slowest prior four-writer
trial accounts for all three calls at or above its pooled p95.

The combined build improved throughput in every two- and four-writer
pair. A lone `MultiWriter` spent three extra requests per batch on
ticket creation, listing and deletion. Its throughput fell 15% to
18% across pairs. Use `Latency` for one writer to avoid this cost.

Two preliminary four-writer pairs isolated the queue change, reversing
build order for the second pair. The slowest of 12 calls fell from
3.97 to 1.48 seconds and from 3.00 to 1.39 seconds. Both queue-only
trials wrote 12 shared receipts, up from eight each. These pilots are
separate from the table.

#### Reusing completed rows on reload

The [alternating test](README.md#wide-batches-with-competing-writers)
isolated the cache change because both handles used `Latency`. Each
build ran once on a fresh prefix, prior first. Both made 339 claim
GETs and 806 append PUTs, including failed conditional writes.
Reusing matching answers cut submitted PUT bytes from 2,556,326 to
1,947,683 **(24%)** and receipt bytes before compaction from 453,927
to 308,450 **(32%)**. Both retained 79,216 bytes after compaction.
Cold writers and pages that lost rows cannot reuse those answers.

### Checking for an idle queue

The first wide `MultiWriter` batch took a ticket in both builds. A
returning writer could skip the next ticket PUT and DELETE if a LIST
found no tickets and a fresh manifest GET confirmed its previous end
position. Over 12 solo batches this saved **22 HTTP attempts** in
every pair, reducing the total from 737 to 715. The LIST overlaps
the required manifest GET.

| Writers | Build | Records/s | p50 ms | p95 ms | HTTP attempts/batch | Most peer completions during a call |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Ticket | 375.5 | 332.5 | 523.7 | 61.4 | 0 |
| 1 | Probe | 482.9 | 275.1 | 417.1 | 59.6 | 0 |
| 2 | Ticket | 341.1 | 702.0 | 1,023.1 | 196.6 | 1 |
| 2 | Probe | 303.6 | 784.5 | 1,163.2 | 206.0 | 1 |
| 4 | Ticket | 337.6 | 1,414.6 | 2,183.1 | 232.9 | 3 |
| 4 | Probe | 341.7 | 1,401.3 | 1,726.2 | 227.5 | 3 |

The main [24 trials](idle-writers.csv) used the same [paired order](README.md#wide-batches-with-competing-writers),
128-key synthetic batches, unoptimized clients and two-CPU disk-backed
RustFS 1.0.6 setup as above. Throughput is the median of four trial
rates. Each row pools [48 calls](idle-writer-calls.csv) for nearest-rank
latencies. In every trial each writer finished once before any writer
finished twice. Every batch shared completion and all archived positions
matched on retry. A writer can still arrive after the queue check.

Single-writer throughput rose 14% to 40% across pairs. Two-writer
throughput fell in three pairs. Four-writer timing varied in both
directions. The short trials on a shared host make timing sensitive
to individual stalls.

We ran [16 more trials](idle-repeat-writers.csv) with request counters.
The probe now reads the next position directly from the fresh publisher
to avoid cloning its manifest. Each solo run still used 12 LISTs and
12 manifest GETs. Ticket PUTs fell from 12 to one. The first solo probe
run overlapped a documentation build and throughput fell 14%. In the
two pairs after the build, throughput rose 42% and 2%.

Two-writer throughput fell in seven of eight pairs across both series.
In the four repeat pairs each build issued 48 ticket PUTs, 92 LISTs,
92 manifest GETs and 4,661 claim page PUTs. Ticket HEADs rose from
2,586 to 2,659. A longer wait can itself cause more polls, so these
counts do not establish the cause of the slowdown. The four-writer
repeat also slowed by 31%. The [repeat calls](idle-repeat-writer-calls.csv)
showed the same first-round progress and maximum peer completions as
the main trials. These results support the solo request savings.
They give no consistent evidence of improved throughput under contention.

### Two-writer timing

**The earlier two-writer slowdown did not repeat consistently.** Each
build was faster in four of eight new sequential pairs. When both builds
ran at the same time on independent logs, throughput differed by less
than 0.3% in three pairs. The probe build was 3.4% slower in the fourth.
All 288 batches took tickets. No writer issued an idle check before its
ticket. In a separate four-batch solo control the probe build used one
ticket and three idle checks, and the ticket build used four tickets.

| Schedule | Pairs | Probe throughput change per pair | Claim pages | Ticket deletion | HEADs started during claims |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sequential | 8 | −14.0% to +35.4% | 66.4% | 23.6% | 85.2% |
| Concurrent | 4 | −3.38% to +0.25% | 68.3% | 20.1% | 83.7% |

In **all eight sequential pairs**, the slower run spent longer deleting
tickets. Summing the slower minus faster elapsed times gives 5.77 seconds
across the pairs. Ticket deletion accounted for 3.27 seconds of that
difference and claim pages for 2.00 seconds. The two builds traded places
as these times varied. Most HEADs started while the other writer was
claiming pages, so longer claims also gave the waiter more time to poll.
About 44% of claim page PUTs returned 412 in both schedules.

The [24 profiles](idle-two-writers.csv) cover 12 synthetic 128-key batches
per log on local disk-backed RustFS 1.0.6 with two CPUs, unoptimized
clients and no injected delay. The [timing method](README.md#profiling-two-writers)
counts overlapping page operations once and clips ticket deletion at the
next admitted read. Time shares pool elapsed microseconds across both
builds. HEAD shares pool request counts. All runs passed replay and
post-compaction retries with at most one peer completion during each call.
The earlier runs lack phase timings, so their exact cause remains unknown.
These measurements give no reason to change the polling interval.

### Refreshing claim pages after waiting

**Reading primary pages first eliminated all 3,220 rejected claim PUTs
in the paired runs.** Total HTTP attempts fell 19.3% with two writers
and 22.3% with four. Solo trials stayed at 715 requests per 12 batches,
with zero claim page GETs.

| Writers | Build | Trials | Page GETs | Page PUTs | PUTs returning 412 | All HTTP attempts | Median records/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Direct | 2 | 0 | 1,306 | 0 | 1,430 | 329.7 |
| 1 | Refresh | 2 | 0 | 1,306 | 0 | 1,430 | 368.3 |
| 2 | Direct | 4 | 2,044 | 4,656 | 2,044 | 9,793 | 279.4 |
| 2 | Refresh | 4 | 2,400 | 2,612 | 0 | 7,899 | 279.3 |
| 4 | Direct | 2 | 1,176 | 2,482 | 1,176 | 6,034 | 255.2 |
| 4 | Refresh | 2 | 1,200 | 1,306 | 0 | 4,691 | 262.4 |

These trials refreshed batches eligible for shared completion after
a writer saw an older ticket and the latest fragment contained at
least 64 records. The [mixed trials](#mixed-batch-sizes) below led to
a lower threshold. A refresh trades a possible failed PUT for an upfront
GET. Including those reads, claim page requests fell 25.2% with two
writers and 31.5% with four. Ticket polling also varied with wait time.
All page writes still use conditional PUTs. A concurrent change after
the GET can still force a retry.

The [16 trials](claim-refresh.csv) used [sequential pairs](README.md#claim-page-refresh)
on one local disk-backed RustFS 1.0.6 server, two CPUs, unoptimized
clients, 12 synthetic 128-key batches per trial and no injected delay.
Counts sum all trials in each row. Each batch used one shared receipt.
All 192 calls passed replay and post-compaction retry checks. No caller
retried during the timed window, and at most one or three peers finished
during a call with two or four writers respectively.

Two-writer throughput rose in three pairs and fell 28.2% in the other.
That slower refresh run had one ticket HEAD without a completed timing
sample. The totals include the attempt and the entire run. All page
request samples were present. Four-writer throughput changed by −10.9%
and +16.6%. These timings show no consistent speedup. Workloads with
less overlap may pay for extra reads without avoiding many failed PUTs.

### Mixed batch sizes

**Lowering the refresh threshold from 64 to 48 records saved 6.3% of
claim page requests and 6.9% of all HTTP attempts.** Page requests
fell in all six [matched schedules](README.md#mixed-batch-sizes).
The threshold refers to the latest fragment's size when a writer
has waited behind another ticket. The new batch must still qualify
for shared completion.

| Threshold | Page GETs | Page PUTs | PUTs returning 412 | Page requests | All HTTP attempts |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 2,340 | 2,752 | 63 | 5,092 | 8,171 |
| 48 | 2,139 | 3,046 | 357 | 5,185 | 8,109 |
| 64 | 1,882 | 3,654 | 965 | 5,536 | 8,711 |

Each row covers 76 batches and 4,476 distinct keys. A threshold of 32
saved another 93 page requests over 48. But when two 32-key batches
touched disjoint halves of the primary pages, it added 32 GETs and
avoided zero failed PUTs. Both higher thresholds avoided that cost.
At 48 independent uniformly distributed keys the expected number of
touched pages is about 34 of 64. Reading first saves requests when
more than half of the proposed page writes would fail.

The [24 trials](claim-mixed.csv) include two additional controls on
schedules 1 to 3. Those schedules used 3,339 page requests with refresh
disabled, 3,016 at 96 and 2,766 at 48. Each trial ran two unoptimized
clients on local disk-backed RustFS 1.0.6 with two CPUs and no injected
delay. The 300 calls all passed replay and post-compaction retries.
No caller retried during the timed window. In the schedule including
small calls, up to two peer calls finished during one append at every
threshold tested. Other schedules saw at most one. Timing varied with
polling and disk load, so request counts guided the choice.

The [recorded WAL tail](#replay-of-a-recorded-wal-tail) contains 974
one-record batches, 81 pairs and four triples. None can trigger this
optimization. A separate in-memory control replayed the recorded
counts and byte lengths with synthetic data and one `MultiWriter`
submitting immediately after each acknowledgement. It preserved all
1,148 positions through compaction and retry. The manifest contains
no arrival times. All wider schedules above are synthetic.

### Wide batch ticket deletion

**Keep DeleteObjects for the local RustFS client.** It finished the
fixed work sooner in all [four untraced pairs](wide-delete.csv).
Single DELETE had the lower worst individual delay. Both APIs spent
about a quarter of trial time deleting tickets.

| API | Deletes | Median ms | p95 ms | Max ms | Sum of delete times | Sum of trial times |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| DeleteObjects | 32 | 37.5 | 171.1 | 343.3 | 1.825 s | 7.318 s |
| DELETE | 32 | 53.7 | 147.6 | 217.7 | 2.203 s | 7.838 s |

Each [trial](README.md#wide-batch-ticket-deletion) used two writers,
eight synthetic 128-key batches, fresh prefixes, two CPUs, unoptimized
clients and no injected delay on disk-backed loopback RustFS 1.0.6.
Percentiles use nearest rank over the individual HTTP attempts. All
deletes finished before the next admitted manifest read or the final
acknowledgement. Receipt completion can overlap deletion, so the delete
times do not measure how much faster a different handoff would be.

The [two traced runs](wide-delete-sync.csv) used six batches each.
Both APIs issued seven syncs per ticket. The first directory `fsync`
after publishing the commit marker took 654 of 812 ms of combined
DeleteObjects time and 349 of 452 ms with DELETE. Both removed the
ticket metadata before publishing that marker. The trace shows where
RustFS spent time, but cannot pinpoint when a successor first saw
the ticket disappear. The API order by total delete time reversed
under tracing. These short Btrfs runs support the earlier
[filesystem diagnosis](#ticket-deletion-on-rustfs) and give no evidence
that switching APIs eliminates the costly sync.

### Claim page layout

We kept 64 primary pages with 128 rows each. Fewer primaries lowered
the cost of a new 128-key batch, but small writes then rewrote more
neighboring records. The 16-page, 128-row layout also reached overflow
sooner. At 2,048 live receipts it spent nine extra PUTs and nine GETs
on 16 individual appends.

| Primary pages × rows | First 128 keys, PUTs | 16 batches of 16, PUTs | 16 single keys at 2,048 live receipts, PUTs | Bytes for those single keys |
| --- | ---: | ---: | ---: | ---: |
| 64 × 128 | 118 | 464 | 32 | 177,731 |
| 32 × 256 | 64 | 416 | 32 | 334,270 |
| 16 × 512 | 32 | 334 | 32 | 679,105 |
| 16 × 128 | 32 | 334 | 41 | 280,988 |

The [layout rows](claim-page-writes.csv) used the growth workload
before the cache change. The prototypes routed on the first four or
five digest bits in place of six. With five bits, the first overflow
level consumed one bit. Other levels used two. Each layout ran on
a separate fresh prefix with no added latency.

Two [short contention runs](claim-page-contention.csv) per layout
used the [shared-key workload](README.md#shared-pages-under-contention)
with eight writers, five seconds per run and 5 ms added per HTTP attempt.
We tested 64, 32 and 16 primary pages in that order and then in reverse,
keeping total primary capacity at 8,192 rows. Of all claim PUTs through
drain, 64 of 436 (14.7%), 58 of 379 (15.3%) and 92 of 396 (23.2%)
respectively returned HTTP 412, including creates on occupied pages.
These short runs give a conflict sample. They cannot establish sustained
throughput or fairness.

### Stale writer retries

In the first comparison, a client opened before another writer archived
a batch discovered the archive only after claiming the keys again.
It originally removed one row at a time, repeatedly sending a stale page ETag,
reloading the page and rewriting the remaining rows. Grouping archive
hits by page lets the writer retire them together. A fully archived
retry returns the positions from that lookup.

| 128 keys | Claim PUTs before / after | Claim GETs before / after | PUT body bytes before / after | Median retry ms before / after |
| --- | ---: | ---: | ---: | ---: |
| 59 pages | 315 / 177 | 128 / 59 | 207,260 / 103,270 | 1,197.6 / 322.5 |
| 1 page | 257 / 3 | 128 / 1 | 9,429,577 / 97,916 | 1,632.6 / 24.8 |

The [five trials per version](receipt-stale-retry.csv) used the same
[synthetic workload](README.md#stale-writer-retries) on disk-backed
loopback RustFS 1.0.6 with two CPUs available to the server and test,
an unoptimized build and no injected delay. The baseline was `5797e5c`
with the measurement code added. Each trial used fresh prefixes. Counts
include failed conditional operations and exclude archive and manifest
requests. PUT bytes and elapsed time are medians. A client opened after
compaction issued zero claim page requests in both versions. All retries
returned the original positions. Timings depend on local load.

#### Checking the archive before claiming

The second comparison kept per-page cleanup in both builds. With more
than 16 distinct keys left to claim, the new build reads the manifest
before the first claim. If the archive changed, it resolves those keys
against the new archive. This avoided every claim page request on the
128-key retries. That build spent one extra GET for new batches above
the threshold. The [follow-up](#manifest-reads-for-new-batches) removed
that extra read for uncontended primary page writes.

| Workload | Claim requests before / after | Manifest GETs before / after | Median ms before / after |
| --- | ---: | ---: | ---: |
| Stale retry, 59 pages | 236 / 0 | 1 / 1 | 578.05 / 4.58 |
| Stale retry, 1 page | 4 / 0 | 1 / 1 | 44.85 / 4.40 |
| Fresh retry, 59 pages | 0 / 0 | 0 / 0 | 2.70 / 2.91 |
| Fresh retry, 1 page | 0 / 0 | 0 / 0 | 2.94 / 3.12 |
| Append 16 new keys | Unmeasured | 1 / 1 | 161.71 / 154.73 |
| Append 128 new keys | Unmeasured | 1 / 2 | 545.41 / 538.41 |

The [five paired trials](receipt-precheck.csv) alternated build order
on one disk-backed loopback RustFS 1.0.6 server with fresh prefixes.
The [workload](README.md#stale-writer-retries) used the same synthetic
records, two CPUs, unoptimized builds and no added delay. Archive reads
are outside the request counts. The new append timings varied widely,
so compare the request counts for those rows. Host load also changed
between experiments. Compare timings within each table.

#### Manifest reads for new batches

The 16-key measurements below predate the change to read the manifest
before and after small claims on every profile. The current request
counts are checked by [the batch cost test](../tests/s3/costs.rs).

Both 128-key appends used **one manifest GET instead of two** in all
five pairs. The first batch created pages. The second used the same
writer with different keys. The writer can skip the second GET when
every primary page accepts all its keys on the first conditional write.
A page reload, existing key or overflow still requires a check before
upload. See the [recovery argument](../docs/recovery.md#independently-keyed-batches).

| New keys | Batch | Manifest GETs before / after | Median ms before / after |
| ---: | --- | ---: | ---: |
| 16 | First | 1 / 1 | 149.22 / 173.37 |
| 16 | Second | 1 / 1 | 149.60 / 173.19 |
| 128 | First | 2 / 1 | 499.96 / 528.22 |
| 128 | Second | 2 / 1 | 497.98 / 530.91 |

The [five paired trials](receipt-direct.csv) compared `834bbeb` with
the updated writer using the [same workload](README.md#stale-writer-retries).
Build order alternated on one disk-backed loopback RustFS 1.0.6 server.
Each test used a fresh prefix, synthetic one-byte records, two CPUs,
unoptimized builds and no added delay. Both builds made zero claim page
requests for archived retries across one or 59 pages. Writers opened
before compaction used one manifest GET per retry and those opened
afterwards used none.

Median times rose in this run, including for the unchanged 16-key
path. First 128-key appends on the baseline ranged from 319 to
1,203 ms. The measurements establish the request saving but do not
show a latency improvement.

#### Fresh appends with simulated latency

Skipping one manifest GET saved **32.5 ms of manifest read time** at
30 ms of added round-trip delay. The updated writer finished the whole
128-key append sooner in 9 of 12 comparisons at that delay. The saving
on manifest reads was consistent across all three settings. The effect
on the full append varied considerably.

| Added delay per HTTP attempt | Median time saved on manifest GETs | Median time saved on full append | Faster appends |
| ---: | ---: | ---: | ---: |
| 0 ms | 1.15 ms | 21.30 ms | 8/12 |
| 5 ms | 6.69 ms | 15.75 ms | 7/12 |
| 30 ms | 32.50 ms | 45.60 ms | 9/12 |

Each row covers six pairs of runs with two 128-key appends per writer.
For each trial and batch number, we subtracted the updated writer's
time from the baseline's and took the median of those 12 differences.
The first append used 121 HTTP attempts instead of 122. The second used
115 instead of 116. The 16-key control kept the same counts in both
builds, 27 and 35 respectively.

At 30 ms, manifest read savings ranged from 31.6 to 33.8 ms. Full
appends ranged from 504 ms slower to 132 ms faster. Even the 16-key
control finished sooner in 9 of 12 comparisons at zero added delay.
The full-append medians are too sensitive to local variation to predict
a production speedup.

The [raw measurements](receipt-direct-rtt.csv) compare `834bbeb`
(`precheck`) and the updated writer (`direct`). Both used the same
[test and HTTP delay settings](README.md#fresh-appends-with-simulated-latency)
on one disk-backed loopback RustFS 1.0.6 server with fresh prefixes,
synthetic one-byte records, unoptimized builds and two CPUs. We excluded
one warm-up run per build, alternated which build ran first and used
each ordering of the three delays once. All returned positions matched.

### Compaction after two large bursts

The [end-to-end test](README.md#end-to-end-receipt-compaction) first
appended and compacted two groups of 8,192 keys, then added 2,048 new
keys. Each trial restored this state to a fresh prefix and measured only
the final compaction. The two large groups forced some primary pages
to seal. Each sealed page continues routing new keys to its children.

| Children per sealed page | GET | LIST | Bulk delete | PUT | Total requests |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16, prototype | 781 | 1 | 1 | 651 | 1,434 |
| 4, current | 256 | 1 | 1 | 205 | 463 |

Using two digest bits per level kept the new keys on fewer pages and
cut compaction requests by **67.7%**. The tradeoff is that sustained
growth can take more levels to reach a key. The 463 requests still
exceed the 133 for first-time compaction of 2,048 keys on a fresh log.
Here the compactor also reads the existing archive and deletes its
superseded root.

All [three trials per layout](receipt-overflow.csv) returned identical
request counts within each layout. The runs used unoptimized builds,
disk-backed loopback RustFS 1.0.6 and zero simulated delay. The prototype
ran first. Concurrent host activity varied, so use the counts for the
comparison. Each trial checked all 2,048 new positions and retried keys
after reopening.

## Shared pages under contention

The [three-key workload](README.md#shared-pages-under-contention)
completed **501 batches per version** inside the timed windows. Requests
per distinct key fell from 14.47 to 13.42 (7.2%). Downloaded receipt
bytes per batch fell from 2,584 to 1,747 (32.4%). The results support
lower request and transfer costs. Throughput varied by writer count.

| Writers | Batches before / after | Longest gap in ms before / after | HTTP per key before / after | Receipt bytes per batch before / after |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 160 / 170 | 3,813 / 3,677 | 12.85 / 11.99 | 1,753 / 1,236 |
| 16 | 181 / 166 | 4,831 / 5,293 | 14.01 / 13.37 | 2,405 / 1,771 |
| 32 | 160 / 165 | 9,568 / 8,982 | 16.23 / 14.67 | 3,412 / 2,140 |

This first experiment combined two changes. The baseline checked a
single predecessor every 2 ms plus the duration of a HEAD. The
experimental writer kept the first wait and backed off on repeated
successful HEADs. The [separate measurements below](#separating-conditional-reads-and-ticket-polling)
led us to restore the fixed delay.

Ticket HEADs fell from 3,700 to 2,725. Conditional GETs also let the
writer reuse an unchanged claim page after checking its ETag. Of 2,615
page GETs, 701 returned 304. Page PUTs returning 412 fell from 470 of
3,228 to 417 of 3,192. These include create attempts on occupied pages.
The experiment cannot isolate the throughput effect of each change.

Both versions ran twice in the order before, after, after, before.
Each trial started a fresh loopback RustFS 1.0.6 bucket on tmpfs and
used a separate log for 8, 16 and 32 writers in sequence. Each group
ran for 20 seconds with 5 ms of simulated round-trip latency. One
shared key and two private keys per batch were followed by an individual
retry. These were unoptimized builds on a heavily loaded host. Other
processes consumed about 96% of the 16 logical CPUs during each trial,
including setup and verification. Use these as stress observations.
At 16 writers the updated version completed fewer batches in both pairs.

The [trial totals](receipt-contention.csv) include opening and
verification only in the outside CPU estimate. Request and byte ratios
use pooled counts through the drain, with 612 acknowledged batches per
version. The [per-writer results](receipt-contention-writers.csv)
include both edges of the window in each longest gap. Every group
passed replay, collection and retry checks. The disk-backed diagnostic
was excluded from this table. Its initial 32-writer run reached the
210-second watchdog during verification under heavy load. A separate
32-writer run with the updated code passed verification but completed
only two batches in 30 seconds. Draining the 32 outstanding batches
took another 91.9 seconds. There were 207 rejected page PUTs in 575
attempts. The disk runs show that writers can stall under heavy load.
They do not establish a performance difference between versions.

### Separating conditional reads and ticket polling

We repeated the 16-writer measurement with all four combinations of
the two changes. Conditional reads reduced downloaded receipt bytes
per batch by **23.7%** across both polling schedules. Backoff reduced
ticket HEADs per batch by 23.4% and total HTTP requests per key by 2.5%.
The writers using backoff completed fewer batches in all eight
within-round comparisons with the same read policy.

| Page reads | HEAD delay | Timed batches | Worst gap in ms | HTTP per key | HEADs per batch | Receipt bytes per batch |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Full | Fixed | 404 | 4,808 | 13.77 | 5.79 | 2,418 |
| Conditional | Fixed | 427 | 5,875 | 13.53 | 5.73 | 1,853 |
| Full | Backoff | 370 | 5,615 | 13.18 | 4.35 | 2,384 |
| Conditional | Backoff | 322 | 7,716 | 13.46 | 4.47 | 1,804 |

The [16 trials](receipt-factors.csv) used the same three-key workload,
20-second windows and 5 ms simulated RTT as above. Each started a new
RustFS 1.0.6 bucket on tmpfs. The four builds used the same test harness
and original two-second ticket expiry. The fixed delay was 2 ms.
Backoff doubled the wait after each positive HEAD up to twice the
estimated latency or 32 ms, whichever was smaller.

In CSV order the four rounds were `base reads both poll`,
`poll both reads base`, `reads poll base both` and `both base poll reads`.
Each build occupied every position once. All runs passed the audits
without caller retries. Ratios pool counts through drain. The host was
busy throughout, with estimated outside CPU usage of 93.4% to 97.5%.
Even small differences in CPU availability can affect these timings.

We also ran [eight concurrent pairs](receipt-polling.csv). Two test
processes started together against one fresh loopback RustFS server
on tmpfs per pair. They opened independent logs and timed their own
20-second windows. Both used conditional GETs. Process launch order
was balanced at each writer count. Each side ran the stated number
of writers, so the 32-writer comparison had 64 writers in total.
Both competed with other jobs using 90.3% to 94.0% of CPU capacity.

| Writers per log | Pairs | Timed batches fixed / backoff | Worst gap in ms fixed / backoff | HTTP per key fixed / backoff |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 2 | 222 / 215 | 2,224 / 2,108 | 12.56 / 11.66 |
| 16 | 4 | 416 / 393 | 4,838 / 5,506 | 13.81 / 13.12 |
| 32 | 2 | 197 / 186 | 7,703 / 8,181 | 15.55 / 15.13 |

Fixed polling completed more batches in every pair. At 16 writers
the difference was 5.9% more batches and 5.3% more requests per key
with fixed polling. All runs passed verification without caller
retries. We kept conditional reads and restored a fixed 2 ms wait
for the immediate successor. Writers farther back still use the
queue depth and estimated turn time to space out LIST requests.
The host remained busy throughout. The effect on an idle host remains
unmeasured.

## Ticket expiry

With one deliberately abandoned ticket, the original writers sent
**29 and 28 delete requests** for that ticket. Giving the immediate
successor priority reduced this to **one request in each run**. Real
disk stalls persisted without the injected fault.

The [disk runs](ticket-expiry.csv) used fresh loopback RustFS
1.0.6 buckets and 32 independent writers. Each HTTP attempt had 5 ms
of added RTT. The [fault test](../docs/testing.md#soak-independent-writers)
ran for 10 seconds and delayed each delete of one planted ticket by
500 ms. Ordinary runs had no planted ticket and lasted 30 seconds.
In the first eight runs we repeated each pair in reverse order. Both
builds used conditional page reads and HEAD backoff. The CSV calls the
original rule `traced` and the revised rule `priority`.

| Workload | Expiry rule | Timed batches | Expiry attempts | Queue budget exhausted | Drain in seconds | HTTP per key |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Abandoned ticket | Original | 0, 9 | 86, 54 | 1, 0 | 129.9, 48.4 | 70.53 |
| Abandoned ticket | Successor first | 7, 5 | 12, 28 | 2, 0 | 74.8, 40.9 | 38.02 |
| Ordinary | Original | 16, 21 | 46, 49 | 0, 0 | 54.0, 59.0 | 39.35 |
| Ordinary | Successor first | 11, 12 | 46, 7 | 2, 0 | 49.3, 41.9 | 44.20 |

Pairs show the first and second runs. Expiry attempts cover all
tickets. HTTP per key pools both runs through drain. The original
rule let every waiter remove a head observed for two seconds, including
time spent on the confirming LIST. The new rule uses the start of
that LIST. The immediate successor waits two seconds and other writers
wait four. If the successor is also gone, the next writer can still
clear both tickets. The longer fallback can delay recovery.

In ordinary traffic the writers spent 93% and 89% of combined batch
time in admission under the original and revised rules respectively.
The slowest HTTP attempts took 3.6 to 6.5 seconds before counting
the added latency. Both versions left some writers without a completion
inside every 30-second window. With priority, fewer batches finished
inside the window in both pairs, and the drain was shorter. Including
drain, the two rates were 0.584 and 0.575 batches per second.

The longest fault run also shows a different failure mode. Writers
spent only 24% of batch time in admission, retried 13 batches at the
caller and saw 727 rejected page updates after excluding 52 rejected
creates. Reducing duplicate cleanup alone cannot prevent conflicts
between writers that outlive their tickets.

The last two rows (`fixed`) check the combined writer with successor
priority, conditional reads and fixed HEAD polling. Every writer made
progress in the ordinary run, with 41 batches in 30 seconds, no ticket
expirations and 26.3 seconds to drain. The worst gap was 23.5 seconds,
above the 10-second target. The fault run sent one delete for the
planted ticket and drained in 17.4 seconds. The slowest HTTP attempts
in these runs were 2.2 and 2.5 seconds. The changed conditions prevent
attributing the shorter drains to the polling change.

These are stress measurements with unoptimized builds. Other processes
used an estimated 94.7% to 97.6% of CPU capacity across the disk runs.
In these CSV files `outside_cpu_pct` covers the full trial including
setup and audit.
`io_some_pct` is the percentage of that time when at least one task
on the host was waiting for I/O, from Linux pressure counters. The
runs do not isolate device latency from client and server scheduling.
Every run passed replay, collection and receipt verification.

## Stalled ticket reads

When we delayed one ticket HEAD by eight seconds on tmpfs, the longest
admission wait across 32 writers fell from **8.06 to 5.05 seconds**.
Both original runs waited out the delay. Both revised runs cancelled
it and rechecked the queue without trying to remove a ticket.

The [experiment](README.md#shared-pages-under-contention) used the same
unoptimized test harness and a fresh loopback RustFS 1.0.6 bucket for
each [trial](admission-deadline.csv). Writers sent synthetic three-key
batches for 25 seconds with 5 ms of added RTT per HTTP attempt. The
fault runs stalled the first admission HEAD across all writers before
dispatch. We reversed the order for the second pair of each workload
and ran one additional pair with a stalled read on disk.

| Workload | HEAD deadline | Longest admission in ms | Longest gap in ms | Timed batches | Expiry attempts |
| --- | --- | ---: | ---: | ---: | ---: |
| Stalled read on tmpfs | Before dispatch only | 8,064 / 8,055 | 8,402 / 8,359 | 293 / 305 | 1 / 1 |
| Stalled read on tmpfs | Also in flight | 4,895 / 5,045 | 5,215 / 5,209 | 308 / 303 | 0 / 0 |
| Ordinary disk | Before dispatch only | 6,151 / 8,563 | 6,885 / 9,566 | 180 / 118 | 0 / 1 |
| Ordinary disk | Also in flight | 8,589 / 6,598 | 9,564 / 7,941 | 111 / 156 | 0 / 0 |
| Stalled read on disk | Before dispatch only | 11,391 | 12,128 | 72 | 1 |
| Stalled read on disk | Also in flight | 13,235 | 14,323 | 69 | 0 |

Slashes separate runs in trial order. Gaps count only the timed
window. Admission includes queueing behind other writers and covers the
drain. The two-second deadline starts when a LIST first returns the
predecessor. It bounds HEAD polling of that ticket. Other tickets and
the confirming LIST can still extend the wait.

Ordinary disk traffic showed no consistent improvement. The revised
writer completed 267 timed batches versus 298 for the original. It
finished fewer batches in the first pair and more in the second.
Both builds ran on CPUs 0 through 3 with the server, covering two
physical cores. Estimated outside CPU use during the ordinary trials
was 6.7% to 7.9% for the original and 15.9% to 17.5% for the revised
writer. It ranged from 11.7% to 16.3% on tmpfs.

In the additional disk pair, the revised writer cancelled the delay
but the longest admission wait grew by 1.84 seconds. Both runs missed
the 10-second gap target. Outside CPU use was 39.7% and 24.2% respectively.
These trials cannot establish a throughput gain or isolate the cost of
the timer. All ten runs passed replay, collection and receipt checks
without caller retries.

## Writer request timings

**Ticket deletion overlapped 58% to 71% of the longest admission
waits** in four ordinary disk runs with the revised writer and default
client. Ticket HEADs overlapped 56% to 63%, receipt page updates
15% to 27%, ticket LISTs 9% to 25% and ticket creation 2% to 8%.
The waiting task's own completed requests covered at most 4.8% of its
longest wait. Most of the observed HTTP activity came from other tasks.

The [request profile](README.md#writer-request-timings) measures each
HTTP attempt from dispatch to response headers or a transport error.
It excludes injected delays and body reads. Each
[trial](writer-trials.csv) used 32 independent writers, a fresh local
RustFS 1.0.6 bucket, synthetic three-key batches, a 25-second window
and 5 ms of added RTT. The unoptimized client and the RustFS release
build shared CPUs 0 through 3. We measured outside CPU and host I/O
pressure through setup, drain and verification.

The [operation rows](writer-operations.csv) cover the writers through
drain. For each trial, `wait_us` gives the time during the longest
admission wait when at least one request of that kind was in flight.
`own_us` covers the waiting task's requests alone. An overlapping
request can belong to a peer that is making progress. These intervals
can overlap across operation types and do not establish causality.

For ordinary disk traffic we ran the original writer, the revised
writer and the revised writer with single-key DELETE, then repeated
them in reverse order. Both writers use the same test harness. Only
the revised writer applies the two-second deadline to a pending HEAD.
The delete control changes the S3 client for the whole run. During
the measured interval every delete targeted an admission ticket.
We ran the same sequence again when CPU demand fell.

Slashes separate the two runs in trial order. The four operation
columns give p95 in milliseconds. Timed batches count acknowledgements
in each 25-second window. Batches/s pools both runs through drain.

| Disk trials | Writer | Delete API | Timed batches | Batches/s | Ticket PUT | Ticket delete | Page update | Ticket LIST |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| normal1 / 6 | Original | DeleteObjects | 24 / 29 | 1.20 | 208.9 / 92.7 | 1,555.3 / 961.8 | 258.4 / 1,650.3 | 53.1 / 29.3 |
| normal2 / 5 | Revised | DeleteObjects | 46 / 24 | 1.41 | 1,267.5 / 324.7 | 787.4 / 1,530.5 | 79.3 / 272.0 | 22.9 / 38.4 |
| normal3 / 4 | Revised | DELETE | 34 / 19 | 1.26 | 1,558.0 / 177.1 | 1,584.3 / 2,486.8 | 176.6 / 180.0 | 26.3 / 26.8 |
| repeat1 / 6 | Original | DeleteObjects | 133 / 81 | 4.02 | 40.9 / 84.0 | 306.3 / 309.5 | 43.3 / 93.8 | 5.3 / 3.6 |
| repeat2 / 5 | Revised | DeleteObjects | 78 / 99 | 3.46 | 83.2 / 75.5 | 396.3 / 336.2 | 96.5 / 94.8 | 3.7 / 4.3 |
| repeat3 / 4 | Revised | DELETE | 94 / 61 | 3.01 | 74.8 / 120.3 | 297.2 / 453.6 | 108.1 / 110.5 | 4.6 / 4.9 |

With the revised writer, DeleteObjects delivered more batches per
second through drain in both series. Single-key DELETE still overlapped
58% to 74% of the longest waits. We kept the default client settings.
With DeleteObjects the revised writer finished more batches per
second in the first series and fewer in the repeat.

Outside CPU use ranged from 72.0% to 85.2% in the first series and
3.6% to 14.9% in the repeat. During the repeat at least one task on
the host was waiting for I/O 44.4% to 59.3% of the time. This limits
what we can attribute to the writer or to RustFS alone.

We also repeated the eight-second HEAD stall using DeleteObjects.
The table gives the original writer first in each pair. The trial
numbers in the CSV preserve execution order.

| Trials | Storage | Longest admission in s | Ticket delete p95 in ms | Outside CPU |
| --- | --- | ---: | ---: | ---: |
| memory1 / 2 | tmpfs | 11.48 / 9.30 | 72.8 / 48.6 | 85.5% / 86.0% |
| stalled2 / 1 | Disk | 11.49 / 22.72 | 393.1 / 904.9 | 17.6% / 59.3% |
| read1 / 2 | Disk | 13.82 / 8.48 | 394.3 / 127.8 | 4.4% / 5.4% |
| ram2 / 1 | tmpfs | 8.04 / 4.86 | 4.5 / 3.9 | 5.0% / 3.6% |

The revised writer cancelled the injected stall in every pair. On
disk the maximum admission wait went up in one pair and down in the
other. Ticket delete p95 moved in the same direction both times.
All 20 trials passed replay, collection and receipt checks without
caller retries. Of 115,450 HTTP attempts, 32 were cancelled before
the transport returned. Those attempts have no duration sample.

## Ticket deletion on RustFS

The slowest sync in both disk trials was the first `fsync` of the
transaction directory, just after RustFS published its commit marker.
Summed over all tickets it took 3.66 s with DeleteObjects and 2.99 s
with DELETE. The same step took under 1.4 ms **in total** in each
tmpfs run.

The [four traces](ticket-sync.csv) used fresh local RustFS 1.0.6
buckets on Linux, the unoptimized client, CPUs 0 through 3 and
eight independent writers. Each ran synthetic three-key batches for
eight seconds plus drain with 5 ms of added RTT. The timings are
experimental. There is no recorded arrival schedule. The launcher
[traced syncs, renames and unlinks](README.md#ticket-deletion-on-rustfs)
across RustFS threads. Tracing adds overhead. Outside CPU use varied
from 16.6% to 65.5% and host I/O pressure from 37.4% to 45.2%.

| Storage | API | Tickets | Delete attempts | Sum of HTTP times | Sum of all syncs | First directory sync p50 / max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Btrfs | DeleteObjects | 16 | 17 | 6.856 s | 4.779 s | 43.4 / 1,227.6 ms |
| tmpfs | DELETE | 58 | 58 | 0.925 s | 0.015 s | 0.017 / 0.075 ms |
| tmpfs | DeleteObjects | 78 | 78 | 1.091 s | 0.011 s | 0.015 / 0.041 ms |
| Btrfs | DELETE | 19 | 20 | 4.386 s | 3.867 s | 46.3 / 1,689.5 ms |

The analyzer verified seven syncs per deleted ticket across 171
transactions. Both APIs synced the prepared journal, staging directory
and object directory. DeleteObjects also synced the backup before
the journal. DELETE synced the object directory a second time after
removing metadata. In every case RustFS moved or unlinked `xl.meta`
before publishing the marker. Both APIs synced the marker, published it and
synced the transaction directory twice, once on each side of removing
the prepared journal.

Each disk run recorded one expired head. An owner and a waiter can try
to remove the same ticket. The trace counts one transaction per ticket
and includes both attempts in HTTP time. The first transaction directory
sync accounted for 53% and 68% of summed HTTP time on disk, under 0.2%
on tmpfs. The sums can include concurrent work. They do not measure
how long a successor was blocked or when the ticket became invisible.

## Releasing a writer ticket

**Keep the current handoff for now.** The current writer had the best
throughput and request cost on disk under heavy CPU load. In the
[repeat under lighter CPU load](#ticket-handoff-under-lighter-cpu-load)
the release marker delivered 10.5% more batches per second than the
current writer. It also cost more requests per key, had a longer worst
gap and left a cleanup problem after a crash. A [follow-up
experiment](#recovering-and-batching-ticket-releases) tests recovery
and deferred deletion without changing the library.

The current writer starts ticket deletion alongside receipt completion
once the manifest is durable. We tested two changes to this handoff.
Both retained the conditional fragment create, manifest update and
receipt checks. Admission tickets only regulate contention.

- **Background delete** lets an append return once its receipt is
  complete. The writer waits for the task before taking another ticket
  or finishing a flush, shutdown or close. At most one delete is pending
  per writer.
- **Release marker** also conditionally replaces the empty ticket with
  one byte using its creation ETag before starting the background delete.
  Waiters skip nonempty tickets in LIST and check the queue again when
  HEAD sees a released ticket. If the update fails, deletion and expiry
  still work.

We tested each writer twice per condition, reversing the order on the
second pass. Each trial used eight independent clients on CPUs 0 through
3 with a fresh RustFS 1.0.6 bucket. Writers submitted synthetic three-key
batches as fast as they could, retried one member after each successful
batch and stopped submitting at a common deadline. We added 5 ms of RTT
and profiled HTTP attempts without syscall tracing. These are synthetic
timings. The tmpfs trials ran for 10 seconds and the disk trials for
15 seconds before drain.

The [slow delete control](README.md#ticket-deletion-on-rustfs) adds
200 ms before dispatching each DeleteObjects request on tmpfs. This
keeps the previous ticket visible throughout the delay unless the
writer has already marked it released. It isolates slow removal from
other storage operations. A real filesystem sync can also slow down
PUTs and may finish after waiters have seen a ticket disappear.

Slashes separate the two timed windows for each writer in run order.
The rates include batches finished during drain and divide by the
combined elapsed time through writer close. HTTP attempts per unique
key include polling and retries through drain. The slow delete control
excludes its artificial sleep from HTTP latency samples.

| Storage | Writer | Timed batches | Batches/s | HTTP/key |
| --- | --- | ---: | ---: | ---: |
| tmpfs, delayed deletes | Current | 32 / 28 | 3.04 | 17.12 |
| tmpfs, delayed deletes | Background delete | 27 / 33 | 2.96 | 17.12 |
| tmpfs, delayed deletes | Release marker | 53 / 65 | 5.87 | 12.89 |
| tmpfs | Current | 61 / 63 | 6.29 | 12.66 |
| tmpfs | Background delete | 63 / 67 | 6.57 | 12.54 |
| tmpfs | Release marker | 60 / 57 | 5.95 | 13.11 |
| Btrfs | Current | 10 / 11 | 0.73 | 38.43 |
| Btrfs | Background delete | 8 / 7 | 0.49 | 54.71 |
| Btrfs | Release marker | 8 / 8 | 0.54 | 49.76 |

With delayed deletes, marking the ticket reduced polling enough to
offset the extra PUT. A background delete alone can acknowledge a
batch sooner but leaves its immediate successor waiting for the
original ticket. With ordinary tmpfs traffic, marking the ticket
added both time and requests per key in this sample.

On disk, the current writer drained in 10.0 and 10.9 seconds,
background deletion in 18.0 and 14.9 seconds, and marking in 18.0
and 11.0 seconds. With background deletion, two writers in the first
run and one in the second finished no batches inside the window.
Both other designs completed at least one per writer in both runs.
Ticket delete p95 ranged from 2.7 to 5.0 seconds on disk. A request
can outlast the two-second expiry threshold. Several waiters may
then attempt to clear the head.

All [18 trials](ticket-handoff.csv) passed the empty queue check,
replay, garbage collection and receipt audit without caller retries.
The CSV uses `sync`, `direct` and `signal` for current, background
delete and release marker respectively. Outside CPU use ranged from
81.1% to 90.4% and host I/O pressure from 27.0% to 39.2%. Every
trial exceeded the [comparison tool](compare.py)'s 10% outside CPU
limit for a quiet run. Treat these rates as observations under load.

In separate RustFS checks we paused both prototypes before sending
the delete. The append returned and a flush waited, even after two
earlier flushes were cancelled. The ticket was still empty for
background deletion and one byte for the marker. Both recovered an
abandoned empty ticket. A crash between publishing a marker and
deleting it would leave an object that waiters skip and never expire.
Enough such objects could hide live tickets behind the 128-entry
listing limit. Shipping that design would require a cleanup rule.

### Ticket handoff under lighter CPU load

We reused the three unoptimized test binaries on the same local
Btrfs volume with RustFS 1.0.6. Each [trial](ticket-handoff-repeat.csv)
used a fresh bucket, eight independent writers and a 15-second
window. The synthetic batches and 5 ms added RTT were unchanged.
We used the default DeleteObjects API without injected delete delays
or syscall tracing. The [reproduction instructions](README.md#ticket-deletion-on-rustfs)
give the command for the current writer.

The first six trials repeat the original disk order. We then ran the
four remaining permutations. Each writer design appears twice in each
position across the six groups of three. Timed batches count only
acknowledgements inside the window. Batches/s pools all batches and
elapsed time through drain. The range gives the lowest and highest
individual rate. The longest gap includes both edges of the window
and covers every writer in all six trials of that design.

| Writer | Timed batches | Batches/s | Range in batches/s | HTTP/key | Longest gap in ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Current | 876 | 9.69 | 8.09 to 11.25 | 13.17 | 1,628 |
| Background delete | 835 | 9.18 | 6.34 to 11.87 | 13.49 | 2,791 |
| Release marker | 969 | 10.70 | 5.74 to 12.50 | 13.44 | 2,608 |

The marker led the first four groups. The current writer led the last
two. In the last group the marker fell to 5.74 batches/s against 8.62
for the current writer. Background deletion alone never led a group.
The marker reduced ticket HEADs and LISTs from 5.76 to 5.58 per unique
key, but ticket PUTs rose from 0.45 to 0.93. Overall it used 2.1% more
HTTP attempts per key.

All 18 trials passed the empty queue check, replay, garbage collection
and receipt audit. Across 2,818 batches through drain there were no
caller retries, expired tickets or admission timeouts. Every writer
completed at least 10 batches in each timed window.

The `before_` fields cover three seconds immediately before each launch.
CPUs 0 to 3 were 0.2% to 6.1% busy in those samples. During the runs
estimated outside CPU use peaked at 5.9%, below the comparison tool's
10% threshold. Host I/O pressure still ranged from 36.2% to 71.2%
and ticket delete p95 from 25 to 262 ms. These short runs cannot
isolate the effect of CPU load from changes in storage latency.

The CSV includes elapsed time from launcher start through verification,
busy CPU seconds across CPUs 0 to 3 (`pair_cpu_s`) and CPU seconds used
by the child processes. The outside CPU estimate floors the difference
at zero before dividing by available CPU time. The two counters can
disagree slightly, so zero does not establish an idle host.

### Recovering and batching ticket releases

**The next writer can proceed without a delete request for every
ticket.** Batching used 35 delete requests for 535 tickets. Keep
the current default while testing whether this helps over longer
runs. Four trials exceeded the outside CPU limit.

We tested this with a [store adapter](../tests/s3/continuous/soak/markers.rs)
used only by the keyed writer soak. The default writer still deletes
its own ticket alongside receipt completion. All four policies use
the same fragment, receipt and manifest checks.

The three experimental policies conditionally write a one-byte
marker to the unique ticket name. HEAD treats a marked predecessor
as gone, which still triggers a final LIST. LIST filters markers
**before** applying the 128-entry limit. An unfiltered sweep on
restart and after all writers close removes released tickets in
groups of up to 128. It leaves empty tickets for ordinary expiry
and skips unrelated paths.

- **Marker** starts one background delete on each release.
- **Batch of 16** takes earlier markers from the last queue listing.
  Complete groups may already have a delete in flight. The writer
  skips those groups and adopts the trailing partial group. When
  adding its own marker completes a group, it starts one bulk delete.
  The sweep handles leftovers, including interrupted groups.
- **Drain only** leaves all markers for the final sweep. This tests
  the cost of removing normal deletes from the timed append loop.
  The number of objects to list grows until the sweep runs.

In the [process crash test](../docs/testing.md#ticket-release-experiments),
the child exited after RustFS accepted the marker PUT and before the
writer scheduled cleanup. A fresh client collected one marker and
found none on a second pass. Retrying the keys returned offsets 1,
2 and 3. Replay contained each record exactly once. A separate in-memory
test placed 159 markers ahead of a live ticket and verified the
waiter still saw that predecessor.

The [disk comparison](README.md#ticket-cleanup-comparison) used one
unoptimized binary, RustFS 1.0.6 on Btrfs, eight independent writers,
synthetic three-key batches and 5 ms of added RTT. Each of the
[16 trials](ticket-recovery.csv) used a fresh bucket on CPUs 0 to 3
at nice level 10. Each policy ran once in each position across four
groups. Writers submitted for 15 seconds. Rates and HTTP counts
include drain, outstanding cleanup and the final sweep. The startup
sweep on a fresh prefix ran before timing.

The table counts delete HTTP attempts and markers removed by the
last sweep. The batch rate pools all completed batches through drain.
Drain time is the median across the four runs. The longest gap is
the largest interval without an acknowledgement for any writer in
any timed window, including both edges.

| Policy | Tickets | Deletes | Markers swept | Batches/s | HTTP/key | Median drain in s | Longest gap in ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Current | 474 | 474 | 0 | 7.53 | 14.02 | 1.03 | 2,109 |
| Marker | 543 | 543 | 0 | 8.57 | 13.88 | 1.01 | 1,675 |
| Batch of 16 | 535 | 35 | 23 | 8.47 | 13.39 | 1.00 | 1,867 |
| Drain only | 604 | 8 | 604 | 8.37 | 12.41 | 3.53 | 1,590 |

Batching cut delete requests per ticket by 93.5% relative to the
current writer. Including ticket PUTs and deletes, it used 2.07
requests per ticket against 2.00 for the current writer and 3.00 for
immediate marker cleanup. Fewer HEADs and LISTs helped bring total
HTTP attempts per unique key down from 14.02 to 13.39 in these runs.
The drain-only control used the fewest requests per key but took
over three times as long to drain as the current writer.

All 2,191 batches passed replay, garbage collection and receipt
checks. The raw queue was empty after every trial. No writer retried
a batch, expired a ticket or exhausted its wait budget. Estimated
outside CPU use ranged from 0.4% to 14.2% and host I/O pressure from
25.5% to 42.0%. The [comparison tool](compare.py) treats any trial
over 10% outside CPU as inconclusive. The observed rates do not
establish a throughput winner.

Batching changes when objects are deleted and how many requests
carry the deletes. Each ticket still needs a create and eventual
removal. Marking adds a conditional PUT per ticket. Deferring all
normal deletes to drain removes those requests from the append loop,
but a continuously running writer would accumulate markers and
repeatedly list them. The 16-ticket batch limit applies to individual
background deletes. A crash can leave a larger backlog.

Reusing a fixed key per writer would also change queue semantics.
The current timestamp and UUID in each name establish the order for
that turn. Reusing the name preserves an old rank, and a delayed
delete for one turn could remove its successor. A reusable slot
would need a fresh ordering value and a way to fence cleanup by
generation.

### Releasing tickets through the manifest

**The manifest experiment saved one PUT per ticket compared with
the marker.** All 317 admissions used a single ticket PUT each. The
[soak experiment](../docs/testing.md#ticket-release-experiments)
adds the owner's unique ticket ID to S3 user metadata on the existing
request. The manifest body and the production writer are unchanged.
The owner still deletes its ticket in the background. The immediate
successor checks the manifest with HEAD because a queue LIST does
not return user metadata. A match lets it ignore that one ticket in
the final LIST. It must still yield to any other predecessor.

A failed conditional write published no release ID. In a
separate crash test the child exited immediately after RustFS accepted
the update. The parent collected the empty ticket once, retried all
three keys at their original offsets and replayed each record once.
A newer manifest can erase the hint before another writer sees it.
The tests verify that a fresh client then leaves the empty ticket
alone, while a client that already observed the release still checks
for late arrivals. In a separate four-second soak with
`S3WAL_SOAK_STALE_DELETE_MS=0`, a waiter expired one planted empty
ticket without a matching hint. All 41 batches passed verification.

The [nine disk trials](ticket-manifest.csv) rotated the three modes
through each position, using the [same test binary](README.md#ticket-cleanup-comparison)
and a fresh local RustFS 1.0.6 bucket on Btrfs each time. Eight writers
submitted synthetic three-key batches with one shared key per round,
immediately starting the next round after retrying a member. The
15-second submission window and 5 ms added RTT are test assumptions.
The [recorded WAL tail](#latency-on-the-recorded-tail) has no arrival
times. Rates pool batches and elapsed time through drain. HTTP counts
include outstanding deletes and the final sweep.

| Mode | Tickets | Ticket PUTs | Ticket HEADs | Manifest HEADs | Batches/s | HTTP/key | Median drain in ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Current | 248 | 248 | 3,089 | 0 | 5.02 | 16.69 | 1,861 |
| Marker | 293 | 586 | 3,059 | 0 | 6.17 | 15.84 | 1,095 |
| Manifest | 317 | 317 | 1,064 | 1,373 | 6.59 | 13.99 | 1,276 |

Each mode issued one delete per ticket. The manifest mode issued
326 manifest PUTs for 322 batches, including four precondition
failures. The 317 successful updates carrying release IDs were
part of those writes.

Of 1,370 manifest probes, 306 matched the predecessor (22.3%).
The remaining 1,064 checks each issued a second HEAD on the ticket.
The three closing sweeps account for the other three manifest HEADs.
An exact match avoids checking the ticket, so the counts cannot
establish how often the match beat physical deletion.

All 872 batches passed replay, garbage collection and receipt checks.
Every queue drained without ticket expiry, admission timeout or
caller retry. Seven trials exceeded the [comparison tool's](compare.py)
10% outside CPU threshold, including all three manifest runs. Host I/O
pressure ranged from 26.4% to 38.4%. **Keep the current writer.**
The PUT saving is measurable, but these runs cannot establish a
speedup. The [next comparison](#isolating-the-manifest-hint) holds
background deletion and the polling interval constant.

### Isolating the manifest hint

**Paced hints improved throughput over background deletion alone in
all three groups.** Pooled throughput rose 21.2% and HTTP requests per
unique key fell 11.4%. Compared with checking the ticket after every
miss, pacing cut total HEADs per ticket by 14.0%.

The [polling experiment](README.md#ticket-cleanup-comparison) keeps
one background delete per ticket in all three modes. Each writer
waits for its previous delete before creating another ticket and
again at shutdown. Only the test clients change.

| Mode | What the immediate successor does while waiting |
| --- | --- |
| Background | Check the physical ticket every poll. |
| Manifest | Check the manifest. Immediately check the ticket on each miss. |
| Paced | Check the manifest for up to three polls, then check the ticket on the fourth. |

**Background and paced** use the same 2 ms pause between HEADs. This
comparison isolates the effect of using the hint with background
deletion already enabled. **Manifest and paced** both publish the same
hint. Comparing them shows how spreading the checks across polls affects
request volume. Pacing trades fewer ticket checks for potentially later
detection of a delete when a newer manifest has replaced the hint.
An error reading the manifest still triggers an immediate ticket check.

The [nine runs](ticket-probes.csv) used fresh local RustFS 1.0.6
buckets on Btrfs, one unoptimized binary, nice level 10 and CPUs 0 to 3.
Each mode ran once in each position across three groups. Eight writers
submitted synthetic three-key batches for 15 seconds with 5 ms of added
RTT. These timings are assumptions. Rates pool batches and elapsed time
through drain, including the final sweep. HEADs per ticket include both
ticket and manifest requests, including one closing manifest HEAD per
run in the two hint modes.

| Mode | Tickets | Ticket HEADs | Manifest HEADs | HEADs/ticket | Batches/s | HTTP/key | Longest gap in ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Background | 513 | 3,218 | 0 | 6.27 | 11.04 | 12.89 | 1,888 |
| Manifest | 602 | 1,000 | 1,586 | 4.30 | 13.02 | 11.74 | 1,301 |
| Paced | 615 | 330 | 1,941 | 3.69 | 13.38 | 11.42 | 1,406 |

The paced successor found 593 matches in 1,938 manifest checks.
The first queue LIST after a match still contained the released
ticket in **443 of 593 cases (74.7%)**. These observations show that
the hint was available before deletion. The other tickets could have
disappeared before the match or between the match and LIST. A match
does not guarantee immediate admission if another predecessor appears.

The 1,345 misses led to 330 physical ticket HEADs. A match partway
through a group of three ends the group early. Physical ticket HEADs
per ticket fell 67.7% relative to immediate fallback. More manifest
HEADs offset some of that saving.

All 1,750 batches passed replay, garbage collection and receipt checks.
Every queue drained without ticket expiry, admission timeout or
caller retry. Estimated outside CPU use peaked at 0.3%. Host I/O
pressure varied from 47.1% to 69.4%. Pacing beat immediate fallback
on throughput in two groups and trailed it in one. The pooled 2.7%
difference is too small to pick a throughput winner from these
short runs. The [longer runs at higher RTT](#ticket-polling-at-30-ms)
test how much of the request saving carries over.

A separate four-second run planted an abandoned ticket with no
release hint. The original deadline cancelled a pending manifest HEAD.
The writer expired the ticket once and all 54 batches passed verification.

### Ticket polling at 30 ms

**Immediate fallback had the highest throughput on both passes.
Pacing used the fewest requests per key.** The two policies traded
places on throughput compared with the pooled [5 ms runs](#isolating-the-manifest-hint).

The [longer comparison](README.md#ticket-cleanup-comparison) used
eight independent writers for 60 seconds per run with 30 ms of
added RTT. Both the delay and the submission window are synthetic.
Each writer immediately retried one member of its three-key batch
before submitting the next batch. Each of the [six runs](ticket-rtt.csv)
used a fresh local RustFS 1.0.6 bucket on Btrfs, the same unoptimized
test binary, CPUs 0 to 3 and nice level 10.

The first pass tested background deletion, immediate fallback and
paced fallback, in that order. The second pass reversed the order.
All three modes use background deletion. Only the two fallback
modes attach a ticket ID to manifest updates. The immediate policy
checks the ticket after each missed hint. The paced policy checks
it after three misses, with a 2 ms pause between HEADs. In both
cases a read error triggers an immediate ticket check.

Rates pool batches and elapsed time through drain. HTTP totals
include pending deletes and the final sweep. HEADs per ticket
count both manifest and ticket requests. The longest gap includes
both edges of the submission window for every writer.

| Mode | Batches | HEADs/ticket | Batches/s | HTTP/key | Longest gap in ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Background | 347 | 6.91 | 2.78 | 12.98 | 4,731 |
| Immediate fallback | 415 | 5.10 | 3.28 | 11.89 | 4,845 |
| Paced fallback | 377 | 4.27 | 2.98 | 11.68 | 4,948 |

Immediate fallback checked the physical ticket on all 835 misses.
Pacing checked it 247 times for 981 misses. Pacing reduced combined
HEADs per ticket by 16.2% but handled 9.2% fewer batches per second
than immediate fallback. Total requests per key fell only 1.8%.
At 30 ms, waiting for two more manifest checks before looking for a
physical delete can add two round trips plus the polling pauses.

The second immediate-fallback run recorded an expiry without an
injected fault. Its 191 tickets accounted for 192 delete requests.
No writer exhausted the admission budget. The aggregate counters
cannot identify what held up that ticket. The [traced repeats](#tracing-ticket-expiry)
separate expiry during publication from expiry during cleanup.

All 1,139 batches passed replay, garbage collection and receipt
checks. Every raw queue drained. Estimated outside CPU use ranged
from 2.6% to 9.2%, below the comparison threshold. Host I/O pressure
varied from 34.0% to 52.8%. With two trials per mode on one local
server at a time, these results support testing immediate fallback
further before changing the production writer.

#### Overwritten hints and delayed deletion

The [controlled tests](../tests/s3/continuous/soak/markers/races.rs)
held the original publisher's cleanup while a different writer
committed. They passed in memory and on local RustFS.

- When an ordinary writer cleared the hint, the waiter found the
  original ticket on disk and waited for the delayed delete.
- When a queued writer replaced the hint with its own ID, the next
  waiter expired the original ticket. The original publisher's late
  delete left the successor's ticket and manifest hint intact.

Both tests found an empty queue after cleanup. A fresh writer retried
the last three keys at offsets 7, 8 and 9. Replay returned all nine
records once in order.

A separate [15-second fault run](README.md#ticket-cleanup-comparison)
combined paced polling at 30 ms with one planted ticket and a 200 ms
delay before every delete. It cleared the planted ticket once and
issued 40 deletes for 39 new tickets plus the planted one. All 48
batches passed verification without an admission timeout. This run
is excluded from the comparison above.

### Tracing ticket expiry

**The expiry in `rtt5` remains unexplained.** Two 60-second repeats
and thirteen 12-second startup runs at the same 30 ms added RTT
recorded no expiry across 937 new tickets and 972 verified batches.
The original run has no per-ticket timeline.

The [diagnostic runs](ticket-expiry-trace.csv) used the
[immediate fallback recipe](README.md#tracing-ticket-expiry) with
fresh local RustFS 1.0.6 buckets on Btrfs. All submission windows and
RTTs were synthetic. The trace records client observations and adds
no requests. Host load varied, with estimated outside CPU use reaching
28.4% in the extra stress runs. Use these runs to inspect event order.

| Trials | Writers | Seconds per trial | Added RTT in ms | New tickets | Batches | Expiry attempts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Two repeats | 8 | 60 | 30 | 390 | 394 | 0 |
| Thirteen startups | 8 | 12 | 30 | 547 | 578 | 0 |
| One each at 16 and 32 writers | 16, 32 | 12 | 30 | 115 | 119 | 0 |
| Higher latency | 8 | 15 | 120 | 22 | 24 | 0 |
| Higher latency | 8 | 15 | 300 | 11 | 13 | 6 |
| Planted abandoned ticket | 8 | 5 | 30 | 12 | 20 | 1 |

The [queue](../src/writer/once/turn.rs) lets the immediate successor
expire a head observed for two seconds. Other waiters need four seconds.
The waiter checks the age at the start of a confirming LIST. Its clock
can start before the owner sees itself at the front.

In `start5`, writer 1 saw ticket 1 as its only predecessor. Writer 4
released it 1,777 ms later. It lost five conditional fragment creates
before the sixth succeeded. From the owner's first LIST through publication,
each recorded store operation took under 53 ms. The [batch retry loop](../src/writer/once/batch.rs)
can keep the same ticket through multiple rounds of backoff, checking
the winning fragment and updating claims. The waiter saw the matching
hint 10 ms after release. Cleanup finished 152 ms after release.

At 300 ms, all six expiry attempts came from immediate successors.
The [event timelines](ticket-expiry-events.csv) show two different races.

- Five owners had acknowledged publication and released their tickets
  72 to 327 ms before expiry. Their background deletes had yet to
  return. The waiters had missed the hints on their last completed probes.
- For ticket 2, the waiter saw the head 817 ms before the owner saw
  itself at the front. The waiter attempted expiry while the fragment
  PUT was in flight. Its response arrived 70 ms later and the owner
  acknowledged publication 768 ms after expiry.

The planted ticket had no recorded owner. A waiter attempted expiry
2,035 ms after first seeing it. In a separate [controlled test](../tests/s3/continuous/soak/markers/trace.rs)
on both in-memory storage and RustFS, a paused writer lost its ticket.
Its successor took offset 5 and the resumed writer obtained offset 6.
Retries returned the same positions and replay returned all six records
once. All 20 diagnostic runs drained and passed replay, garbage collection
and receipt checks without an admission timeout or caller retry.

In the run CSV, `observed_tickets` counts new tickets seen as the sole
predecessor before release. `observed_us` is the longest interval from
the first such LIST result to owner release. The ticket, owner, waiter,
failed fragment PUTs before release and time from release to cleanup
refer to that interval's ticket. Visibility can change between LISTs,
so this interval only approximates the waiter's timer. In the event CSV,
`focus` groups each expired ticket and the longest example from `start5`
with its direct waiters' LISTs. An observation can appear in two groups.
See the [trace field definitions](../docs/testing.md#ticket-release-experiments).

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

With a warm latency writer, an up-to-date cache and no contention, a
fresh key takes six requests. Up to 16 fresh independent keys sharing one
fragment take two PUTs per page plus four requests for the fragment
and manifest. The [shared page test](#shared-receipt-pages) measured
27 requests for 16 keys covering 12 pages before the additional manifest
read. The [simulation](../tests/simulation.rs) now checks for 28.
A warm retry of a recent key before compaction takes one GET. The
historical comparisons below predate the archive generation check and
shared pages.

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
refreshes the manifest and tries a conditional create before reading
the existing receipt.
Snapshots, contention and interrupted writes can add requests.
See [retry semantics](../docs/operations.md#retry-a-write-safely).

### Batching keyed writes

This earlier test used 16 fresh 1 KiB records and one receipt object per
key. Sequential `append_once` calls took 64 requests. A shared key took
**4** and independent keys took **34** on the uncontended path. Both
batch methods normally wrote one fragment.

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

### Following an append during receipt repair

When replacing a prior reservation, the collector now uses a conditional
GET in place of a manifest HEAD. If the tail advanced, it can recheck
the deletion plan and reserve the newer manifest without repeating the
receipt scan. The baseline uses the same v6 receipt checks and returns
contention when the HEAD finds a different ETag.

Four writers ran on loopback RustFS 1.0.1. With 5 ms added per request,
we ran each workload twice per version, reversing the order in the second
pair. Each run covered 12 rounds and 108 keys. The 30 ms check used one
pair of six rounds and 54 keys. Counts include all clients during the
write and collection loop. Each cell gives totals before / after.

| Workload | Added delay | GC retries | Rejected GC manifest PUTs | HTTP requests |
| --- | ---: | ---: | ---: | ---: |
| Shared client, default snapshots | 5 ms | 28 / 15 | 4 / 15 | 6,270 / 5,245 |
| Independent clients, small snapshots | 5 ms | 22 / 9 | 2 / 7 | 5,584 / 5,291 |
| Shared client, small snapshots | 5 ms | 22 / 7 | 2 / 5 | 5,741 / 5,010 |
| Independent clients, small snapshots | 30 ms | 4 / 2 | 1 / 1 | 1,279 / 1,491 |

GC advanced every round and writers made no batch retries. More attempts
reached the final conditional PUT, where a competing append can still
win. Across the 5 ms runs GC retries fell 57% and HTTP requests fell 12%.
The single higher-delay pair used more requests despite fewer retries.
These short runs on a shared host do not establish a latency improvement.

```sh
S3WAL_STRESS_ROUNDS=12 S3WAL_BENCH_RTT_MS=5 bash benchmarks/rustfs.sh \
  cargo test --locked --test s3 -- --test-threads=1 --nocapture \
  continuous_keyed_default_snapshots continuous_keyed_independent_clients \
  continuous_keyed_writes_with_collection
```

### A writer wins the final GC manifest write

An append can invalidate the reservation between the registry write
and the final manifest PUT. GC now makes one more conditional attempt
when the store explicitly rejects the first write and the same plan
still applies to a newer tail. It rechecks the reservation and the saved
plan. The [race tests](../tests/s3/receipt_gc.rs) also force a second
conflict and a reader registration during the retry.

We compared four approaches against the implementation that already
[follows appends during repair](#following-an-append-during-receipt-repair).
Each row has its own baseline. The three workloads above ran on loopback
RustFS 1.0.1 with 5 ms added per request, four writers and two pairs
in opposite orders. We used 12 rounds per workload, except for the first
reservation experiment which used four. Each cell gives baseline / trial.

| Approach | Rejected GC manifest PUTs | Caller GC retries | HTTP requests |
| --- | ---: | ---: | ---: |
| Check the manifest again after adopting a newer tail | 16 / 13 | 21 / 20 | 14,225 / 14,440 |
| Check again when the tail appeared unchanged | 17 / 15 | 25 / 22 | 14,914 / 14,818 |
| Check before the first reservation too | 8 / 6 | 10 / 10 | 4,824 / 4,766 |
| Retry once after a confirmed rejection | 24 / 26 | 31 / 10 | 15,755 / 14,638 |

We kept the bounded retry. It adds no requests to a successful first
attempt. In its 72 rounds, 13 calls recovered from a rejected write
without restarting GC. The total number of rejected writes rose by two.
GC advanced every round and writers made no batch retries.

One six-round pair with independent clients and 30 ms of added delay
had two caller retries in each version. The baseline issued 1,383 HTTP
requests and the bounded retry issued 1,398. The number of conflicts
varies with scheduling, so these runs give no consistent latency estimate.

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

**Format note.** The receipt measurements below predate the v3
manifest. Historical comparisons include JSON, mixed directories and
text routing links. The [current benchmark](README.md#cold-receipt-lookups)
uses packed pages and binary links for every layout. For the
[17-receipt fixture](../tests/fixtures/README.md#frozen-receipt-archives),
the directory shrank from 234 to 115 bytes. The 1,262-byte page stayed
unchanged. This is a size comparison only.

### Packed directories at scale

The [ordered insertion benchmark](README.md#incremental-receipt-archive)
reached ten million keys with four objects on a lookup path, down from
five. A single insertion into the first full leaf replaced four objects
and wrote five. Both builds kept peak process RSS under 17 MiB.

| Keys | Layout | Depth | Cumulative elapsed s | Peak RSS KiB | 1,000 absent lookups ms | 100 historical lookups ms | Objects replaced / written |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | Previous | 3 | 0.73 | 14,016 | 6.7 | 14.2 | 3 / 4 |
| 100,000 | Current | 3 | 0.41 | 14,396 | 5.4 | 11.7 | 3 / 4 |
| 1,000,000 | Previous | 4 | 5.33 | 16,448 | 13.0 | 77.2 | 4 / 5 |
| 1,000,000 | Current | 3 | 3.98 | 14,752 | 12.5 | 59.2 | 3 / 4 |
| 10,000,000 | Previous | 5 | 41.85 | 16,192 | 50.2 | 75.3 | 5 / 6 |
| 10,000,000 | Current | 4 | 47.55 | 15,944 | 64.2 | 57.6 | 4 / 5 |

Each release build ran once on tmpfs with shared host load. The runs
partly overlapped. Absent lookups took longer at ten million keys even
with a shallower tree. These probes reuse one cache across keys and
include no network latency. See [cold receipt lookups](#cold-receipt-lookups)
for a fresh cache per key.

### Earlier JSON tree

For a single insertion at ten million keys, the merge replaced five
objects and wrote six, including a split leaf. Peak process memory
stayed under 21 MiB. The benchmark checks each sampled position and
verifies the number of obsolete nodes equals the tree depth.

| Keys | Depth | Cumulative elapsed s | Peak RSS KiB | 1,000 absent lookups ms | 100 historical lookups ms | Objects replaced / written |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 3 | 1.78 | 18,436 | 137 | 541 | 3 / 4 |
| 1,000,000 | 4 | 20.35 | 20,480 | 237 | 2,256 | 4 / 5 |
| 10,000,000 | 5 | 219.36 | 21,168 | 1,254 | 3,039 | 5 / 6 |

One [debug build run](README.md#incremental-receipt-archive) with JSON
pages used a local filesystem and ordered synthetic digests in chunks of up to
8,192. Elapsed time includes checks at earlier sizes. Absent probes
start with an empty writer cache. Historical probes then sample evenly
spaced keys using the same cache. The insertion targets the first
full leaf directly to isolate the underlying tree. Normal compaction
can now [buffer distributed updates](#distributed-receipt-updates).
RSS is the Linux process high-water mark. This isolates archive work
and excludes network latency, persisted individual receipts, manifest
publication and retirement. Use the RustFS test for those costs.

## Cold receipt lookups

### XOR filters for full run pages

With seven full runs over a million-key base, smaller filters cut the
root from **83,296 to 76,142 bytes** (8.6%). All 14 pages could use
XOR filters. Their filter bytes fell from 78,848 to 71,694. A page
that cannot build a complete XOR filter keeps its Bloom filter.

The [lookup benchmark](README.md#cold-receipt-lookups) also checked
100,000 absent keys against the same seven runs. Of 699,911 probes
within page bounds, Bloom filters admitted 3,614 (0.516%) and XOR
filters admitted 2,681 (0.383%). That is 25.8% fewer false positives
for the runs. This larger sample tested filters without fetching pages.

| Key | Bloom GETs | XOR GETs | Bloom KiB | XOR KiB |
| --- | ---: | ---: | ---: | ---: |
| Absent | 2.039 | 2.031 | 149.03 | 139.76 |
| Historical | 3.039 | 3.027 | 440.08 | 429.67 |
| Recent | 2.020 | 2.000 | 379.07 | 366.38 |

The table gives mean GETs and response body sizes for 256 cold
lookups per case. The [raw observations](receipt-filters.csv) compare
`bloom` and `buffered` with identical base directories. Cold misses
transferred 6.2% fewer bytes. Their p95 rose from 34.46 to 35.78 ms.
The shared host was busy and latency varied. Across all nine layouts
the 6,400 immediate retries used zero GETs. HTTP GET counts matched
logical reads and a second run in memory. The release build used the
allocation counter and loopback RustFS 1.0.6 on tmpfs with 5 ms
injected per request.

### Binary routing links

Storing each upper bound and child digest as 64 raw bytes cut the
million-key root from **4,840 to 2,054 bytes**. With seven runs of
8,192 new keys, the root shrank from 85,784 to 83,298 bytes (2.9%).
The Bloom filters in that experiment alone took 78,848 bytes.

| Runs | Key | Mean GETs | Hex links KiB | Binary links KiB | Hex links p95 ms | Binary links p95 ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | Absent | 2.000 | 61.00 | 58.28 | 33.71 | 34.20 |
| 0 | Historical | 3.000 | 352.05 | 349.33 | 50.40 | 47.42 |
| 7 | Absent | 2.039 | 151.46 | 149.03 | 36.94 | 37.00 |
| 7 | Historical | 3.039 | 442.51 | 440.08 | 49.82 | 45.33 |
| 7 | Recent | 2.020 | 381.50 | 379.07 | 33.25 | 32.23 |

The [lookup benchmark](README.md#cold-receipt-lookups) compared roots
with identical descendants. The zero-run control used JSON routing
links. The seven-run control used hex strings inside MessagePack.
Each pair read the same number of objects. The table shows mean
response body sizes per lookup. A smaller root saved 1.6% of bytes
on seven-run misses, with little change in the observed p95.

The [raw results](receipt-routes.csv) cover 256 keys per case across
eight layouts. All 5,632 immediate retries used zero GETs. Logical
and HTTP counts matched, as did a separate in-memory run. This release
build included the allocation counter and ran against loopback RustFS
1.0.6 on tmpfs with 5 ms injected per lookup request. The host was
busy, so treat the timings as observations from one run.

### Smaller directories above the leaves

On a million-key base with seven runs of 8,192 new keys, a cold miss
read **15.5% fewer bytes**. Historical hits read 5.9% fewer bytes.
Recent hits went straight from the root to a run page and paid for a
larger root, reading 0.6% more. GET counts matched in all three cases.

| Key | Packed layout | Mean GETs | Mean KiB read | p50 ms | p95 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Absent | Previous | 2.039 | 179.3 | 14.39 | 19.46 |
| Absent | Current | 2.039 | 151.5 | 14.20 | 20.64 |
| Historical | Previous | 3.039 | 470.4 | 23.93 | 41.31 |
| Historical | Current | 3.039 | 442.5 | 23.47 | 36.86 |
| Recent | Previous | 2.020 | 379.4 | 15.71 | 25.14 |
| Recent | Current | 2.020 | 381.5 | 15.89 | 25.30 |

The previous layout (`uniform`) grouped 16 leaf filters per directory.
The current layout (`buffered`) groups eight below the root. The root
grew from 83,626 to 85,783 bytes to route to 31 directories instead of
16. The smaller directory read saved about 30 KiB before accounting
for the larger root. Wider routing directories also kept the direct
update control at one level above the leaf directories after splits.

The [release benchmark](README.md#cold-receipt-lookups) rotated six
layouts on loopback RustFS 1.0.6 on tmpfs with 5 ms added per lookup
request. Each case used 256 synthetic keys with a known root digest
and empty caches. The test excluded writer opening, live receipts,
manifest refresh and publication. All 4,352 immediate retries in the
[raw results](receipt-fanout.csv) used zero GETs. Logical, HTTP and
independent in-memory GET counts matched across all 34 rows.
The p95 for misses rose by 1.18 ms in this run. Host load
varied, so these timings do not establish a latency improvement.
See the [cost of maintaining the smaller directories](#distributed-receipt-updates).

### Packing JSON pages and filters

Packing the filters and receipt pages reduced the seven-run root from
101,932 to 83,627 bytes (18.0%). For the same 1,057,344 keys, cold
lookups read **25.7% fewer bytes on misses, 44.7% fewer on historical
hits and 48.0% fewer on recent hits**. GET counts changed little.

| Key | Seven-run archive | Mean GETs | Mean KiB read | p50 ms | p95 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Absent | JSON | 2.059 | 241.3 | 29.61 | 75.62 |
| Absent | Mixed | 2.043 | 201.0 | 27.54 | 56.22 |
| Absent | Compact | 2.039 | 179.3 | 27.23 | 57.82 |
| Historical | JSON | 3.051 | 850.0 | 82.90 | 147.01 |
| Historical | Mixed | 3.039 | 812.1 | 76.67 | 151.27 |
| Historical | Compact | 3.039 | 470.4 | 47.29 | 88.52 |
| Recent | JSON | 2.016 | 729.3 | 52.63 | 95.80 |
| Recent | Mixed | 2.020 | 379.4 | 28.17 | 53.42 |
| Recent | Compact | 2.020 | 379.4 | 26.56 | 49.45 |

The mixed archive retained the original million-key JSON tree and
added seven compact runs of 8,192 keys. Recent hits saw the full byte
savings immediately. Historical hits still fetched JSON leaves and
saved only 4.5% until those pages were rewritten.

The [raw results](receipt-packed.csv) include two controls. The original
compact tree (`seed`) read 88.7 KiB per miss. Adding all 57,344 keys
directly to that tree (`direct`) split leaves and added a level.
A historical hit then averaged 203.5 KiB over 4 GETs. Buffering those
keys in runs (`buffered`) saved about one GET per historical hit at
the cost of reading 266.9 KiB more.

The [optimized benchmark](README.md#cold-receipt-lookups) rotated layout
order across 256 keys per case. Each cold lookup started with empty
writer caches and a known root digest. All 3,584 immediate retries
used the cache without a GET. HTTP and logical GET counts matched.
The test reused connections to loopback RustFS 1.0.6 on tmpfs with
5 ms added per lookup request. It excluded log opening, manifest
refresh, live receipts and publication. Host contention was high,
so use the request and byte counts for comparisons across runs.

### Earlier JSON comparison

Seven runs reduced GETs for recent receipts from 4.00 to 2.02 per
lookup. Every cold case transferred more bytes with runs. Historical
hits read 850 KiB on average and had a higher p95. All 2,048 immediate
repeats used the writer cache without another GET.

| Key | Index | Mean GETs | Mean KiB read | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Absent | Original tree | 2.004 | 110.4 | 22.66 | 31.45 | 40.40 |
| Absent | Direct update | 3.000 | 59.8 | 33.00 | 45.22 | 52.05 |
| Absent | Seven runs | 2.059 | 241.3 | 24.78 | 55.58 | 82.41 |
| Historical | Original tree | 3.000 | 721.5 | 60.01 | 91.69 | 115.10 |
| Historical | Direct update | 4.000 | 384.4 | 56.43 | 82.06 | 109.62 |
| Historical | Seven runs | 3.051 | 850.0 | 62.87 | 100.25 | 136.63 |
| Recent | Direct update | 4.000 | 384.3 | 51.42 | 80.24 | 126.31 |
| Recent | Seven runs | 2.016 | 729.3 | 43.54 | 79.69 | 139.16 |

The [benchmark](README.md#cold-receipt-lookups) started with a million
keys. A direct update added 57,344 keys in one pass. Splits made the
tree one level deeper and its leaves smaller. The other index added
the same keys in seven groups of 8,192 while retaining the original
leaves. Compare those two layouts for the same key set.

The original tree isolates the extra work of probing runs. Inline run
filters and links grew its root from 2,553 to 101,935 bytes. Across
256 absent keys the filters admitted 14 additional page GETs. Across
256 historical hits they admitted 13. The larger root is read once per
cold writer, so reusing a handle matters for short bursts of retries.

The [raw results](receipt-lookups.csv) cover 256 keys per row with
rotating lookup order. Every hit returned its expected position and
every absent key missed. All 16 cold and warm GET totals matched an
independent in-memory run. The optimized build used loopback RustFS 1.0.6
on tmpfs with 5 ms injected per request. The test reused the HTTP pool
and started each cold lookup with the root digest and empty caches.
It excludes open, manifest refresh, live receipts and publication.
Host contention makes the latency figures specific to this run.

## End-to-end receipt compaction

Median time to compact 2,048 completed receipts fell from **10.07 s to
3.91 s** (61.2%). Throughput at the median rose from **203 to 523
receipts/s**. Every trial issued 2,055 GETs, three LISTs, four delete
requests and three other HTTP requests.

| Phase | Previous median s | New median s |
| --- | ---: | ---: |
| List and load | 3.860 | 1.329 |
| Publish | 0.164 | 0.117 |
| Retire | 6.221 | 2.778 |
| Whole call | 10.073 | 3.913 |

The previous compactor waited for all 16 GETs in each batch and sent
at most 1,000 keys to the store for deletion at a time. The new one
refills a window of 32 GETs as reads finish. After publication it
submits the whole group to the store, allowing the S3 client to
overlap bulk requests. Retirement was still the largest phase by
median time. Each median is independent, so the phase medians need
not add to the whole-call median.

The [end-to-end benchmark](README.md#end-to-end-receipt-compaction)
restored a log with 16,384 archived keys and 2,048 new receipts per
trial. Each compaction listed and loaded the individual receipts,
published the archive and retired the old root and individual objects.
After timing, it checked every new position, reopened the log, retried
new and old keys and verified a payload conflict.

The [raw results](receipt-end-to-end.csv) cover two runs of three
trials per version, reversing the run order the second time. Release
builds with the allocation counter used loopback RustFS 1.0.6 on tmpfs
with 5 ms of simulated round-trip delay per request. The shared host
was busy. Whole calls took 7.88 to 10.93 s before and 2.12 to 6.42 s
after. The comparison covers one compactor and no concurrent writers.
The speedup depends on the store's bulk delete implementation and
how much request concurrency it can sustain.

### CPU cost of duplicate checks

The [in-memory profile](README.md#compaction-cpu-and-allocations)
isolates the merge on a million-key base. When one key passes a
page filter, the compactor now tests the other keys in the range
against that filter before searching the page. It also validates and
decodes lowercase hex digests in one pass. Both versions use the same
filters and archive format.

| Workload | Previous CPU ms | New CPU ms | Reduction | GETs in both |
| --- | ---: | ---: | ---: | ---: |
| Eight groups of 1,024, fresh cache | 126.36 | 74.67 | 40.9% | 283 |
| Eight groups of 1,024, shared cache | 95.19 | 48.55 | 49.0% | 66 |
| Eight groups of 8,192 and seven idle steps | 1,549.66 | 923.02 | 40.4% | 529 |

The [trial totals](receipt-decode-profile.csv) cover two runs of
three trials per version, reversing the run order the second time.
The table gives median thread CPU times on the same logical CPU.
Allocation counts and requested bytes changed by less than 0.01%.
These timings exclude listing, loading and deleting individual
receipts and publishing the manifest. A separate [cold lookup
run](README.md#cold-receipt-lookups) in memory matched all 50
previous GET counts across the nine layouts and verified every
lookup result.

## Appends during receipt compaction

With the earlier one-object-per-key layout, the best balance here was
**16 reads**. Compared with 32, pooled append p95 fell **20.7%**
and p99 fell **41.7%**, while compaction retired **6.8% fewer keys/s**.
Eight reads had the lowest pooled p99 during compaction at a cost of
37.8% fewer keys/s. The [current concurrency limit](../docs/operations.md#compact-completed-receipts)
applies to both reads and retirement updates on shared pages.

| Concurrent receipt GETs | Appends | p50 ms | p95 ms | p99 ms | Max ms | Appends/s | Receipts/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| No compaction | 1,024 | 21.7 | 52.9 | 72.5 | 100.5 | 36.1 | n/a |
| 8 | 1,209 | 42.5 | 87.2 | 181.3 | 1,075.5 | 19.9 | 280 |
| 16 | 841 | 36.4 | 89.9 | 266.0 | 1,662.1 | 19.3 | 419 |
| 32 | 683 | 41.0 | 113.4 | 455.9 | 1,417.7 | 16.9 | 450 |

The [benchmark](README.md#appends-during-receipt-compaction) used
one sequential producer of 1 KiB records on the same `Latency` writer
as the compactor. Each trial started with 16,384 archived keys and
2,048 completed receipts. Two runs of four rounds each rotated all
four settings. Release builds with the allocation counter used loopback
RustFS 1.0.6 on tmpfs with 5 ms of added round-trip delay per request.
All 32 trials verified the new records after reopening and checked
receipt counts and retries.

The table uses runs 1 and 2 of the [trial data](receipt-foreground.csv),
which includes each trial's sorted append times in microseconds.
Run 3 was a separate check during the [stall investigation](#manifest-retries-and-bulk-deletion).
Percentiles use pooled samples, so longer
compactions can contribute more appends. Rates use total counts over
total time for each operation. The last append counts even when it
finishes after the compactor returns.

The shared host's load varied. With 16 reads, p95 was lower than with
32 in six of eight rounds and p99 was lower in five. Across the two
runs, pooled p99 at 16 reads was 281 and 132 ms, compared with 409
and 1,061 ms at 32. Every active setting had at least one append over
a second. In all six trials with such a stall, the last acknowledgement
arrived at least 862 ms after compaction returned
(`elapsed_us - compact_us`). These timers cannot distinguish time
spent on manifest retries from delays at the store or on the host.

## Manifest retries and bulk deletion

**All 42 appends over 250 ms began during a DeleteObjects request.**
Across 7,447 appends in 48 traced trials, each of those 42 had a single
successful fragment PUT and a single successful manifest PUT. At least
98% of each slow append elapsed inside those two HTTP calls. These
traces establish overlap, but cannot distinguish server processing
from network or host scheduling delays.

The first two runs of the [stall profile](README.md#manifest-retries-and-bulk-deletion)
recorded 4,440 appends across 32 trials at 16 receipt reads, including
23 appends over 250 ms. In each trial the writer retried one rejected
manifest PUT. Those 32 appends
took at most 227 ms, including the original fragment upload. Median
time from the writer's HTTP 412 response to a successful manifest
PUT was 32.5 ms. The compactor saw 50 rejections, with a median of
38.1 ms spent retrying per trial.

The worst append in these runs took **1,114 ms** in a trial that held
deletes until the writer had resolved its conflict. The fragment PUT
took 740 ms and the manifest PUT took 372 ms. Both succeeded on the
first attempt. The append overlapped deletion for 192 ms and finished
912 ms after compaction returned.

| Delete schedule | Appends | p99 ms | Max ms | Over 250 ms | Over 500 ms | Receipts/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Normal | 864 | 248.3 | 930.4 | 8 | 1 | 405 |
| After two more appends | 880 | 210.5 | 1,114.3 | 7 | 3 | 380 |
| Serial | 1,332 | 88.7 | 627.4 | 3 | 3 | 321 |
| Serial after two more appends | 1,364 | 108.5 | 667.7 | 5 | 1 | 297 |

Across both start times, serializing deletes reduced throughput from
392 to 309 receipts/s. It also kept the producer running longer,
adding more samples to the pooled percentiles. Both concurrency
settings had four appends over 500 ms across 16 compactions each.
The [next comparison](#receipt-delete-batch-sizes) kept the default
overlap and tested smaller delete batches.

The table uses runs 1 and 2 of the [stall profile](receipt-stalls.csv)
on fresh loopback RustFS 1.0.6 buckets on tmpfs. Each run rotated the
four schedules across four rounds. The release build used the allocation counter,
one sequential producer of 1 KiB records, 2,048 completed receipts
over 16,384 archived keys and 5 ms of simulated HTTP round-trip delay.
The host was shared and its load varied. Of 2,646 appends that started
during bulk deletion, p99 was 209 ms. The 1,623 that started during
listing and loading had a p99 of 109 ms. The other 171 started during
publication or gaps between requests. All trials verified replay and
receipt retries after reopening.

### Follow-up under higher host load

Run 3 of the [read limit benchmark](receipt-foreground.csv) recorded
a 6.66 s append with eight reads. That benchmark has no per-request
trace, so the cause of this particular stall is unknown. The host
was busy and other builds were running during the measurement.

Run 3 of the [stall profile](receipt-stalls.csv) repeated the 16 traced
trials at 16 reads. The shared host's one-minute load average ranged
from 65 to 75 on 16 logical CPUs when sampled every 20 seconds.
The host load was uncontrolled, so these results are separate from
the schedule comparison above.

Of 3,007 appends, 19 took over 250 ms and 11 exceeded one second.
The longest took **2.50 s**, with 2.10 s in the fragment PUT and
400 ms in the manifest PUT. The longest append with a manifest
conflict took 153 ms. Even with both experimental controls, an
append took 2.10 s while one bulk request was active.

## Receipt delete batch sizes

This experiment used individual objects. Shared pages have no per-key delete batch setting.

**256 keys per request with two batches in flight** gave the best
balance of append latency, compaction rate and request count on this
host. Compared with the unmodified client, append p99 fell **44%**
and compaction throughput rose **12%**. The cost was five extra
DeleteObjects requests per 2,048 receipts. None of the 929 appends
exceeded 250 ms. Capping concurrency at two with the original
1,000-key batches still left four appends over 250 ms.

| Keys/request | Peak in flight | Deletes/trial | Appends | p95 ms | p99 ms | Max ms | Over 250 ms | Receipts/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 (client) | 3 | 4 | 892 | 85.0 | 171.0 | 781.6 | 5 | 355 |
| 1,000 | 2 | 4 | 875 | 82.5 | 139.2 | 642.5 | 4 | 400 |
| 512 | 2 | 5 | 937 | 82.6 | 112.7 | 1,233.4 | 2 | 337 |
| 512 | 4 | 5 | 680 | 91.7 | 260.9 | 616.5 | 8 | 432 |
| 256 | 2 | 9 | 929 | 75.1 | 95.4 | 181.4 | 0 | 396 |
| 256 | 4 | 9 | 740 | 92.7 | 135.5 | 1,162.6 | 2 | 382 |
| 128 | 2 | 17 | 969 | 70.1 | 87.6 | 172.6 | 0 | 365 |
| 128 | 4 | 17 | 749 | 84.8 | 112.4 | 202.7 | 0 | 416 |

With two batches in flight, 128 keys gave the lowest p99. Compared
with 256 keys it saved another 8 ms at the cost of eight more
requests and 31 fewer receipts/s. Four concurrent 512-key batches
retired the most receipts per second but had the highest append p99.
Of 21 appends over 250 ms across all settings, 20 began during bulk
deletion. The remaining append retried a rejected manifest PUT and
took 346 ms.

The [batch comparison](README.md#receipt-delete-batch-sizes) ran on
two fresh loopback RustFS 1.0.6 buckets on tmpfs, with four rounds per
bucket. Each trial compacted 2,048 receipts over 16,384 archived keys
at 16 concurrent receipt reads. One sequential producer appended
1 KiB records. Each HTTP attempt had 5 ms of **simulated** round-trip
delay. All 64 trials verified the archive, replay and receipt retries.

The table pools all 6,771 appends from the [trial data](receipt-delete-batches.csv),
including the last acknowledgement in each trial. Rates divide total
receipts by total compaction time. Request counts include one obsolete
root. The unmodified client sent three concurrent batches of 1,000,
1,000 and 48 keys. Every bounded case reached its configured limit.

The shared 16-CPU host's sampled one-minute load average ranged from
76 to 105 in the first run and 64 to 74 in the second. With 256 keys
and two batches in flight, append p99 fell from 171 to 101 ms in the
first run and from 137 to 92 ms in the second. Compaction throughput
rose from 341 to 374 and from 370 to 422 receipts/s, respectively.
These initial measurements used a test wrapper around a single
storage stream. The public [compaction options](../docs/operations.md#compact-completed-receipts)
give each batch its own storage permit and leave client batching as the default.

### Using the public compaction options

The [RustFS run](receipt-delete-rustfs.csv) repeated the 32 trials
on a fresh tmpfs bucket using `log.compact_receipts_with_options`.
It kept the same 2,048 receipts, 16 reads and simulated 5 ms delay.
The host was less busy, with a sampled one-minute load average of
39 to 54. Each row pools four trials. Compare settings within this
run because the change in load also affected the unmodified client.

| Keys/request | Peak in flight | Appends | p99 ms | Max ms | Over 250 ms | Receipts/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 (client) | 3 | 412 | 79.6 | 410.2 | 2 | 498 |
| 1,000 | 2 | 417 | 256.0 | 632.3 | 5 | 416 |
| 512 | 2 | 432 | 73.4 | 105.3 | 0 | 499 |
| 512 | 4 | 323 | 189.5 | 327.1 | 2 | 547 |
| 256 | 2 | 451 | 74.9 | 93.4 | 0 | 451 |
| 256 | 4 | 343 | 71.5 | 458.2 | 1 | 533 |
| 128 | 2 | 440 | 72.3 | 100.6 | 0 | 479 |
| 128 | 4 | 337 | 85.2 | 89.3 | 0 | 584 |

With 256 keys and two batches in flight, append p99 fell 6% and the
longest append took 93 ms. Compaction throughput fell 9%. For a
smaller increase in request volume, 512 keys at the same concurrency
kept throughput near the default and used five requests per group.
That setting had a 1.23 s append in the earlier trials. Check rare
stalls as well as p99 when choosing limits.

The [MinIO run](receipt-delete-minio.csv) used release
`2025-10-15T17-29-55Z` on a fresh loopback tmpfs bucket with the same
workload, four rounds and 5 ms of simulated delay. The sampled one-minute
load average ranged from 29 to 39. The host load and storage server both
changed, so the two tables cannot isolate server performance.

| Keys/request | Peak in flight | Appends | p99 ms | Max ms | Over 250 ms | Receipts/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 (client) | 3 | 417 | 55.2 | 66.3 | 0 | 793 |
| 1,000 | 2 | 381 | 63.0 | 78.8 | 0 | 988 |
| 512 | 2 | 421 | 62.5 | 131.1 | 0 | 836 |
| 512 | 4 | 326 | 34.0 | 148.8 | 0 | 1,265 |
| 256 | 2 | 360 | 36.6 | 40.7 | 0 | 1,243 |
| 256 | 4 | 374 | 56.4 | 72.5 | 0 | 945 |
| 128 | 2 | 391 | 41.6 | 72.1 | 0 | 996 |
| 128 | 4 | 328 | 33.8 | 82.1 | 0 | 1,375 |

On MinIO, 256 keys with two batches in flight reduced pooled append
p99 by 34% and increased throughput by 57%. Individual trials ranged
from 587 to 1,297 receipts/s for the default and 1,112 to 1,328 for
the bounded call. Four 128-key batches gave the highest throughput
on both stores at the cost of 17 requests per group. The
[disk-backed comparison](#disk-backed-rustfs-without-simulated-delay)
below shows why it is worth testing on the intended filesystem.

Both disk-backed [request count checks](../docs/testing.md#exercise-online-compaction)
passed with 513 receipts per call and no simulated delay. Under higher
host load, a default delete during the 2,048-key disk benchmark and a
bounded delete during the first 513-key check both exceeded the client's
30 s timeout on RustFS. The smaller check passed on retry with the same
timeout. MinIO reset a connection in an earlier tmpfs trial. The tables
include only complete runs. These are local results with no production
traffic or remote S3 measurement.

### Disk-backed RustFS without simulated delay

**Keep client batching as the default.** With a **120 s request
timeout** in the benchmark, two 256-key batches in flight shortened
the longest individual delete but increased append p99 and reduced
compaction throughput in all four rounds. Across the
[eight completed trials](receipt-delete-pair.csv), append p99
rose **55%** and throughput fell **28%**. The longest delete still
exceeded 30 seconds in two of four bounded trials and in all four
control trials.

| Keys/request | Peak in flight | Deletes/trial | Longest delete (s) | Appends | p95 (s) | p99 (s) | Max (s) | Receipts/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 (client) | 3 | 4 | 80.73 | 570 | 0.82 | 4.37 | 7.59 | 37.65 |
| 256 | 2 | 9 | 35.45 | 585 | 1.59 | 6.78 | 9.12 | 27.23 |

Both settings deleted one obsolete root. The client sent three
concurrent requests for the 2,048 receipts. The median time from
the first delete to the last response headers was 44.7 seconds
with client batching and 76.3 seconds with eight requests sent
two at a time. Of 510 appends over 250 ms, 504 began while a
delete was active.

The [paired benchmark](README.md#receipt-delete-batch-sizes)
ran against RustFS 1.0.6 on loopback with a fresh bucket on Btrfs.
One producer appended 1 KiB records sequentially while the compactor
retired receipts over a base of 16,384 archived keys. Both settings
used 16 concurrent receipt reads. Only the delete settings changed
within a run. The client chose its own batches in the control,
which ran first in rounds one and four.

**Three runs stopped at the client's 30 s request timeout.** At 2,048
receipts, a DeleteObjects request timed out in trial four of the first
run and trial one of the second. At 512 receipts, a delete timed out
in trial four. All three failures occurred with client batching.
The test stops on the first failure, so the two settings had unequal
exposure. These runs are excluded from the latency and throughput
comparison.

The shared host had 16 logical CPUs. Its one-minute load average ranged
from 30 to 78 when sampled every ten seconds. The control rose from
22 to 61 receipts/s across the four rounds as load fell. These
measurements describe one busy local server.

The table pools all 1,155 append durations, including the last
acknowledgement in each trial. Rates divide total receipts by total
compaction time. Seed uploads, replay, receipt retries and cleanup
ran outside the timer. Every completed trial verified archived
positions and reopened the log to check replay and retries.

### Isolated receipt deletes

**A single RustFS DeleteObjects request exceeded 30 seconds with no
active writer or compactor.** All four requests for 1,000 existing
receipts on Btrfs took 39.83 to 60.72 seconds. After verifying an
empty listing, repeating each request took 1.84 to 5.30 seconds.
The same benchmark on tmpfs finished every request in under 3.30
seconds. WAL concurrency and HTTP retries were unnecessary to
reproduce the slow requests on this host.

| Storage | Keys/request | Existing median (s) | Existing range (s) | Absent median (s) |
| --- | ---: | ---: | ---: | ---: |
| Btrfs | 256 | 11.82 | 8.95 to 15.35 | 0.72 |
| Btrfs | 1,000 | 41.14 | 39.83 to 60.72 | 3.27 |
| tmpfs | 256 | 0.56 | 0.52 to 0.88 | 0.67 |
| tmpfs | 1,000 | 1.96 | 1.88 to 2.22 | 2.63 |

The [isolated benchmark](README.md#isolated-receipt-deletes) ran on
loopback RustFS 1.0.6 with a fresh bucket for each run. Runs 1 to 4
of the [measurements](receipt-delete-isolated.csv) used Btrfs,
tmpfs, tmpfs and Btrfs in that order. Each row above covers four
requests for existing receipts and four repeats for absent receipts.
The test timed one request at a time with a 120 s timeout, no added
delay and exactly one HTTP attempt per call.

**The host was busy throughout.** Outside work used an estimated
95% to 97% of the 16 logical CPUs across the four runs. The sampled
one-minute load average ranged from 38 to 63.

#### Follow-up under lower load

Later untraced runs on the same Btrfs volume finished all
1,000-key requests below the usual 30 s deadline. These runs
are separate from the comparison with tmpfs.

| Run | Outside CPU | NVMe busy before / after | 1,000 existing keys (s) | 256 existing keys (s) |
| ---: | ---: | ---: | ---: | ---: |
| 7 | 19.2% | 88% / 89% | 13.98, 15.21 | 5.55, 4.40 |
| 8 | 13.0% | 31% / 26% | 2.67, 2.68 | 2.29, 0.79 |
| 9 | 11.8% | 1% / 12% | 2.49, 3.05 | 0.92, 0.76 |
| 10 | 15.6% | 2% / 13% | 2.59, 2.79 | 0.67, 0.78 |
| 11 | 15.5% | 5% / 3% | 2.64, 2.74 | 1.08, 1.17 |
| 12 | 24.7% | 7% / 5% | 3.58, 2.81 | 1.35, 0.98 |

Device activity comes from the NVMe busy counter over five to ten
seconds immediately before and ten seconds after each run. Those
samples exclude the test itself. CPU and disk activity both changed,
so the results cannot separate their effects. Runs 9 and 10 began
after a sample below 10% CPU and device activity. Outside CPU use
exceeded 10% over every full run. Idle latency remains unmeasured.

#### Filesystem syncs during deletion

Runs 5 and 6 traced `fsync` and `fdatasync` on the RustFS process.
When 1,000 receipts existed, both filesystems saw about seven sync
calls per key. On Btrfs, at least one sync was active for **74%**
of request time, compared with **3%** on tmpfs. With the keys already
absent, the same requests overlapped only 23 to 39 calls in total
per request.

| Storage | Existing keys | Sync calls per request | Time with a sync active |
| --- | ---: | ---: | ---: |
| Btrfs | 256 | 1,810 to 1,828 | 65.3% |
| Btrfs | 1,000 | 7,033 to 7,053 | 73.9% |
| tmpfs | 256 | 1,795 to 1,813 | 3.8% |
| tmpfs | 1,000 | 7,003 to 7,024 | 2.8% |

Each row divides the total time covered by sync calls by the
duration of two requests. Concurrent syncs count once. These calls
include background activity. The overlap points to sync latency as
a contributor but cannot quantify how much delay it caused. Tracing
added overhead and outside CPU use differed between the Btrfs and
tmpfs runs (97% and 67%). The latency table above excludes both
traced runs.

Check sync latency and other disk traffic on the RustFS host before
changing WAL concurrency. Smaller requests can help keep individual
calls under a deadline. They can also extend the full delete phase,
as in the [concurrent append comparison](#disk-backed-rustfs-without-simulated-delay).

#### What RustFS syncs for each receipt

**Every existing receipt required seven syncs in the traced bulk
deletes.** Changing the request size from 1,000 to 256 keys left
that count unchanged. Two additional [pathname traces](README.md#trace-deletion-by-pathname)
matched 35,168 calls to 5,024 receipts across Btrfs and tmpfs.
Repeating the eight requests after the keys were gone produced
zero matching calls.

| RustFS 1.0.6 recovery step | Files and directories synced | Calls per key |
| --- | --- | ---: |
| [Prepare](https://github.com/rustfs/rustfs/blob/de9009d882644effc2628e777650025c3d8e7c65/crates/ecstore/src/disk/local/delete_recovery.rs#L1564-L1641) | Sync the metadata backup (`xl.meta.bkp`), the journal (`delete-prepared`) and their staging directory. Rename that directory into place and sync the object's directory. | 4 |
| [Commit](https://github.com/rustfs/rustfs/blob/de9009d882644effc2628e777650025c3d8e7c65/crates/ecstore/src/disk/local/delete_recovery.rs#L2928-L2943) | Sync a temporary marker, rename it to `delete-quorum-committed` and sync the transaction directory. | 2 |
| [Clean up](https://github.com/rustfs/rustfs/blob/de9009d882644effc2628e777650025c3d8e7c65/crates/ecstore/src/disk/local/delete_recovery.rs#L3137-L3168) | Remove the prepared journal and sync the transaction directory again before removing the commit marker. | 1 |

The file calls used `fdatasync` and the directory calls used `fsync`.
Several keys shared a transaction ID. The analyzer followed the renames
for each key and used journal removal to distinguish the two syncs on
the same directory. The [per-request results](receipt-delete-syncs.csv)
list 6 to 25 additional syncs per existing-key request separately.

Across the four requests for existing keys on each filesystem, a
receipt sync was active for **76.0%** of elapsed time on Btrfs and
**4.0%** on tmpfs. Those shares divide total `receipt_active_us`
by total `elapsed_us` and count concurrent calls once.

| Storage | Keys/request | Prepare active | Commit active | Cleanup active | Any receipt sync active |
| --- | ---: | ---: | ---: | ---: | ---: |
| Btrfs | 256 | 23.5% | 55.3% | 7.8% | 80.9% |
| Btrfs | 1,000 | 36.9% | 32.2% | 21.1% | 73.8% |
| tmpfs | 256 | 1.3% | 1.3% | 0.4% | 3.1% |
| tmpfs | 1,000 | 2.4% | 1.3% | 0.4% | 4.2% |

Each row covers two requests. Different keys can be in different
phases at the same time, so the three phase shares overlap. The
server was busy and pathname tracing added overhead. Overlap alone
cannot predict the speedup from removing a call.

These observations apply to small inline receipts on this local
RustFS build. We checked whether the [single-key hard link](https://github.com/rustfs/rustfs/blob/de9009d882644effc2628e777650025c3d8e7c65/crates/ecstore/src/disk/local/delete_recovery.rs#L2617-L2644)
could replace the synced backup. In a separate two-key trace we
wrote one inline object under relaxed durability, switched the
bucket to strict and wrote the other. The first PUT issued no file
sync for its metadata. The second did. Bulk deletion synced both
backups. [RustFS can change durability per write](https://github.com/rustfs/rustfs/blob/de9009d882644effc2628e777650025c3d8e7c65/docs/operations/durability-modes.md#L50-L81).
A hard link alone cannot establish that the original bytes were
synced before a strict delete.

In a local process-crash check, we stopped RustFS during a 12-key
bulk delete after one key had published its prepared journal. All
12 objects reopened with their exact bytes. We repeated recovery
on a copy of the stopped server's data after replacing that key's
backup with a hard link to its still-live metadata. Recovery also
succeeded. This exercises the recovery reader on an offline fixture.
It does not test a modified writer or loss of the machine's page cache.

## Concurrent receipt compaction

Reading up to four siblings at once reduced median publication time by
**37% for one compactor** and **21% for two**. With the new read width,
one compactor published more unique keys per second than two competing
on the same prefix. Schedule one job per prefix when possible.

| Compactors | Sibling reads at once | Unique keys | Median ms | Unique keys/s | HTTP GETs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 8,192 | 767.1 | 10,680 | 48 |
| 1 | 4 | 8,192 | 481.9 | 16,999 | 48 |
| 2 | 1 | 12,288 | 1,066.8 | 11,518 | 101 to 103 |
| 2 | 4 | 12,288 | 842.1 | 14,592 | 103 |

The [publication benchmark](README.md#concurrent-receipt-compaction)
started each trial with empty caches and a fresh root over the same
million-key base. Both widths used the new run filters. Two workers
each submitted 8,192 keys, including 4,096 in common. Each raced to
update the same manifest. All 20 trials preserved the exact union of
keys, payloads and positions and a sampled historical position.
Times include publication retries and deletion of obsolete archive
objects. Listing, fetching and retiring individual receipts are excluded.

The [raw results](receipt-compaction.csv) cover five trials per case,
alternating read widths. Each pair favored four reads. The release
build used the allocation counter, loopback RustFS 1.0.6 on tmpfs
and 5 ms of simulated round-trip delay per HTTP request. The shared
host was busy. Use the results to compare the two widths on this
workload. Production throughput will depend on contention and latency.

### Compaction CPU and allocations

The [in-memory profile](README.md#compaction-cpu-and-allocations) compared
the previous serial checks and Bloom filters with both changes together.
The [per-trial totals](receipt-compaction-profile.csv) cover two runs of
three trials for each version, reversing the run order the second time.
Both release executables ran on the same logical CPU. Each row below
uses the median of six trials per version.

| Workload | Previous CPU ms | New CPU ms | Change in bytes allocated | GETs in both |
| --- | ---: | ---: | ---: | ---: |
| Eight groups of 1,024, shared cache | 102.1 | 98.2 | +1.2% | 66 |
| Eight groups of 1,024, fresh cache | 130.5 | 136.3 | +0.4% | 283 |
| Eight groups of 8,192 and seven idle steps | 1,679.6 | 1,605.3 | +0.4% | 529 |

The full staged merge used 4.4% less thread CPU. Small groups with
fresh caches used 4.5% more. CPU measurements for the small groups
overlapped across trials. Allocation totals include temporary filter
construction and batched reads. They exclude input generation.

## Distributed receipt updates

### Packed row merges and directory reuse

On a million-key base, compaction used **69.2% less thread CPU time**
over a complete staged merge. Allocation requests fell 87.7% and total
bytes requested fell 53.9%. Updating a packed base page now copies
sorted runs of verified rows directly. Previously the compactor rebuilt
an ordered map of hex keys and payloads and encoded it again on output.

| Workload | Version | CPU ms | Allocations | Requested bytes | GETs | Bytes read |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Staged merge | Previous | 5,593.12 | 2,621,428 | 890,948,721 | 715 | 139,780,624 |
| Staged merge | Current | 1,724.77 | 322,001 | 410,633,575 | 529 | 128,997,503 |
| Eight small groups | Previous | 131.88 | 42,060 | 62,330,231 | 283 | 20,955,263 |
| Eight small groups | Current, cache disabled | 134.79 | 40,933 | 62,534,999 | 283 | 20,935,151 |
| Eight small groups | Current, cache shared | 103.77 | 24,189 | 21,181,143 | 66 | 8,410,305 |

The staged workload added eight groups of 8,192 new keys and finished
with seven idle steps. Those last seven steps read the same 279 objects
in both versions. Their median CPU time dropped from 4,029 to 643 ms.
This isolates the cost of rewriting pages from the reduction in GETs
during earlier duplicate checks.

The small groups each added 1,024 keys. The first cold group still
needed 35 GETs. All 31 base directories fit in the writer's 32 slots
and stayed unchanged, saving 31 GETs in each of the next seven groups.
Without that reuse, CPU time and requested bytes rose slightly. Larger
trees can evict directories between groups. The free compaction function
also starts each call with an empty cache.

The [Linux profile](README.md#compaction-cpu-and-allocations) ran the
previous release build followed by the revised one on logical CPU 3
on a busy host. Each metric is the median of three trial totals from
the [per-step measurements](receipt-profile.csv). The in-memory test
measured only the archive merge, including storage operations and the
counting allocator. It excluded input generation, receipt retirement,
manifest updates and verification probes. Requested bytes include the
new size of reallocations and measure cumulative allocation volume.
CPU time excludes scheduling delays. These results do not predict
end-to-end S3 latency.

### Maintaining smaller leaf directories

The [eight-link layout](#smaller-directories-above-the-leaves) read
**29.8% fewer bytes** over eight groups of 8,192 new keys. It saved
83 GETs and added 26 PUTs. Total bytes written grew by less than 0.5%.
Keeping 14 bits per key in the new leaf directories reduced false
positives during duplicate checks. Run filters stayed at 11 bits per
key to limit the cost of reading the root.

| Groups | Packed layout | Peak bytes read | Total bytes read | GETs | Total bytes written | PUTs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | Previous | 24,754,932 | 199,026,341 | 798 | 89,977,904 | 592 |
| 8 | Current | 19,769,495 | 139,780,824 | 715 | 90,378,406 | 618 |
| 16 | Previous | 24,754,939 | 379,056,073 | 1,914 | 184,708,466 | 1,175 |
| 16 | Current | 19,769,493 | 282,293,729 | 1,850 | 185,417,913 | 1,233 |

Small batches can require more GETs. On the initial million-key tree,
1,024 new keys touched all 31 leaf directories, up from 16. Total
GETs rose from 22 to 35 even as read volume fell from 2,905,915 to
2,688,065 bytes. A full group of 8,192 keys saved enough page reads
to offset the extra directories, going from 51 to 47 GETs and from
11,547,461 to 6,263,711 bytes.

The [paired benchmarks](README.md#distributed-receipt-updates) used
the same release build, synthetic keys and local filesystem on tmpfs.
Both included seven idle steps after the last group to finish merging.
The [per-step results](receipt-fanout-cycle.csv) count archive object
I/O, excluding verification probes after each step, individual receipts,
manifest updates and deletion. The reuse counters refer to the current
layout. The file also includes the direct and single-merge controls.

### Reusing pages during a staged merge

Reusing pages and directories fetched during duplicate checks cut peak
read volume **17.5%** on a million-key tree. An eight-group cycle saved
19 GETs and 2.6% of total bytes read. With 16 consecutive groups, later
duplicate checks overlapped pending ranges. That run saved 106 GETs and
5.7% of total bytes read. The number of PUTs stayed the same in every
step.

| Groups | Reuse | Peak bytes read | Total bytes read | GETs | Peak bytes written | Total bytes written | PUTs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | Off | 30,019,976 | 204,291,408 | 817 | 14,308,642 | 89,977,929 | 592 |
| 8 | On | 24,754,938 | 199,026,396 | 798 | 14,308,645 | 89,977,948 | 592 |
| 16 | Off | 30,019,972 | 401,789,380 | 2,020 | 15,081,713 | 184,708,456 | 1,175 |
| 16 | On | 24,754,939 | 379,056,050 | 1,914 | 15,081,709 | 184,708,425 | 1,175 |

The [before and after runs](receipt-reuse.csv) used optimized builds
on tmpfs with the same synthetic keys. Each group added 8,192 keys.
Both workloads included seven idle steps to finish the last merge.
The benchmark counts archive object I/O, excluding manifest updates,
individual receipts, deletion and position checks. Fresh object nonces
account for small differences in sizes. The direct and single-merge
controls showed no change in GET counts.

The compactor retained at most 8,358,855 bytes (7.97 MiB) of verified
buffers in any step. Across all 54 steps the recorded reuse counts
matched the difference in GETs between builds. Linux peak process RSS
was 274,860 KiB before and 274,932 KiB after. Both measurements include
building the million-key tree, so they cannot isolate the memory cost
of an individual merge.

Compared with merging all runs in one step, that eight-group
cycle read 68.5% fewer bytes at peak and 9.4% more bytes in total.
Peak writes fell 82.0% and total writes rose 7.3%.

### Staging the merge before page reuse

Staging the merge across eight sorted key ranges **cut peak bytes
written per step by 82.0% and peak bytes read by 61.8%** compared
with merging all runs at once. The completed cycle wrote 7.3% more
bytes and read 12.3% more. Peak PUTs fell from 525 to 83 and peak
GETs from 276 to 114.

| Policy | Steps | Peak bytes written | Peak bytes read | Total bytes written | Total bytes read | PUTs | GETs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Update the tree every group | 8 | 79,341,718 | 78,732,459 | 617,674,006 | 612,753,315 | 4,200 | 3,937 |
| Merge all runs at once | 8 | 79,341,719 | 78,688,510 | 83,869,773 | 181,856,592 | 546 | 707 |
| Merge one range per step | 15 | 14,308,634 | 30,019,969 | 89,977,955 | 204,291,400 | 592 | 817 |

Each policy started with the same compact million-key tree and ingested
eight groups of 8,192 new keys. Both buffering policies kept the first
seven groups in runs. On the eighth, the staged policy updated the
lowest key range in the tree and wrote the other seven as searchable
runs. The totals include
all seven subsequent steps with no new keys. Each wrote 9.9 to 10.3 MB.
All three policies ended with 1,065,536 keys and no remaining runs.

The [per-step results](receipt-ranges.csv) include a sustained trial
with 16 successive groups. It finished the first merge during group
15 and started the next during group 16. Seven more steps emptied
the queue. Peak writes reached 15,081,713 bytes. A step covers one
group or one idle advance. A single `compact_receipts` call can
process multiple groups, and uneven key distributions can change
the number of leaves a step touches.

The [optimized benchmark](README.md#distributed-receipt-updates) used
a local filesystem on tmpfs. It counted archive object I/O during the
merge, excluding verification, individual receipts, manifest publication
and deletion. It sampled positions after each step. The extra steps
also require additional manifest updates in a live log.

The initial tree held 74,421,027 bytes in 262 objects, 52.2% smaller
than the earlier JSON tree. In the [earlier single merge](receipt-cycle.csv),
the compact archive read 63.4% fewer bytes and wrote 52.1% fewer than
the same policy on JSON. Random nonces cause small differences in size.

### Single updates to a compact tree

Each isolated trial started at the same million-key root. All four
updates replaced only the root. The 8,192-key trial wrote two leaves
and a root, and read 11.5 MB to check for existing receipts.

| New keys | GETs | Bytes read | PUTs | Bytes written |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2 | 89,088 | 2 | 3,006 |
| 16 | 9 | 712,097 | 2 | 5,360 |
| 1,024 | 22 | 2,905,917 | 2 | 78,756 |
| 8,192 | 51 | 11,547,463 | 3 | 612,050 |

### Earlier JSON results

Over a full cycle, sorted runs **reduced bytes written by 86.4% and
bytes read by 61.3%**. Each policy started at the same million-key
archive and ingested the same eight disjoint groups of 8,192 new keys.
The benchmark sampled old and new positions after each group and
verified that the final generation had no remaining runs.

| Merge policy | GETs | Bytes read | PUTs | Bytes written |
| --- | ---: | ---: | ---: | ---: |
| Update the tree every group | 3,937 | 1,281,478,176 | 4,200 | 1,291,807,899 |
| Buffer runs, merge at 65,536 keys | 903 | 496,449,971 | 546 | 175,273,343 |

The first seven groups together wrote 9,304,845 bytes with runs. The
eighth group merged them into the tree and wrote 165,968,498 bytes.
Budget for that peak when scheduling compaction. These totals cover
archive objects on a local filesystem. They exclude verification,
individual receipt I/O, manifest publication and deletion. They also
exclude the cost of checking run filters on the append path.

#### Single updates

The [local filesystem benchmark](README.md#distributed-receipt-updates)
hashes sequential operation IDs with SHA-256 to distribute updates across
a million-key tree. Each isolated trial starts at the same bulk-loaded
root, with 262 objects totaling 155,639,081 bytes. A new run replaces
only that root. A group of 8,192 keys writes two leaves and the new
root. Checking for previously archived receipts still reads 50.1 MB.

| New keys | GETs | Bytes read | PUTs | Bytes written |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2 | 108,398 | 2 | 3,001 |
| 16 | 10 | 1,498,636 | 2 | 5,356 |
| 1,024 | 28 | 8,641,394 | 2 | 163,299 |
| 8,192 | 94 | 50,102,027 | 3 | 1,286,663 |

These trials checked every new key and 100 historical positions. Random
object nonces can change JSON sizes slightly.

#### Immediate tree updates

In the earlier baseline, merging 1,024 new keys rewrote 258 of 262
objects. The full group replaced every object. The initial leaves are
nearly full, so many split in the last trial. Incrementally built trees
can have different occupancy and depth.

| New keys | Objects replaced | Objects written | Bytes replaced | Bytes written |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 3 | 736,614 | 736,767 |
| 16 | 24 | 24 | 10,293,765 | 10,296,257 |
| 1,024 | 258 | 258 | 153,126,234 | 153,286,222 |
| 8,192 | 262 | 525 | 155,639,067 | 156,983,449 |

## Receipt storage and recovery

Before shared pages, the [RustFS benchmark](README.md#replay-and-receipt-costs) wrote 256
fragments with 16 independently keyed records each. [Online compaction](../docs/operations.md#compact-completed-receipts)
replaced 4,096 receipt objects totaling 967,823 bytes with a 299,029-byte
page and a 5,847-byte root. That reduced receipt storage by **68.5%**
to 304,876 bytes. Reopening cost two GETs. Retrying the first record
returned position 1 with two more GETs. Repeating the retry on the same
writer made no requests.

The merge used 4,097 GETs, five LISTs, three PUTs and five bulk deletes.
It took 48.3 seconds in a debug build on a busy host with loopback
RustFS 1.0.6 on tmpfs. The 5 ms injected delay applied only during replay.
The [million-key measurements](#distributed-receipt-updates) isolate
archive updates from the cost of loading and retiring individual receipts.

### Earlier flat index prototype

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
