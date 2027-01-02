# Operating s3wal

- [Open a log and resume a reader](#open-a-log-and-resume-a-reader)
- [Choose a writer profile](#writer-profiles)
- [Retry a write safely](#retry-a-write-safely)
- [Collect old records](#garbage-collection-and-recovery)
- [Monitor a log](#monitor-a-log)
- [Understand the storage format](#storage-format)

## Open a log and resume a reader

Use one prefix per log, such as `tenant/orders`. The prefix must be a
nonempty relative path. Leading, trailing or repeated slashes, control
characters, and `.` or `..` path segments are invalid. Keep logs in separate
prefixes such as `tenant/orders` and `tenant/events`. Avoid nesting one
log inside another.

Use `s3wal::open(store, prefix).await?` to open or create a log.
Use `s3wal::builder(store, prefix).open_existing().await?` when a missing
log should return `Error::UninitializedLog`. Both return a `Writer`.
Call `writer.reader()` for an independent `Reader` without another GET.
Use `let info = reader.info().await?;` to read the retained range
`info.oldest_position..info.next_position` and `info.storage_format`
from a single manifest. Each individual accessor on `Reader` fetches a
fresh manifest, so separate calls may observe different publications.

For low-level operations, use both factories from
`s3wal::low_level::create_s3_factories`.
Readers, writers, collectors and imports require the same prefix and the same
underlying `Arc<dyn ObjectStore>`. Two clients configured for the same
bucket count as different stores. A mismatch returns
`Error::MismatchedLogTarget`. Both low-level methods `LogReader::new` and `LogWriter::reader(options)`
return a `Result` so callers can handle a mismatch before updating a cursor.

The backend must support atomic create, conditional updates using ETags, and
read-after-write consistency. Configure encryption on the bucket or client.
The optional attributes in the low-level writer API apply to fragment uploads.

Use `log.replay_from(position)` for a finite stream. It includes the
requested position and stops at the end of the manifest fetched on the
first poll. A fresh log starts at position 1. Save `record.checkpoint()`
with the state produced by applying the record.

Use `log.tail_from(position)` to resume from that checkpoint and then
follow new writes. Use `log.tail().await?` to capture the current end
and follow only later writes. An idle tail uses conditional manifest
requests with a delay that grows from 25 ms to 1 s. It reuses a changed
response and stops polling when dropped. All three methods also work on
the read-only `Reader`.

Read with `futures::TryStreamExt::try_next`. The stream checks each fragment
against the manifest and delivers records in order. Errors end the
stream. A start before the oldest retained position returns
`Error::GarbageCollected`. If collection replaces a snapshot while keeping
the requested range, replay can follow the replacement. Finite replay
still stops at its original end. Replay does not pin data. Keep a cursor
for a slow consumer so collection cannot remove unread fragments.

Call `reader.into_low_level()` for fragment scans and scrubbing.
The lower-level `scan` API returns fragments starting with the fragment that contains the
requested position. `read_records` returns the whole fragment. When
resuming in the middle of a batch, skip records before the next position
you need. Use `Limits` to bound work on long logs. A record limit of zero
selects no fragments. A positive limit includes the whole fragment
containing the last requested record. Pass a flag initialized to `false`
to `scan_with_cache`. It sets `short_read` if a limit leaves any later
fragments unread. A file limit of zero skips all snapshot reads. A byte
limit still returns the first matching fragment if it alone exceeds the
budget. The reader stops traversing the tree once the limit is satisfied.
Use an unlimited scrub to verify the entire retained range.

Use `s3wal::open_reader(store, prefix).await?` for replay with read-only
credentials. It returns `Error::UninitializedLog` for a missing manifest.
Only opening a writer can recover an unpublished upload.

### Copy or bootstrap a log

Import `copy` and `LogWriter` from `s3wal::low_level`. Pass a low-level
reader to `copy`. An initialized empty log is a valid copy source. If the source manifest
is missing, `copy` returns `Error::UninitializedLog` and leaves the destination
untouched. Retry with the same destination once the source is available.

Copy reads one fixed source manifest and includes the whole fragment
containing the requested offset. Keep a cursor at that offset until copy
finishes if collection can run concurrently. Copy reads up to 256 fragment
descriptors per page and transfers up to eight fragments or 4 MiB of
encoded data per batch. A larger fragment travels alone. Decoded records
and upload buffers add to memory use. The importer builds snapshots using
the destination rollover settings before publishing the root.

Use a fresh destination prefix and the paired factories returned by
`create_s3_factories`. For a nonempty import, `copy` and
`LogWriter::bootstrap` reserve the destination by creating
`manifest/MANIFEST` with a unique binary reservation marker. If the
key already exists, the import returns `Error::AlreadyInitialized`
before uploading any fragments. Empty imports create the final manifest
directly.

Readers and writers see `Error::InitializationIncomplete` until the
importer replaces the marker using its ETag. If an import is interrupted,
check the destination with `open_reader`. The final update may have
succeeded even if its reply was lost. If the importer has stopped and
the marker remains, retry with a fresh prefix. Leave the marker in place
so delayed uploads cannot be recovered as ordinary appends.

If a custom `MarkDirty` hook fails after a fragment upload, the importer
returns `Error::InitializationIncomplete` and leaves the marker in place.
Bootstrap also accepts a separate notification hook that runs after
publication. If that final hook fails, the log is already readable.

### Validate an append with a fragment pin

Use `let log = writer.into_low_level();` to access the underlying writer.
Call `log.acquire_fragment_pin(reserved_bytes).await?` before validating
an ordinary append. Reserve enough bytes for all its records. Submit the pin
with `append_many_with_options` or drop it to let the batch proceed.

The pin captures the local fragment start. Keyed appends and other writers
can still publish. If the writer observes a later start before assigning
the batch, submission returns `Error::LogContentionRetry`. Acquire a fresh
pin and repeat validation. An incompatible start during pin acquisition
or admission returns `Error::Backoff`. Rejecting an admission predicate
leaves the other pins and queued requests intact.

Recovery replaces the writer that issued the pin. Submitting an old pin
returns `Error::LogContentionRetry` and leaves the recovered writer's queue
intact. A collection attempt with no cursor returns `Error::NoSuchCursor`
and leaves existing pins usable.

### Drain a shared writer

`log.flush().await?` waits for previously admitted calls and detached
uploads on this handle. `log.shutdown().await?` also stops its worker
and rejects later appends on every shared reference. It is safe to call
shutdown more than once. If you own the writer, `log.close().await?`
consumes it and performs the same drain. Drop or submit outstanding
low-level fragment pins before any of these calls. Keep each append
result. A barrier cannot resolve a cancelled request or an unknown outcome.

## Writer profiles

Choose a profile when opening the writer. The default is `Profile::Latency`.

| Profile | Use it for | Scheduling |
| --- | --- | --- |
| `Latency` | Sequential appends and interactive requests | Starts the first eligible fragment immediately. |
| `Throughput` | Concurrent producers sharing one writer | Briefly holds the next fragment open for returning producers. |
| `MultiWriter` | Independent writers competing for one log | Gives other writers time to catch up after four published fragments. |

For example, to share a writer across concurrent producers, replace the
call to `s3wal::open` in the [quick start](../README.md#try-it-locally)
with the following call.

```rust
let log = s3wal::builder(Arc::new(store), "orders")
    .writer_id("writer-1")
    .profile(s3wal::Profile::Throughput)
    .open()
    .await?;
```

All three profiles use the same conditional writes, durability checks,
and storage format. You can reopen a log with another profile. The choice
belongs to the writer and is never persisted in the log.

### How batching works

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
results](../benchmarks/results.md#sustained-producers) and [mixed traffic](../benchmarks/results.md#mixed-traffic)
for the trade-off.

Prefer sharing one writer when possible. If each process needs its own
writer for the same log, try `MultiWriter` on each. The pause before the next
fragment lasts as long as the previous upload and publication, capped at
250 ms. It overlaps idle time and does not delay the completed append's
acknowledgment. A batch counts as one fragment. Reopening resets the count.
It can reduce long waits, but it does not guarantee fairness. It can cost
more requests and reduce throughput for a lone writer.

### Sharing and partitioning

A writer serializes keyed publications. `Throughput` can combine concurrent
`append_once` calls on that handle into groups of up to 16 keys and 1 MiB
including key bytes. It admits 32 calls to the coalescing queue. Larger
calls use the single-key path. If the task driving the upload disappears,
waiting callers reconcile their own keys. Cancelling an operation can still
leave a committed record.

If you only need order within an account, give each shard a distinct prefix.
The [partitioned example](../examples/partitioned.rs) routes accounts using
SHA-256. Keep the mapping stable. A retry sent to a different prefix can
duplicate a write. Save a separate checkpoint for each shard and coordinate
a cutover before changing the mapping. There is no ordering across shards.

### Resource limits

- Each `Storage` and its clones share 64 concurrent store operations. Separate
  calls to `open` create separate pools. The underlying SDK can retry or split
  an operation into multiple requests.
- A stalled ordinary writer applies `Error::Backoff` when its waiting queue
  reaches 8,192 requests or the next request exceeds the 64 MiB buffer budget.
  Existing pin reservations and a single large request in an empty queue
  can exceed these bounds. Keep caller concurrency and individual record
  sizes bounded. Waiting futures still own their inputs.
- Replay fetches up to four fragments in order, budgeting 4 MiB of encoded
  data per group. A larger fragment runs alone. Replay waits for the group
  to finish before yielding its first record, so a paused consumer holds no
  storage permits between records. Decoded rows and in-flight buffers
  require additional memory. Dropping the stream stops prefetch.
  Replay streams sharing a reader or writer reuse up to 512 snapshots
  within an estimated 4 MiB per log handle. Scrub and receipt recovery
  bypass the automatic replay cache. Fragments are verified on every read.
  A reader does not pin data against collection. Advance the consumer cursor
  only after saving a durable checkpoint.

### Low-level configuration

For low-level factories, construct `LogWriterOptions::from(profile)` and
pass the same options to the factories and writer. The serialized options
are `{"profile":"latency"}`, `{"profile":"throughput"}` or
`{"profile":"multi_writer"}`. An empty object selects latency. Unknown fields are
rejected. See [profile benchmarks](../benchmarks/results.md#profile-benchmarks)
for trade-offs.

`CursorStoreOptions::concurrency` defaults to 10. Set it to a
`NonZeroUsize` in Rust or a positive integer in JSON. Use 1 to serialize
cursor reads and writes. The store caps larger values at Tokio's
`Semaphore::MAX_PERMITS`.

On a low-level writer, `writer.reader(options)` applies `LogReaderOptions::throttle` to that
reader's manifest and snapshot reads. Other readers keep their own settings.
For example, `{"throttle":{"throughput":500,"headroom":25}}` reserves
25 operations per second for retries. `ThrottleOptions::headroom` defaults
to 1,500 and takes a `NonZeroUsize` in Rust or a positive integer in JSON.
Metadata reads allow up to three retries with at most 60 seconds of
backoff before each retry. Storage client timeouts apply separately.

## Retry a write safely

When you need to retry after a timeout or restart, choose a stable key
before the first attempt. Two writers can submit the same operation.

```rust
let position = log.append_once("order-42-paid", b"order-42 paid".to_vec()).await?;
```

Retry an I/O or contention error with the same key and the same bytes.
The first successful claim reserves the key for that payload within the
log prefix. A different payload returns `Error::IdempotencyConflict`.
Empty keys are rejected. A key protects one append. Consumers still need
to checkpoint their own side effects.

Each key has a receipt row in a [shared page](DESIGN.md#retry-identity-and-receipts)
under `idempotency/claims/`. The writer claims the row before uploading.
After publication it stores the answer in that page or in an immutable
[batch receipt](#compact-completed-receipts) under `idempotency/groups/`.
Compaction moves both forms of completion to the archive.

A pending receipt fixes the payload digest, position, sequence number,
timestamp and upload ID. Before completing or moving a pending claim
based on a published fragment, the writer verifies its byte length,
record range and checksum against the manifest. A mismatch returns
`Error::CorruptFragment`. If the upload ID matches but the timestamp
or record contents contradict the receipt, the writer returns
`Error::InvalidReceipt`. Both errors leave the claim pending.
A verified different winner permits a move. On v6 a
[retired slot](#when-collection-overtakes-a-retry) can also prove that a
still-pending key lost. Ordinary appends keep their usual batching and
make no receipt requests.

Every profile reads a fresh manifest before proposing a new claim.
This keeps a writer that was idle during collection from reserving an
already retired slot. If the archive changed, the writer checks for a
completed key before writing the claim. A fresh single key normally
takes four conditional PUTs and two manifest GETs. The second GET is
conditional and checks for compaction or a peer's publication during
the claim. If a peer took the slot, the writer verifies the winning
fragment before moving the claim.

If another upload occupies the same slot, `MultiWriter` gives the owner
time to publish a snapshot and manifest. It waits twice the duration of
the failed create, capped at 50 ms per conflict, then checks the manifest
ETag with a conditional GET. A displaced group reuses the returned
manifest to locate the winning upload. If the ETag still matches, the
writer helps publish the fragment with a
conditional write. This can [reduce redundant requests](../benchmarks/results.md#competing-manifest-writes)
at the cost of a delay when the other writer has stopped.

If a keyed append has already moved to another slot and loses again,
a changed manifest ETag triggers a [random pause](../benchmarks/results.md#backoff-after-repeated-slot-losses)
before `MultiWriter` reconciles the occupied slot. The writer samples from zero to
twice the duration of the failed fragment PUT after one move. Each
additional move doubles the window up to 16 times the PUT duration,
with a ceiling of 250 ms per pause. The first conflict and recovery
of an orphan with an unchanged ETag incur no extra delay.

### Admission for keyed writers

`MultiWriter` uses short-lived tickets under `admission/`. With more
than 16 candidates left to claim, the first wide batch joins the queue
before claiming pages. This [reduces competition at startup](../benchmarks/results.md#queueing-before-wide-claims).
Smaller writes use tickets after signs of contention. For a single
producer, use `Latency` to avoid ticket requests.

After a solo wide batch succeeds on its first attempt, the same handle
can [skip the next ticket PUT and DELETE](../benchmarks/results.md#checking-for-an-idle-queue).
It lists the queue in parallel with its fresh manifest GET. The queue
must be empty and the tail must still equal the end of its own batch.
If either check fails, the writer discards the reads, takes a ticket
and reads the manifest again after admission. A new writer can still
arrive after the check. If it wins the slot, the original writer can
queue before moving its claims.

Writers use LIST to find their place in the queue.
As they move forward, they estimate how long a turn takes and space
out checks based on the number of tickets ahead. A writer with just
one ticket ahead waits 2 ms before each HEAD of that ticket. This
[increased throughput in local tests](../benchmarks/results.md#separating-conditional-reads-and-ticket-polling)
at the cost of more requests. The writer rechecks the order with LIST
before advancing or clearing a stalled ticket.

All HEAD requests for that predecessor share a two-second deadline
from the first LIST that returned it. If a HEAD is still pending then,
the writer cancels the read and lists the queue again. The timeout
alone never triggers a prefetch or ticket deletion. The following
LIST can still take longer than two seconds.

When HEAD reports that the ticket is gone, the waiting writer can
fetch the manifest and check receipts during that final LIST. If an
older ticket appears, the writer discards those reads and waits.
Claims, fragment creation and manifest publication still follow the
queue check. After publication, a standalone keyed write releases its
ticket while saving the final receipt. It waits for both operations
before acknowledging the caller. A retry can finish the same receipt.

Tickets are advisory. A failed request, abandoned ticket, clock skew
or an unusually slow writer can reduce fairness. Writers can skip the
queue after 15 seconds without improving their position or after
60 seconds overall. The immediate successor can remove an unchanged
head after two seconds. Writers farther back wait four seconds so the
successor has time to remove it. This also lets them recover if the
successor stopped. A confirming LIST must start after the applicable
interval. Writers check the order again after removing a ticket.
A cancelled caller may leave a ticket until further contention or log
destruction. Fragment creation and manifest ETags still decide ownership.

Outside the queue, a displaced winner gives peers half the
time spent on that claim, capped at two seconds, before the next new claim.
The interval halves after an uncontended publication. Time spent finishing
receipts or serving recent retries counts toward it. A completed key that
proves a proposed batch slot has already been published also saves a
failed upload.

The writer remembers up to 256 recent key hashes to decide whether to read
the page first. A recent retry typically takes one GET before compaction.
The writer caches up to 64 primary pages and 256 empty first-level
overflow pages for conditional reads and writes. Calling
`compact_receipts` on the same handle can [save a failed PUT and a GET
per reused page](../benchmarks/results.md#reusing-claim-pages-after-compaction).
Compaction skips the cache update if a keyed writer is busy. A separate
maintenance process cannot update the writer's cache.
A conditional GET avoids transferring and decoding unchanged pages.
A cold writer can try to create a page that already exists.
A stale page can fail its ETag check. Both cases require a fresh GET.
Retries always check durable state before returning a position.

### When collection overtakes a retry

On **v6 logs** a retry with the same key and bytes can recover the
original position after collection, even if the publisher crashed before
writing its receipt. Before advancing the manifest, GC checks the covered
claim pages and completes pending winners in the retiring range.
A delayed claim that lost its slot can move to the current tail
after rechecking its receipt. Keep the same key when retrying.

See the [request counts and byte overhead](../benchmarks/results.md#preserving-keyed-writes-during-collection).
GC needs permission to read and conditionally update receipt pages.
It reads a full fragment to resolve a pending claim without a shared
completion. A malformed page or a failed verification stops retirement.
Preserve the plan, repair the affected objects from a consistent
backup and rerun GC. An interrupted collector may already have completed
some receipts. Repeating those checks is safe.

On **v5 logs**, keep records long enough to finish outstanding retries.
A completed receipt survives collection, but an unresolved claim can
return `Error::IdempotencyExpired` after the manifest retires its fragment.
The write may have succeeded. A delayed writer can still complete the
receipt. Retry with the same key and bytes to check for that completion.
Reconcile with application state before issuing a replacement operation.

Exclude receipts from bucket expiration rules and keep them intact when
restoring a log. Copying records to a different prefix starts a new key
namespace.

### Batch retries

Use **`append_many_once`** when you can retry the entire batch together.
The records commit atomically in one fragment. The returned position is
the first record's position. Save the original order and record boundaries
for retries. Changing either causes `Error::IdempotencyConflict`. A batch
of one can also be retried with `append_once`.

```rust
let records = vec![b"debit 42".to_vec(), b"credit 57".to_vec()];
let first = log.append_many_once("transfer-8", records).await?;
```

Use **`append_keyed`** when each operation already has its own key.
It returns one position per input in input order. Retry any subset, in
any order, or retry a single record with `append_once`.

```rust
let positions = log.append_keyed(vec![
    ("order-42", b"paid".to_vec()),
    ("order-57", b"sent".to_vec()),
]).await?;
assert_eq!(log.append_once("order-57", b"sent".to_vec()).await?, positions[1]);
```

Independent keys can **partially succeed**. After a timeout, retry with
the same keys and bytes. Even a failed call can reserve keys.

You can mix retries and new keys in one call. Completed keys return their
original positions. The writer normally puts the distinct new records
in one fragment in order of first appearance. Pending receipts or
competing writers can split that fragment. Always use the returned
positions, which may have gaps or appear out of order. Repeating an
identical pair returns the same position twice. Conflicting uses of a
key within one call are rejected before writing. Both APIs reject empty
batches.

On an uncontended `Latency` writer, one batch key takes four PUTs
and two manifest GETs. For fresh independent keys touching `p` new
or current primary pages, budget for the manifest reads below plus
the following PUTs, including the fragment and manifest.

| First-attempt publication without rollover | Receipt writes | Total PUTs |
| --- | --- | --- |
| 17 to 4,096 candidates touching at least 16 primary pages | One claim per page and one shared completion | `p + 3` |
| Other fresh batches | One claim and one completion per page | `2p + 2` |

With up to 16 distinct keys left to claim, the writer checks the
manifest before and after claiming. Larger batches can skip the second
GET if every primary page accepts all its keys on the first conditional
write without a page read. See [when one manifest read suffices](recovery.md#independently-keyed-batches).
Cold pages and conflicts add requests. The writer can still share
completion after a reload if every primary inserts all its proposed
rows and the batch wins its original slot. An existing row, overflow
or a move requires page completion. Sharing the receipt reduced
the first 128-key batch from 120 to 62 PUTs in the
[local RustFS comparison](../benchmarks/results.md#sharing-batch-completion).
Budget for more receipt bytes until compaction and an extra GET on a
cold retry of a member whose answer is still in a batch receipt.

For wide batches on one log, distinct keys can still compete for the
same claim pages. In the [local 128-key trials](../benchmarks/results.md#queueing-before-wide-claims),
early ticket admission let four writers share completion on all 48
batches. A single writer had the lowest p95 latency. Budget for page
completion and larger pending rows when several writers append
concurrently. A writer can shorten a pending member on its next
conditional PUT when the key, payload and position match a cached
answer and no rows were retired. This [reduced receipt bytes by 32%](../benchmarks/results.md#reusing-completed-rows-on-reload)
before compaction with two alternating writers.

After waiting behind a ticket, a `MultiWriter` batch eligible for shared
completion [reads primary pages before writing](../benchmarks/results.md#mixed-batch-sizes)
if the latest fragment contains at least 48 records. Budget for one
GET per unsealed primary and a manifest recheck. This avoids many
failed PUTs when the previous writer changed most pages. It can cost
extra reads when the batches touch different pages.

With `MultiWriter`, losing a slot can trigger a [group retry](../benchmarks/results.md#keyed-writer-fairness).
The writer checks the published fragment against the batch upload ID and
every member's individual upload ID. Only an unrelated winner lets it
move the group. Each moved row must match the original claim under a page
ETag check before the new upload. If only some receipts move, each key
remains independently recoverable. The writer can also finish a pending shared key separately
while keeping other new records together.

Each pending key in a shared fragment identifies the upload and its
record index. Two identical records can therefore have different keys
and positions. On v6, collection verifies every winning member before retirement.
On v5 one member can expire while a neighbor remains recoverable.

### Compact completed receipts

Run `compact_receipts` alongside appends, readers and garbage collection.
It keeps completed keys indefinitely, even after collection removes the
original data. It retires a pending row only after the archive holds
the answer, including answers from a shared batch receipt.

```rust
let retired = log.compact_receipts().await?;
```

The writer methods use the log's existing store and prefix. For separate
maintenance jobs, the free functions `s3wal::low_level::compact_receipts` and
`s3wal::low_level::cleanup_receipt_archive` take a `&Storage` and a prefix.

The compactor needs list, read, conditional write and delete access.
It lists `idempotency/groups/` on each pass and reads each batch
receipt once. It combines up to 8,192 entries at a time with rows from
claim pages. A manifest ETag update publishes the changed archive before
the compactor deletes batch receipts or removes rows from claim pages.
Removing rows advances a counter stored on each affected page.
Unless the first conditional writes [prove the keys were absent](recovery.md#independently-keyed-batches)
at the pre-claim read, the writer checks for a newer archive after
claiming and before uploading. A delayed claim cannot reuse an archived
key. When a batch finds archived keys at this check, the writer groups their
removal by claim page and preserves pending neighbors. If cleanup is
interrupted, a later compaction can finish it.

Each primary page holds up to 128 rows. A full page seals on overflow
and subsequent new keys use child pages. Empty pages remain in the
store. An unsealed page can accept new rows. A sealed page routes
future writers to its children. **Keep these objects even when empty.**
A scan pays one GET per page, including empty pages. The number of
pages can grow after large bursts between compactions. A shared page
also means unrelated keys can compete for the same ETag.

The default limit is 32 concurrent claim page GETs during scanning
and 32 conditional page updates during retirement. These phases run
sequentially and share the storage handle's request limit with writers.
If appends slow down, try a lower limit and measure both append latency
and the number of receipts retired per second.

```rust
let limit = std::num::NonZeroUsize::new(16).unwrap();
let options = s3wal::ReceiptCompactionOptions::default().with_page_concurrency(limit);
let retired = log.compact_receipts_with_options(options).await?;
```

The same limit applies through
`s3wal::low_level::compact_receipts_with_options(&store, prefix, options).await?`.
Values above 32 use 32. The limit applies only to this call. Obsolete
archive objects and archived batch receipts use serial delete batches
of up to 1,000 paths.
If retirement stops after publication, retries of archived keys still
return their original positions. Repeat compaction to finish retirement.

With no pending runs, the compactor updates the tree directly if it has
at most two leaves or every incoming key exceeds the tree's largest
key. Other updates accumulate in immutable sorted runs. At 65,536 keys
the compactor merges the runs into the tree. A shallow tree with at
most 16 leaves finishes in one step. Larger trees merge one sorted
range immediately and the remaining seven over subsequent groups.

Keep the job on its regular schedule. A call that finds no new receipts
checks the manifest and any archive root, advances one pending range
if present, and can return zero even when it rewrites pages. If writes
stop just after the merge starts, up to seven further calls finish it.
All keys remain searchable between calls. A single call that processes
many groups can advance multiple ranges. The [measured I/O per step](../benchmarks/results.md#distributed-receipt-updates)
depends on the distribution of keys and the size of the tree.

Each compactor can retain up to 64 verified objects totaling at most
8 MiB of buffer capacity during a merge proposal. This saves repeat
GETs after duplicate checks. Those checks can read four sibling objects
at once. Budget separately for these reads, decoded entries, the incoming
group and the writer's lookup cache.

Concurrent merges are safe. Prefer one scheduled job to limit duplicate
work. The return value counts logical rows submitted for retirement. Overlapping
runs can count a key twice. Repeat after interruption or contention to
finish retiring published receipts. A crash or an ambiguous publication
can strand unreferenced archive objects. Reclaim them with
[`cleanup_receipt_archive`](#reclaim-abandoned-archive-objects).

Each SHA-256 verified leaf holds up to 4,096 entries. Below the root,
directories group up to eight leaves with their Bloom filters.
Shallow roots can hold 16 leaves. Higher levels
route to up to 64 directories each. This reduces the bytes a cold writer
reads but can add directory requests to small merges and cleanup.
Each writer caches one root, up to 32 other directories, four leaves
and four batch receipts.
Repeated calls to `log.compact_receipts()` can reuse unchanged directories
from that cache for duplicate checks. The free function shares directories
only across groups in the same call. The first cold group still pays for
loading them. A working set larger than 32 can evict entries before reuse.

The root holds the run filters. Full run pages can use smaller XOR
filters alongside Bloom filters. A false positive costs a page read
unless the page is already cached. Reuse an open writer across retries to
amortize the first root read. See the
[cold lookup measurements](../benchmarks/results.md#cold-receipt-lookups).

Always restore the manifest, archive, claim pages, batch receipts,
cursors, fragments and snapshots from the same point in time.
Restoring an older manifest
alone can discard idempotency history. A record-only copy starts a fresh
key namespace. Do not apply a TTL to receipts. Bounded retention would allow
a late retry to create a second record.

### Reclaim abandoned archive objects

Run this after an interrupted compaction or periodically if archive
objects accumulate. It needs the same permissions
as [online compaction](#compact-completed-receipts). Writers, collectors
and other compactors can stay online.

```rust
let removed = log.cleanup_receipt_archive().await?;
```

Cleanup lists up to 16,384 names at a time, then walks the current
tree and runs to exclude live objects. It reads no leaf payloads during
this check. If candidates remain, it publishes a fresh archive root
before deleting them. A competing publication forces a fresh check.
A clean pass makes no writes. If the first compaction crashed before
publishing a root, cleanup first runs compaction to establish one.

The count covers unreachable objects submitted for deletion. It excludes
the root replaced by that batch. Overlapping listings and concurrent jobs
can include already removed names. Repeat after interruption or an
ambiguous response. A later pass picks up proposals created during a scan.
Never use age alone to expire archive objects. Never restore, destroy or
reuse the prefix during a sweep.

## Append outcomes

For custom `MarkDirty` hooks, `Error::LogContentionDurable` confirms only
the notification. The writer still has to publish the records. A low-level
uploader returns `Error::PublicationPending(fragment)` when it stored a
fragment but the hook failed. The error carries the uploaded fragment's
metadata for reconciliation. Make the hook safe to repeat during recovery.

Use `error.retry_advice()` on append errors. Back off for `Retry`, avoid
resubmission for `Durable`, and inspect the operation ID for `Reconcile`.
With keyed calls you can reconcile by resubmitting identical keys and
payloads. For `Stop`, inspect the error before intervening. Independent
keys may have partially succeeded in any failed batch.

For `log.append(record).await`, handle the returned position or use
`Error::retry_advice` as above. Include a stable operation ID in each record
so you can recognize it after a restart.

For typed contention results, convert the writer with
`let raw = log.into_low_level();` and match the result of
`raw.append_with_options_outcome(record, None).await?`.
Both `AppendOutcome` and `AppendContention` are in `s3wal::low_level`.

| Outcome | What to do |
| --- | --- |
| `Committed(position)` | Save the position. The record is published. |
| `Contended(Durable)` | Treat the record as published. Read the log if you need its position. |
| `Contended(Retryable)` | Retry the append after checking any position requirement. |
| `Contended(Indeterminate)` | Reopen the log to recover unpublished fragments. Check for your operation ID before deciding whether to retry. |

If all three ordinary append attempts lose confirmed slot races, the
low-level outcome is `Contended(Retryable)`. A timeout or a missing object on the first
read can leave the outcome uncertain. A delayed request can still
succeed. Retrying blindly can duplicate a record.

### How publication is confirmed

After a publication error, the writer checks the manifest for the uploaded
fragment. A match requires the same sequence number, path, position range,
byte length and setsum. This lets a writer confirm its append even if a
later fragment is still being published. The next write must still check
the tail for orphans. If a peer has moved the fragment into a snapshot,
the writer checks the entry there.

Another operation can reopen the writer while the upload is still in
flight. In that case the writer loads a fresh manifest before confirming
the upload. If the entry is missing, retired, unreadable or different,
the append returns `Contended(Indeterminate)`. A later recovery may still
publish a pending upload.

Dropping an append future stops waiting for the result. A queued or
in-flight append can still commit. A rejected fragment-start condition
leaves the next position available for other appends.

If a conditional fragment upload returns an ambiguous error, the writer
reads that key and compares its bytes, including the upload ID. A match lets
publication continue. If the bytes differ, the writer reads the latest
manifest to check whether the slot has been retired. A stale writer can
recreate a deleted key after the original record was consumed and
collected. A retired slot or an unavailable manifest makes the result
`Indeterminate`. Only a slot at or above the retention boundary permits
a retry after a mismatch.

If the store reports a generic PUT error and the read returns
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
The [refresh experiment](../benchmarks/results.md#refresh-before-recovery) measures an optional
extra read in the benchmark. All three profiles use the standard recovery
path.

Use `log.garbage_collect().await?` with a cursor marking the first record a
reader still needs. The collector removes complete fragments before the
lowest cursor. Advance cursors monotonically.
For a log bootstrapped at offset 0, the first intrinsic cursor can start
at 0 with `allow_rollback` set to `false`. The rollback check applies
only once a cursor exists.

Use the same writer to access the cursor registry and run collection.
For example, register a new consumer before processing records. Save its
next position only after the corresponding work is durable.

```rust
let cursors = log.cursors();
let name = s3wal::CursorName::new("indexer").unwrap();
let witness = cursors.init(&name, s3wal::Cursor::at(start)).await?;
// Process the record at start and persist its effects.
let next = s3wal::Cursor::at(record.checkpoint());
let witness = cursors.save(&name, &next, &witness).await?;
log.garbage_collect().await?;
```

On restart, use `cursors.load(&name).await?` to recover the witness.
Resume from `witness.cursor().position`. Without any cursor, a new collection
returns `Error::NoSuchCursor`.

The collector reads the cursors again before publishing a saved plan.
If a cursor now needs a record the plan would retire, collection returns
`Error::GarbageCollectionPrecondition`. Repeat collection to recompute
the plan. For staged collection, prepare again with the original bound.

Before advancing the manifest the S3 collector reserves the first retained
position in `cursor/REGISTRY`. A new cursor or rollback below that position
returns `Error::Backoff` while the reservation is active. Retry after the
manifest changes. If a collector stopped after reserving the range, run
collection again to finish the saved plan. A successful append also
invalidates the old reservation. There is no time-based expiry.

Once the manifest has retired a position, registering or moving a cursor
there returns `Error::GarbageCollected`. Recover the consumer from a
checkpoint within the retained range. A cursor at the first retained
position is valid even while collection is in progress.

Cursor updates retry conditional conflicts with unrelated readers up to
eight attempts. On `Error::Backoff`, retry with backoff. If another writer
changed the same cursor, reload its witness before deciding whether to
advance it.

To retire a consumer, stop it first. Load its current witness and call
`cursors.remove(&name, &witness).await?` on its `CursorStore`. Collection
can then advance past that consumer's checkpoint. A missing cursor or
changed revision returns a storage precondition error. After an uncertain
response, reload the cursor and check whether it still belongs to the
stopped consumer before retrying. Removing the last cursor prevents new
collection until a cursor registers again. An existing reservation can
still commit.

Cursor names must contain at least one character and use only ASCII
letters, digits and underscores. Deserialization follows the same rules as
`CursorName::new`. If an existing cursor has an invalid name, collection
stops with `CorruptCursor` so it cannot skip that reader's checkpoint.

Use staged collection to protect an additional range or to give readers
time to finish using retired fragments. Pass `Some(position)` for
`keep_at_least` to retain that position and everything after it, or `None`
to use only the cursor cutoff. If readers need a grace period, use it on
every collector. Retain the `PreparedGarbage` value through deletion.

```rust
if let Some(plan) = log.prepare_collection(keep_at_least).await? {
    log.publish_collection(&plan).await?;
    tokio::time::sleep(reader_grace_period).await;
    log.finish_collection(&plan).await?;
}
```

All three calls require the same object store client and prefix. Handles can
share a cloned client. A different target returns `MismatchedLogTarget`.
If another collector replaces or cancels the plan, publication and deletion
return `GarbageCollectionPrecondition`. If the plan is already cleared, a
retry succeeds only when the persisted manifest confirms its bounds and
digest. After a restart or a precondition failure, start again with the
original retention bound and wait the full grace period after publication.
Routine collection and `cleanup_retired_fragments` do not wait for readers.

For custom delete retry settings, use `let raw = log.into_low_level();`
and `raw.garbage_collect(&options, keep_at_least).await?`. The options
type is `s3wal::low_level::GarbageCollectionOptions`. Its `throttle` uses
only `throughput` and `headroom` for retry delays. The fragment batch
size and interval have no effect on deletes.

Before planning from an empty slot, the collector conditionally refreshes
the manifest even if the cutoff falls inside its cached range. Another
collector can advance the oldest retained position without moving the tail.
If a source snapshot disappears during planning, the collector
retries once when it can verify that the retention boundary advanced.
If an active append prevents adoption of the required view, retry
collection after `Error::Backoff`. If a writer wins the final conditional
manifest write, an idle collector can retry once against the newer tail.
It checks the plan and reader positions again. If the second write also
loses or publication is uncertain, GC returns `Error::LogContentionFailure`.
Run collection again to reconcile the saved plan with the latest manifest.

The S3 collector also refreshes the manifest before applying a plan
from another collector or one that changes snapshots. A concurrent
append can leave the plan valid. If rollover invalidates it, retry
collection from the beginning on `GarbageCollectionPrecondition`.

Before publishing a split or resuming cleanup, the collector reads the
replacement snapshots directly from storage. It can recreate missing
snapshots saved in the plan. If an existing object is damaged or has a
different layout, collection stops and leaves the plan in place. Restore
the affected snapshot from a consistent backup before retrying.

Before publishing a saved plan, a new collector checks it against the
current manifest and source snapshots. When the first retained fragment
is inside a snapshot, the collector follows the tree to verify both its
sequence number and its starting offset. The deletion range must stop
before that fragment, even when the fragment contains several records.

The conditional manifest update records a SHA-256 digest of the complete
plan. After interruption, run collection again. Cleanup requires matching
bounds and a matching digest, so it can resume even if some source files
have already been deleted. If the committed plan is missing its digest or
its contents have changed, cleanup stops with `CorruptGarbage`. Preserve
the plan for investigation. The collector clears the plan only if its ETag
still matches, so delayed cleanup cannot erase a successor's plan.

When replacing a stale plan, the collector marks `gc/GARBAGE` for reset
and keeps its deletion list intact. It checks the registry reservation and
the current manifest before clearing the plan. A publisher checks the plan
again after reserving the range. If a reset was interrupted, the next
collector can recover the saved list.

If a stricter `keep_at_least` bound conflicts with a pending publication,
replanning returns `Error::Backoff`. Wait for the manifest to change and
retry. If the original collector stopped, a new append invalidates its
reservation. Resume the original collection only if its bound is still
acceptable. A stricter bound cannot undo a committed retirement.

The manifest is trusted. Anyone who can replace both objects can also
replace the digest. Restrict write access to the log prefix to trusted
writers and collectors.

A writer that outlives collection can recreate a retired fragment. When
it detects this race, it verifies the retention boundary and tries to
delete that fragment. Ordinary appends return `Indeterminate` regardless
of the delete result. Keyed appends reconcile the receipt and can return
the original position, move a losing claim or report
`IdempotencyExpired` on v5. A reader holding an old
reference can encounter a missing key or different bytes.
`read_records` checks the manifest setsum.
Callers using raw bytes or the fast decoder must verify identity themselves.

### Clean up retired fragments

After a crash or failed delete, call `writer.cleanup_retired_fragments().await?`
or the same method on `s3wal::low_level::GarbageCollector`. This optional sweep deletes only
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

## Destroy a log

Stop all writers and maintenance under the prefix. Call
`destroy(&publisher).await?` with the manifest publisher for that log.
The publisher supplies both the store and the prefix. Destruction first
checks every key and refuses to start if it finds an unknown object or
a nested log. It then deletes log objects in batches and removes the
manifest last. If a storage error interrupts deletion, keep the prefix
offline and retry destruction. The log may already be partially deleted.

## Verify a log

Loading a manifest checks its record ranges, direct fragment sequence,
object paths and totals. A snapshot pointer records a range of offsets.
It does not say how many fragments cover that range. The reader checks
each snapshot against its pointer as it loads it and checks the sequence
across the fragments resolved by a scan.

For a full check, call `reader.scrub(Limits::UNLIMITED).await`. Scrub
bypasses both reader and factory snapshot caches. It reads all
retained fragments and verifies their checksums, sizes and record
ranges. Plan for the read traffic and pause collection during the check
so it cannot remove objects named by the manifest being checked.

A bounded scrub checks whole fragments. If `short_read` is true, the
reported byte count and checksum cover only the verified prefix.
Corruption in that prefix still returns an error. Scrubbing does not
repair objects or verify receipts and cursors.

## Monitor a log

Install your OpenTelemetry global meter provider before opening the first
log. The meter is `s3wal`. The same measurements are available from the
`s3wal::metrics` tracing target at trace level. Maintenance progress also
appears at debug level. The only metric label is `kind`, drawn from a
fixed set. No prefix, writer ID or application key is attached.

| Instrument | Interpretation |
| --- | --- |
| `s3wal.duration` | Seconds per append call, admission wait, collection, compaction or cleanup, including failed and cancelled calls |
| `s3wal.batch.records` | Records per attempted ordinary or keyed fragment |
| `s3wal.store.operations` | Object store calls by operation, including failed attempts |
| `s3wal.store.bytes` | Payload bytes submitted to PUT or received by GET |
| `s3wal.queue.depth` | Queue samples on enqueue and number of older tickets during admission |
| `s3wal.reader.lag` | Records remaining in the observed manifest at each scan boundary |
| `s3wal.maintenance.objects` | Objects in successful GC and archive cleanup batches, or rows in receipt retirement groups |
| `s3wal.events` | Contention, retries, backpressure, orphan recovery, tail polls, cache hits, misses and filter negatives |

Compare `archive_hit` with `archive_miss` for immutable metadata and
`reader_snapshot_hit` with `reader_snapshot_miss` for replay. A rise in
`keyed_contention` together with queue depth suggests splitting a hot
prefix. Store calls count one listing or bulk delete per stream. SDK
retries, pagination and HTTP headers require transport-level measurement.

## Storage format

**Use a fresh prefix for each log.** New logs use the
[v6 binary root](DESIGN.md#binary-manifest) in `manifest/MANIFEST`.
Existing v5 logs continue using v5. Earlier manifests fail with
`CorruptManifest`. There is no in-place migration. Never change the
version by hand. A v5 collector may already have retired unresolved writes. Preserve
any earlier logs and use their matching build to read them. Use the same
version for all writers and maintenance jobs. Earlier writers can miss
completed keys stored under `idempotency/groups/` after collection.

Use `reader.storage_format().await?` to distinguish `StorageFormat::V5`
from `StorageFormat::V6`. For raw access, import `Manifest` from
`s3wal::low_level`. Use `Manifest::decode` to inspect stored bytes and `Manifest::encode`
to serialize a checked root. Serde JSON is useful for diagnostic output.
The store accepts only the binary encoding. An outstanding copy or
bootstrap reservation reports `InitializationIncomplete`.

The optional `receipt_archive` field holds the digest of the
[packed archive root](DESIGN.md#retry-identity-and-receipts).
The optional `gc_plan_digest` identifies the last committed collection.
The collector reads all reader checkpoints and the current reservation
from `cursor/REGISTRY` in one GET. It does not list the cursor prefix.
After a removal the registry also stores a fresh UUID in the optional
`last_removal` field. This prevents a delayed registration PUT from
matching an old content-based ETag when the same set of readers remains.

Each immutable `.s3wal` fragment contains a version header,
an upload ID, a starting offset, a timestamp, a record count, length-prefixed
records and a CRC32 trailer. The overhead is 48 bytes per fragment plus four
bytes per record. Data is uncompressed.

The v6 manifest adds up to eight bytes to track which of the 64 primary
claim pages GC may need to check. Empty and full masks fit in the flags.
Reuse the writer handle across appends to let later publications clear
completed work. A fresh collector can skip the scan when only the last
fragment needs checks and that fragment stays live. Reopening between
appends can leave the entire retained range covered. Once GC leaves
only one fragment, checks narrow to that tail. Recovery of an orphan
marks all shards. During a full scan each sealed page requires
four additional child lookups, including for children that do not exist.

Each scan caches up to 32 shared receipt groups (up to 8 MiB of rows)
and up to 32 verified uploads. The member digests have a 4 MiB budget.
A single larger upload can occupy the digest cache alone. The collector
also needs space to decode a fragment and read claim pages. See the
[interrupted writer measurements](../benchmarks/results.md#gc-with-interleaved-claims-and-interrupted-writers).

The logical checksum combines one SHA-256 digest per record using Setsum
addition. Each digest covers the big-endian 64-bit offset and timestamp
followed by the payload. This lets garbage collection subtract discarded
records and keeps the checksum independent of upload IDs and batch boundaries.
`read_records` computes this checksum. `parse_records_fast` skips it. Both
paths verify the CRC32 over the entire fragment before the trailer.

For background, see the [original wal3 design notes](../DESIGN.md).
They describe the historical Chroma deployment and earlier APIs. This
standalone crate uses `object_store` and has no Chroma dependencies.
