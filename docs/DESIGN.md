# s3wal design

The [write path](../README.md#write-path) has two steps. A conditional
create determines which bytes occupy a fragment number. A conditional
manifest update publishes those bytes at the next record position.
This division lets another writer finish an interrupted append using
only the objects in the log prefix.

The [recovery specification](recovery.md) defines the safety properties,
store assumptions and caller obligations, with a bounded executable model.

The examples below continue the [README](../README.md#storage-layout).
Fragment 9 covers positions 81 through 90, fragment 10 covers 91 through
93, and two writers want to append at 94.

## Manifest and snapshots

The [manifest](../src/manifest.rs) indexes one contiguous range of retained
records. A fragment can extend it only if both its number and its starting
position are next in sequence. For example, a three-record fragment 11
must cover the half-open range `[94, 97)`. The next writer would start
fragment 12 at position 97.

Rewriting a list of every fragment on each append would make the cost
grow with log history. Instead, the writer groups older fragment references
into immutable snapshots. A snapshot can also group adjacent snapshots,
forming a tree. The writer stores each new snapshot before publishing
its pointer. Rollover leaves the newest fragment directly in the manifest
so a writer can determine the next number without reading the tree.
By default a leaf groups 128 fragment references and a parent groups
128 consecutive pointers of the same depth. A normal append creates at
most one snapshot. The [rollover measurements](../benchmarks/results.md#binary-manifest)
show the cost in write traffic and cold scan requests.
Snapshots index the log. Applications save their own state separately.

Two checks cover different kinds of damage. A CRC32 covers the encoded
[fragment](../src/fragment.rs), including the upload ID. A logical checksum
called a Setsum combines SHA-256 digests of each record's position,
timestamp and payload. The manifest checks the following relationship.

```text
total Setsum = collected Setsum + sum of retained snapshot and fragment Setsums
```

Rollover preserves the sum when it replaces several references with one.
Collection adds the discarded contribution to the collected sum. Range
and sequence checks enforce order independently. A [full scrub](operations.md#verify-a-log)
reads the retained objects to verify the metadata against their contents.

### Binary manifest

The [manifest codec](../src/interfaces/s3/manifest_codec.rs) stores a complete
root in one conditional PUT. The first record starts at the retained
offset, which defaults to 1. Each later range starts at the previous
exclusive limit. Direct fragments have consecutive sequence numbers.
Paths follow from the sequence number or snapshot Setsum. The encoder
checks those invariants before dropping the redundant fields.

All integers use big-endian byte order. Digests use their raw 32 bytes.
The fields appear in this order.

| Field | Encoding |
| --- | --- |
| Header | `S3WM`, version byte 5 or 6, one byte of flags |
| Lengths | Three u32 values giving writer name bytes, snapshot count and direct fragment count |
| Totals | Accumulated bytes as u64, total Setsum and collected Setsum |
| Optional fields | Bits 0 to 3 select retained offset (u64), first retained sequence (u64), GC plan digest and receipt archive digest, respectively |
| Receipt shards | Bits 4 and 5 encode the set, bit 6 limits it to the last fragment. Only a partial set takes an extra u64 |
| Writer | UTF-8 bytes |
| Direct sequence | First direct fragment number as u64, present only when the direct count is nonzero |
| Snapshot pointers | One depth byte followed by the same fields as a direct fragment |
| Direct fragments | Exclusive limit and encoded bytes as two u64 values, followed by the Setsum |
| Trailer | CRC32 of all preceding bytes as u32 |

V5 leaves bits 4 through 6 clear and stays v5 on update. In v6 bit 4
alone means no shards, bit 5 alone means all 64, and both bits set
indicate an explicit mask with at least one set bit and one clear bit.
Bit *i* of that mask covers primary claim page *i* and all of its
descendants. Bit 6 requires a nonempty set and a direct tail fragment.

The writer adds each key's shard in the same manifest update that
publishes the fragment. Both versions use fragment version 2. A recovered
orphan has no key information, so its publisher marks every shard.
The publisher sets bit 6 when all earlier receipts are resolved. Once
the whole fragment has durable answers, the writer's manifest manager
remembers its ETag. Independent publishers on that writer share the proof.
A matching ETag lets the next update drop a completed tail when bit 6
is set. Without that proof, appending to a covered tail expands coverage
to the retained range. Snapshot rollover preserves coverage.

When GC leaves one direct fragment and no snapshots, only that fragment
can need checks. GC keeps the existing mask and sets bit 6. If the writer
also holds the completion proof for that exact tail, GC can clear the mask.
Emptying the log always clears v6 coverage.
See [recovery](recovery.md#keyed-retries) for the safety argument.

Decoding checks the checksum and entry counts before allocating vectors,
then verifies the reconstructed layout. Snapshot objects remain JSON.
During bootstrap or copy a separate reservation consists of `S3WI`,
version byte 5 and a fresh 16-byte UUID. Only the holder of its ETag
can publish the finished root.

## Replay and tailing

Suppose a consumer has applied position 85. It saves checkpoint 86 with
its state. On restart, [replay](../src/replay.rs) locates fragment 9,
verifies it, skips positions 81 through 85 and yields 86 first.

- `replay_from(checkpoint)` stops at the end of the manifest seen on first poll.
- `tail_from(checkpoint)` follows later publications using conditional manifest reads.
- `tail()` captures the current end when awaited and follows subsequent writes.

Replay fetches up to four fragments concurrently with a 4 MiB encoded data budget per
group. A larger fragment runs alone. Waiting for the whole group can delay
the first record, but it releases storage permits before a slow consumer
pauses. Readers cache immutable snapshot metadata and verify fragments on
every read. A manifest view does not protect data from collection.

## Retry identity and receipts

An upload ID identifies a particular fragment upload. A caller that restarts
needs an identity it can reproduce. The [keyed writer](../src/writer/once.rs)
uses a caller-supplied key scoped to the log prefix.

Each writer allocates its keyed queue, admission history and receipt
caches on first use. Ordinary appends and replay can leave them absent.

1. Read the current manifest to choose a slot and check for archived
   keys. Reserve a row in a [claim page](../src/writer/once/hot.rs) with a
   conditional PUT. The row fixes the payload digest, proposed position,
   fragment number, timestamp and upload ID. A member of an independent
   batch also carries the group upload ID and its index in the fragment.
2. Recheck the archive generation and proposed slot after claiming.
   Large batches can reuse the read from step 1 under the conditions
   below. If another writer took the slot, verify the winning upload
   before moving the claim.
3. After publication, store the payload digest and final position in
   the claim page or a shared batch receipt. If the writer stopped
   earlier, a retry can recover the upload from a retained fragment.

| API | Commit and retry unit |
| --- | --- |
| `append`, `append_many` | One record or one atomic batch. Reconcile an unknown outcome before repeating the call. |
| `append_once`, `append_many_once` | One key for the record or ordered atomic batch. Repeat the same key and bytes. |
| `append_keyed` | One key per record. Some keys can succeed independently, so any subset can be retried. |

Each `idempotency/claims/<page>` object holds up to 128 rows, indexed by
the full SHA-256 key digest. A JSON body contains the sorted map, a
`sealed` flag and a `retirements` counter, omitted when zero. A big-endian
CRC32 of the body follows. The high six
bits of the digest select one of 64 primary pages named `00` through
`3f`. Each overflow level consumes the next two bits and appends a
digit from `0` to `3`. Children are created only when needed. For
example, a digest starting with byte `7e` selects page `1f` and then
child `1f2` if that page is sealed and the key is absent.

An insertion that would overflow a page first seals it with a conditional
PUT. Existing rows stay in place. Only an absent key can descend through
a sealed page. Sealing is permanent, even after compaction empties the
page. This ensures that a delayed writer cannot claim the same key at two
depths. An unsealed page can reuse free rows. The number of pages reflects
past occupancy, so compaction still reads empty pages.

The writer caches up to 64 primary pages and up to 256 empty first-level
children. After observing a nonempty child it drops that child's cache
entry. A retry uses a conditional GET to validate a cached page. A 304
response lets the writer reuse the decoded rows. A 200 response supplies
the new page for validation.
A new page uses create-if-absent. Every replacement uses the page ETag.
On conflict the writer reloads the page and applies changes only to rows
that still match the observed claims. The [batch writer](../src/writer/once/batch.rs)
groups claims and completions by page and runs up to 16 groups at once.

For a batch eligible for shared completion, a writer that waited behind
another ticket checks the latest fragment's record count. At 48 or more
records it [reads the primaries first](../benchmarks/results.md#mixed-batch-sizes).
With uniformly distributed keys, 48 independent claims touch about 34
of the 64 pages on average. A GET can replace a failed conditional PUT
and its recovery GET. Reading first saves requests when more than half
the pages are stale. A cached sealed page that lacks the requested keys
can still route them directly to its children. The count is only a hint.
The preceding fragment may contain ordinary appends or few distinct keys.

For 17 to 4,096 new candidates spread across at least 16 primary pages,
the writer marks the proposed members as eligible for shared completion.
If each primary inserts all its proposed rows and the fragment wins
on the first attempt, the writer creates one [batch receipt](../src/writer/once/archive/group.rs)
after manifest publication. Reloading a primary requires a fresh
manifest check before upload. The batch can still share completion if
the reload preserved every proposed member and index. Overflow, an
existing claim, an index correction or a move requires page completion.

The path `idempotency/groups/<upload-id>` uses the 16-byte group
upload ID as 32 lowercase hex digits. The body contains `S3WG`, version
byte 1, the upload ID, a big-endian 64-bit starting position, and
one pair of 32-byte key and payload digests per record in fragment
order. A big-endian CRC32 covers everything before the trailer.
The byte length determines the record count. A retry verifies the ID,
start, index and both digests. The starting position plus the index
gives the answer even after collection. A missing object can mean
publication is incomplete or compaction has already archived the answers.
Within each lookup pass the writer groups members by upload ID. This
keeps interleaved retries to one GET per group even when the groups
exceed the cache capacity. The writer returns positions in caller order.
If a recent key is missing from its claim page, the writer refreshes the
archive before falling back to individual retries. A retired key can
then share a call with new keys without splitting their fragment.

After the receipt is durable, the writer can shorten the corresponding
rows in its private cache. The stored page may still hold pending rows.
When a peer changes the page, the writer reloads and validates it.
If the retirement counter is unchanged, no key could have been removed
and claimed again. For each pending shared member, the writer can reuse
a cached answer for the same key, payload digest and absolute position.
It preserves every other row. The next conditional write uses the
reloaded ETag and carries those shorter rows at no extra PUT.

After a successful retirement, compaction on a writer handle tries to
take the keyed writer lock to cache the updated page. It skips this
update if the lock is busy. Installing a new ETag during an active
batch could hide a key archived after the batch read the manifest.

[Online compaction](../src/writer/once/archive.rs) streams batch receipts
first. It publishes up to 8,192 entries at a time and combines the last
set with claim rows where space permits. Repeated answers must agree.
It reserves room for full pages before each read.
It drains reads before checking pending rows against the archive. The
default concurrency limit of 32 applies separately to reading claim
pages and updating them during retirement. A caller can lower it per call.

The compactor publishes completed rows into an immutable index through
the manifest before deleting batch receipts or retiring claim rows.
A pending row stays live until its key is archived. Conditional updates preserve
neighboring rows, including claims added after the scan. A crash can
leave published rows in both locations. A later compaction can retire
them. A fresh manifest read before claiming lets the writer resolve
archived keys before changing any pages. Batches with more than 16
remaining candidates can skip the second manifest GET if every primary
page accepts all its keys on the first conditional write, using a
create or an ETag cached before the read.
Each write removing rows increments the counter so retirement cannot
restore an earlier ETag by restoring the same rows. The
[recovery argument](recovery.md#independently-keyed-batches) explains
why this proves absence. A reload, existing key or overflow requires
the post-claim check before upload. Writers retire redundant rows
together by page. Obsolete archive objects and archived batch receipts
use bulk deletion.

The index starts as a copy-on-write B+ tree. With hashed keys, a single
batch can touch almost every leaf. The compactor buffers these updates in
[immutable sorted runs](../src/writer/once/archive/runs.rs) alongside the
base tree. The root contains the runs' page links and filters so a
lookup can usually rule out an absent key without fetching run pages.
Before adding a key, compaction checks candidate pages for a previous
receipt. A repeated position and payload digest are safe to retire.
Any disagreement aborts publication.

Each sibling covers a disjoint key range. During duplicate checks a
compactor reads up to four sibling pages or four directories just above
the leaves concurrently. It finishes a batch of reads before descending
and processes results in key order. This bounds concurrent GETs even on
deep trees and gives the lowest ranges priority for reuse.
Fetching a page for one possible duplicate still leaves the filter
available to rule out other keys. Only possible matches require a
full digest decode and exact page search.

Small runs merge by size. At 65,536 keys a base with at most 16 leaves
can merge all runs in one pass. For deeper trees the compactor sorts
the buffered and new receipts together by key digest. It updates the
lowest range in the tree and writes the remaining seven ranges as
full runs of 8,192 keys each. Any excess over the threshold goes into
the first range. Under uniform hashing this divides the tree work
across eight steps. Skew and leaf splits can change the cost per step.

The pending ranges come first in the run list. Each run's `pending`
flag records which runs still need to move into the base. Readers
search them like any other run. Each subsequent compaction group
consumes one pending range before adding up to 8,192 new receipts.
This keeps the total below 65,536 even under continuous input. An
idle compaction advances one range, leaving ordinary runs alone.

When a duplicate check reads a page or directory the merge might
rewrite, the compactor can retain its verified bytes by digest.
At the start of a merge it keeps the lowest tree ranges first because
the boundary depends on how many keys are duplicates. On later steps
it knows the pending keys and keeps only tree paths that overlap them.
It consumes each saved object once and releases any unused bytes when
the proposal finishes. Outside those paths the compactor can use
a verified, decoded directory from the writer's existing cache. The
child digest identifies the directory across generations. Every visit
still checks the level and upper bound against the current parent.
Compaction loads the root and candidate pages from storage. Cleanup
walks the live tree independently of the cache.

Each manifest update publishes the changed tree and remaining runs
together. A new compactor resumes from that root. Cleanup walks both
the tree and the runs before reclaiming unreachable objects. See the
[measured cost of a full cycle](../benchmarks/results.md#distributed-receipt-updates).

The [archive reader](../src/writer/once/archive/packed.rs) verifies an
object's digest before decoding its format. All pages start with `S3WP`, version
byte 1 and a 16-byte nonce. Each sorted 73-byte row holds two 32-byte
digests, a tag for a single record (0) or an atomic batch (1), and an
eight-byte big-endian offset. The writer caches the verified bytes and
binary-searches them on a retry. When rewriting a packed base page,
the compactor encodes the incoming entries and copies spans of sorted
historical rows directly. Equal keys must match on payload, batch tag
and position before any replacement page is written. The compactor
balances the merged rows across pages and builds filters from the
binary key digests. Combining runs still uses an ordered map.

Each directory object starts with `S3WD`, version byte 3 and a fresh
16-byte nonce. A nonce keeps two writers from assigning identical names
to proposals that can be retired independently. The body contains a
base directory, a one-byte run count and the runs. Only the root can
contain runs. Each run stores a two-byte receipt count, a one-byte
pending flag and a leaf directory. Integers use big-endian byte order.

A directory stores its level and child count in one byte each. Every
link contains a 32-byte inclusive upper bound and a 32-byte child digest.
At level zero each link also has a filter tag (0 for Bloom or 1 for XOR),
a two-byte length and the filter bytes. Decoding checks levels, counts,
key order, filters, pending ranges and the end of the object.

Each cold lookup reads the root. A full 4,096-key run page can use an
[XOR filter](../src/writer/once/archive/xor8.rs). The XOR filter
contains three consecutive arrays of 1,707 bytes each. Three big-endian
32-bit words starting at bytes 4, 8 and 12 of the key digest select one
byte per array, modulo 1,707. Their XOR must equal digest byte 16 for a
possible match. The decoder checks the filter length before lookup.
Every positive still requires an exact key and payload check.

The builder removes keys that have a slot to themselves and assigns
the slot values in reverse removal order. If any keys remain, it writes
an 11-bit Bloom filter for the whole page. Partial packed runs
and shallow base pages also use 11 bits per key. Deeper base pages use
14 bits per key to reduce page reads during duplicate checks. Both Bloom
sizes use seven probes computed from the stored bitmap length. A split
can move an existing filter below the root without rebuilding it.

A lookup needs only one filter from a directory above the leaves.
Below the root, the compactor groups up to eight leaf links together
to limit the bytes fetched for that filter. A shallow root can hold 16 leaf links. Routing directories have no
filters and can hold up to 64 links to keep the tree shallow. See the
[cold lookup and merge
measurements](../benchmarks/results.md#cold-receipt-lookups).

On v6, [GC completes winning claims](recovery.md#keyed-retries) before it
retires the fragment. V5 callers must still
[handle expiry](operations.md#when-collection-overtakes-a-retry).
Consumers still need to coordinate their own side effects with checkpoints.

## Garbage collection

A checkpoint tells an application where to resume. A cursor tells the
[collector](../src/gc.rs) which records to retain. Advance the cursor
only after saving the checkpoint. Collection requires a cursor and uses
the earliest cursor position, subject to the optional `keep_at_least`
bound.

With the earliest cursor at 86 and no stricter bound, the collector can
retire fragments 1 through 8. It keeps all of fragment 9, including
positions 81 through 85, because the consumer still needs its last five
records.

1. Read `gc/GARBAGE`. When the slot is empty, refresh the manifest,
   compute the removable prefix and write any replacement snapshots.
   Save the plan conditionally against the observed slot. Each clear
   includes a fresh generation so a delayed planner cannot reuse an old
   ETag after another collection.
2. Check the prepared plan's store, prefix, ETag, digest and retained boundary.
   On v6, check covered claim pages and persist outstanding answers.
   Reserve the boundary in `cursor/REGISTRY` and conditionally publish
   the new retained range and plan digest in the manifest.
3. Split-phase callers pass the same plan again after any reader grace
   period. Check its identity again so a delayed collector cannot delete
   objects from a newer plan. Verify the published boundary and digest
   against the deletion list, delete retired objects and clear the plan
   only if its ETag still matches.

An empty slot can mean either cancellation or completed deletion. A retry
of a prepared plan needs the persisted manifest to confirm the same digest
and retained range before reporting success.

Reader registration, rollback, removal and GC use conditional writes to the
[same registry](../src/cursors.rs). If the reader wins, the collector
must respect the new position. If the collector wins, a reader requesting
older records must retry. The reservation identifies the manifest ETag
the collector will replace. A competing manifest write invalidates that
reservation and prevents the delayed collector from publishing.

When replacing a reservation for a different manifest, the collector
checks the manifest with a conditional GET. If a writer extended the
tail while GC checked receipts, the retiring prefix is still immutable.
An idle collector can apply the same plan to that newer manifest and
reserve its ETag. This requires unchanged retention and a compatible
snapshot layout. The collector keeps the new tail's receipt coverage.
It cannot move an assigned append or combine a local append with this
refresh. After reserving, it still verifies the saved plan and publishes
with a conditional write.

If that write is explicitly rejected because a writer extended the
tail, GC can follow the same rules once more. It reuses the completed
receipt scan, reserves the new manifest ETag and checks the saved plan
again before the second conditional write. A second conflict returns
control to the caller. A missing ETag or an earlier transport failure
leaves the outcome uncertain and disables this retry.

After a crash, the [recovery path](../src/writer.rs) checks the saved plan
against the published manifest. It can finish committed deletions or
recompute an unpublished plan if the retention bound changed. A new
cursor cannot restore records the manifest has already retired.

## Scaling and tradeoffs

Each cursor update reads and rewrites the registry. Readers on the same
log contend for this write, and the object grows with the number of
readers. A witness tracks a single reader's revision, so another reader's
update does not invalidate it. Removing a reader requires its current
witness and preserves any GC reservation. A fresh removal UUID keeps
the registry from returning to an earlier content-based ETag.

Every writer, collector and receipt compactor for a prefix publishes
through the same manifest. A shared writer batches concurrent appends,
spreading the cost of publication across records. Independent writers
can also compete for the same fragment, increasing request counts and
the time an individual writer waits.

| [Writer profile](operations.md#writer-profiles) | Scheduling tradeoff |
| --- | --- |
| `Latency` | Starts the first eligible fragment immediately. Sequential calls have fewer opportunities to batch. |
| `Throughput` | Briefly waits for returning producers to fill a batch. A burst that ends early can leave a caller waiting. |
| `MultiWriter` | Paces independent writers. Checks the queue before wide keyed batches and uses tickets on contention for smaller writes. A returning wide writer can skip ticket writes after an [idle check](operations.md#admission-for-keyed-writers). |

Tickets provide no fairness guarantee. Conditional writes still determine
which upload and manifest update succeed. If ordering is local to an
account, [partitioning](../examples/partitioned.rs) gives groups of accounts
independent manifests. Keep routing stable across retries and checkpoint
each prefix separately. There is no ordering across prefixes.

## Evaluating the design

For retry-heavy workloads, measure requests per committed record as well as
latency. A warm, uncontended `Latency` writer typically uses two PUTs for
an ordinary fragment. A fresh key adds two receipt PUTs and two
manifest GETs. An atomic batch shares one receipt. An uncontended batch
of independent keys needs one claim PUT per page, then one completion
PUT per page or [one for the batch](../benchmarks/results.md#sharing-batch-completion).

For competing writers, compare per-writer gaps alongside aggregate
throughput. The [contention measurements](../benchmarks/results.md#writer-handoff)
show how these can move in different directions. The [test guide](testing.md)
covers simulated interleavings, process crashes and storage compatibility.
