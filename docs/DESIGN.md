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

The [v5 codec](../src/interfaces/s3/manifest_codec.rs) stores a complete
root in one conditional PUT. The first record starts at the retained
offset, which defaults to 1. Each later range starts at the previous
exclusive limit. Direct fragments have consecutive sequence numbers.
Paths follow from the sequence number or snapshot Setsum. The encoder
checks those invariants before dropping the redundant fields.

All integers use big-endian byte order. Digests use their raw 32 bytes.
The fields appear in this order.

| Field | Encoding |
| --- | --- |
| Header | `S3WM`, version byte 5, one byte of flags |
| Lengths | Three u32 values giving writer name bytes, snapshot count and direct fragment count |
| Totals | Accumulated bytes as u64, total Setsum and collected Setsum |
| Optional fields | Bits 0 to 3 select retained offset (u64), first retained sequence (u64), GC plan digest and receipt archive digest, respectively |
| Writer | UTF-8 bytes |
| Direct sequence | First direct fragment number as u64, present only when the direct count is nonzero |
| Snapshot pointers | One depth byte followed by the same fields as a direct fragment |
| Direct fragments | Exclusive limit and encoded bytes as two u64 values, followed by the Setsum |
| Trailer | CRC32 of all preceding bytes as u32 |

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

1. Conditionally create a pending receipt with the payload digest, proposed
   position, fragment number, timestamp and upload ID.
2. Refresh the manifest to check both the receipt archive generation and
   the proposed slot. Upload only if the slot is still at the tail.
   If another writer took the slot, verify which upload was published
   before moving the claim with an ETag check.
3. Mark the receipt complete with the published position. If the writer
   stopped after publication, a retry can identify its upload and finish
   the receipt.

| API | Commit and retry unit |
| --- | --- |
| `append`, `append_many` | One record or one atomic batch. Reconcile an unknown outcome before repeating the call. |
| `append_once`, `append_many_once` | One key for the record or ordered atomic batch. Repeat the same key and bytes. |
| `append_keyed` | One key per record. Some keys can succeed independently, so any subset can be retried. |

[Online compaction](../src/writer/once/archive.rs) copies completed receipts
into an immutable index and publishes its root digest in the manifest before
removing individual receipts. A writer that creates a claim during this
transition checks the generation after creation so it cannot reuse a key
that just moved into the archive. Compaction reduces object count while
retaining the history of completed keys.

An unresolved claim may still need the original fragment. If collection
retires it first, `IdempotencyExpired` leaves the outcome uncertain.
[Reconcile with application state](operations.md#when-collection-overtakes-a-retry)
before issuing a replacement. Consumers still need to coordinate their
own side effects with their checkpoints.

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

1. Compute the removable prefix, write any replacement snapshots and
   save the deletion plan in `gc/GARBAGE`.
2. Reserve the proposed boundary in `cursor/REGISTRY` and conditionally
   update the manifest to advance the retained range.
3. Verify that the published boundary covers the plan, delete retired
   objects and clear the plan only if its ETag still matches.

Reader registration, rollback and GC use conditional writes to the
[same registry](../src/cursors.rs). If the reader wins, the collector
must respect the new position. If the collector wins, a reader requesting
older records must retry. The reservation identifies the manifest ETag
the collector will replace. A competing manifest write invalidates that
reservation and prevents the delayed collector from publishing.

After a crash, the [recovery path](../src/writer.rs) checks the saved plan
against the published manifest. It can finish committed deletions or
recompute an unpublished plan if the retention bound changed. A new
cursor cannot restore records the manifest has already retired.

## Scaling and tradeoffs

Each cursor update reads and rewrites the registry. Readers on the same
log contend for this write, and the object grows with the number of
readers. A witness tracks a single reader's revision, so another reader's
update does not invalidate it.

Every writer, collector and receipt compactor for a prefix publishes
through the same manifest. A shared writer batches concurrent appends,
spreading the cost of publication across records. Independent writers
can also compete for the same fragment, increasing request counts and
the time an individual writer waits.

| [Writer profile](operations.md#writer-profiles) | Scheduling tradeoff |
| --- | --- |
| `Latency` | Starts the first eligible fragment immediately. Sequential calls have fewer opportunities to batch. |
| `Throughput` | Briefly waits for returning producers to fill a batch. A burst that ends early can leave a caller waiting. |
| `MultiWriter` | Paces independent writers and uses advisory tickets for contended keyed writes. Extra requests and pauses can reduce throughput for a lone writer. |

Tickets provide no fairness guarantee. Conditional writes still determine
which upload and manifest update succeed. If ordering is local to an
account, [partitioning](../examples/partitioned.rs) gives groups of accounts
independent manifests. Keep routing stable across retries and checkpoint
each prefix separately. There is no ordering across prefixes.

## Evaluating the design

For retry-heavy workloads, measure requests per committed record as well as
latency. A warm, uncontended `Latency` writer typically uses two PUTs for
an ordinary fragment. A fresh key adds two receipt PUTs and a conditional
manifest GET. An atomic batch shares one receipt. Independent keys need
their own receipts even when they share a fragment. See the [request
budgets](../benchmarks/results.md#idempotent-writes) for the assumptions.

For competing writers, compare per-writer gaps alongside aggregate
throughput. The [contention measurements](../benchmarks/results.md#writer-handoff)
show how these can move in different directions. The [test guide](testing.md)
covers simulated interleavings, process crashes and storage compatibility.
