# Operating s3wal

- [Open a log and resume a reader](#open-a-log-and-resume-a-reader)
- [Choose a writer profile](#writer-profiles)
- [Retry a write safely](#retry-a-write-safely)
- [Collect old records](#garbage-collection-and-recovery)
- [Understand the storage format](#storage-format)

## Open a log and resume a reader

Use one prefix per log, such as `tenant/orders`. The prefix must be a
nonempty relative path. Leading, trailing or repeated slashes, control
characters, and `.` or `..` path segments are invalid.

The backend must support atomic create, conditional updates using ETags, and
read-after-write consistency. Configure encryption on the bucket or client.
The optional attributes in the low-level writer API apply to fragment uploads.

Use `log.replay_from(position)` for a finite stream. It includes the
requested position and stops at the end of the manifest fetched on the
first poll. A fresh log starts at position 1. Save `record.position + 1u64`
with the state produced by applying the record.

Use `log.tail_from(position)` to resume from that checkpoint and then
follow new writes. Use `log.tail().await?` to capture the current end
and follow only later writes. An idle tail uses conditional manifest
requests with a delay that grows from 25 ms to 1 s. It reuses a changed
response and stops polling when dropped. All three methods also work on
the S3-backed `LogReader`.

Read with `futures::TryStreamExt::try_next`. The stream checks each fragment
against the manifest and decodes one fragment at a time. Errors end the
stream. A start before the oldest retained position returns
`Error::GarbageCollected`. Replay does not pin data. Keep a cursor for
a slow consumer so collection cannot remove unread fragments.

The lower-level `scan` API returns fragments starting with the fragment that contains the
requested position. `read_records` returns the whole fragment. When
resuming in the middle of a batch, skip records before the next position
you need. Use `Limits` to bound work on long logs.

## Writer profiles

Choose a profile when opening the writer. Existing calls to
`open_or_initialize` use `Profile::Latency`.

| Profile | Use it for | Scheduling |
| --- | --- | --- |
| `Latency` | Sequential appends and interactive requests | Starts the first eligible fragment immediately. |
| `Throughput` | Concurrent producers sharing one writer | Briefly holds the next fragment open for returning producers. |
| `MultiWriter` | Independent writers competing for one log | Gives other writers time to catch up after four published fragments. |

For example, to share a writer across concurrent producers, replace the
call to `s3wal::open` in the [quick start](../README.md#try-it-locally)
with the following call.

```rust
let log = s3wal::open_with_profile(
    Arc::new(store),
    "orders",
    "writer-1",
    s3wal::Profile::Throughput,
).await?;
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

### Low-level configuration

For low-level factories, construct `LogWriterOptions::from(profile)` and
pass the same options to the factories and writer. The serialized options
are `{"profile":"latency"}`, `{"profile":"throughput"}` or
`{"profile":"multi_writer"}`. An empty object selects latency. Unknown fields are
rejected. See [profile benchmarks](../benchmarks/results.md#profile-benchmarks)
for trade-offs.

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

Each new key costs a dedicated fragment and a small receipt stored under
`idempotency/v1/<SHA-256 of key>`. The writer creates the receipt
conditionally before uploading, then updates it by ETag after publication.
A pending receipt fixes the payload digest, position, sequence number,
timestamp and upload ID. A retry can reconstruct the exact upload. It can
move to another slot only after verifying that a different fragment was
published at the reserved position. Ordinary appends keep their usual
batching and make no receipt requests.

Completed receipts live until the log is destroyed. Even if GC has removed
the record, a retry returns its original position. If GC overtakes a
pending receipt, `Error::IdempotencyExpired` means the outcome can no
longer be verified. Reconcile with application state before proceeding.
Keep data long enough to finish outstanding retries. Exclude receipts
from bucket expiration rules and keep them intact when restoring a log.
Copying records to a different prefix starts a new key namespace.

## Append outcomes

Use `append_with_options_outcome(record, None)` when the caller needs to
decide whether to retry. Include a stable operation ID in each record so
you can recognize it after a restart.

| Outcome | What to do |
| --- | --- |
| `Committed(position)` | Save the position. The record is published. |
| `Contended(Durable)` | Treat the record as published. Read the log if you need its position. |
| `Contended(Retryable)` | Retry the append after checking any position requirement. |
| `Contended(Indeterminate)` | Reopen the log to recover unpublished fragments. Check for your operation ID before deciding whether to retry. |

A timeout or a missing object on the first read can leave the outcome
uncertain. A delayed request can still succeed. Retrying blindly can
duplicate a record.

### How publication is confirmed

After a publication error, the writer checks the manifest for the uploaded
fragment. A match requires the same sequence number, path, position range,
byte length and setsum. This lets a writer confirm its append even if a
later fragment is still being published. The next write must still check
the tail for orphans. If the fragment is no longer listed directly, the
writer follows the full recovery and retention checks.

Dropping an append future stops waiting for the result. A queued or
in-flight append can still commit. A rejected fragment-start condition
leaves the next position available for other appends.

If a conditional fragment upload returns an ambiguous error, the writer
reads that key and compares its bytes, including the upload ID. A match lets
publication continue. A different fragment means another writer took the
slot. If the store reports a generic PUT error and the read returns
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

Use `garbage_collect` with a cursor marking the first record a reader still
needs. The collector uses the lowest cursor and the optional `keep_at_least`
bound, and only removes complete fragments. Advance cursors monotonically.
A new cursor cannot restore records already removed from the manifest.

After interruption, run collection again. It can finish an already published
plan or recompute an unpublished one under a stricter retention bound. Before
physical deletion, the collector checks the plan against a fresh manifest.
If a competing collector has staged a newer plan, the old collector can
return `GarbageCollectionPrecondition`. Retry collection from the beginning.

A writer that outlives collection can recreate a retired key. When it detects
this race, it tries to delete that key and returns `Indeterminate` regardless
of the delete result. A reader holding an old reference can encounter a
missing key or different bytes. `read_records` checks the manifest setsum.
Callers using raw bytes or the fast decoder must verify identity themselves.

### Clean up retired fragments

After a crash or failed delete, call `writer.cleanup_retired_fragments().await?`
or the same method on `GarbageCollector`. This optional sweep deletes only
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

## Storage format

**Use a fresh prefix for s3wal.** The current format rejects wal3 logs and
the earlier experimental `s3wal-v1` manifests. The format version is
independent of the crate version.

A log uses one bucket. The JSON root at `manifest/MANIFEST` wraps its fields
under `s3wal-v2`. Each immutable `.s3wal` fragment contains a version header,
an upload ID, a starting offset, a timestamp, a record count, length-prefixed
records and a CRC32 trailer. The overhead is 48 bytes per fragment plus four
bytes per record. Data is uncompressed, so large repetitive batches can use
more storage than the previous Snappy-compressed format.

The logical checksum combines one SHA-256 digest per record using Setsum
addition. Each digest covers the big-endian 64-bit offset and timestamp
followed by the payload. This lets garbage collection subtract discarded
records and keeps the checksum independent of upload IDs and batch boundaries.
`read_records` computes this checksum. `parse_records_fast` skips it. Both
paths verify the CRC32 over the entire fragment before the trailer.

For background, see the [original wal3 design notes](../DESIGN.md).
They describe the historical Chroma deployment and earlier APIs. This
standalone crate uses `object_store` and has no Chroma dependencies.
