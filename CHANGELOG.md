# Changelog

## Unreleased

Start each log on a fresh prefix. The v5 binary manifest replaces the
v4 JSON root. Earlier experimental formats are unsupported.

- Store each direct fragment in 48 bytes in the manifest. Reconstruct
  paths and contiguous ranges on read and check the root CRC32.
  Reuse the same encoded payload for conditional publication retries.
- Remove the forwarding `LogWriterTrait` and `LogReaderTrait`. Use the
  handle methods directly. `copy` takes a `&LogReader`. For paired
  low-level consumers use `LogReader::new` in place of `LogReader::open`.
  The factory and publisher traits now share a concrete fragment pointer.
- Allocate the keyed queue, admission history and receipt caches on first
  use. Completed receipts still survive collection.

- Share conditional page writes across independently retryable keys.
  Retire archived rows by updating their pages, preserving concurrent
  claims and keeping empty pages available for reuse and routing. Check
  for newly archived keys before claiming batches with more than 16
  candidates. Skip the second manifest GET if every primary page
  accepts the first conditional write without a reload. Record a
  retirement counter on pages that lose rows. Earlier builds reject
  those pages, so upgrade all writers and compactors together.
  Group any redundant claims by page before removing them.
- Reuse claim page ETags after compaction on the same writer. Cache
  empty first-level overflow pages until reuse. Busy writers keep
  their current page versions throughout an append.
- Check admission before claiming more than 16 keys with `MultiWriter`.
  After a solo publication, skip ticket writes if the queue is empty
  and the tail is unchanged. After waiting behind another ticket,
  refresh primary pages for eligible batches if the latest fragment
  has at least 48 records. On a page reload, reuse matching completed
  answers when the retirement counter is unchanged to reduce pending row bytes.
- Finish wide keyed appends with one immutable batch receipt when
  every primary inserts all its proposed rows and publication succeeds
  on the first attempt. A page reload still requires a manifest check.
  Each key remains independently retryable after collection.
  Compaction archives those answers before deleting the batch receipt.
  Include `idempotency/groups/` in backups and storage permissions.
  Use the same build for every writer and maintenance job on a prefix.
- Refresh retention before planning garbage collection. Read the registry
  directly and check it again before publication. Split-phase callers pass
  the same `PreparedGarbage` from phase one to phases two and three.
  Reject plans for another store or prefix and verify publication before
  treating a cleared plan as complete.
- Group 128 direct fragments per leaf and 128 full sibling snapshots
  per parent by default. Stop bounded scans at the requested window
  and copy logs in bounded batches.
- Compact receipt pages and directories into a packed tree with sorted
  runs. Merge large updates across eight ranges, reuse verified objects
  and check up to four sibling objects concurrently.
- Run `compact_receipts` and `cleanup_receipt_archive` on an open writer.
  Use `compact_receipts_with_options` with `ReceiptCompactionOptions` to
  limit concurrent page reads and retirement updates for one call.
- Append individual records or atomic batches and replay them by log position.
- Open a log with `open`, stream records with `replay_from`, and follow
  new writes with `tail` or `tail_from`.
- Retry `append_once` with the same key and payload across writers and
  restarts. Completed receipts survive garbage collection.
- Retry an atomic batch with `append_many_once` or group independently
  retryable records with `append_keyed`.
- Use `open_reader` and `Record::checkpoint` to resume without opening a writer.
- Drain a shared writer with `flush` or `shutdown`. Use `Error::retry_advice`
  to handle failed appends.
- Observe storage, reader, writer and maintenance activity through
  OpenTelemetry and tracing.
- Choose `Latency`, `Throughput` or `MultiWriter` scheduling when opening a writer.
- Distinguish committed, durable, retryable and indeterminate outcomes.
  Reconcile indeterminate writes by operation ID before retrying.
- Recover unpublished fragments on open and resume interrupted garbage
  collection using cursors and retention bounds.

The backend must support atomic creation,
ETag-conditional updates and read-after-write consistency.
