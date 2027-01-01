# Changelog

## 0.1.0

First release of s3wal, a Rust write-ahead log for S3 and compatible
object stores. Each log has one ordered sequence of records and uses
conditional object writes to coordinate independent writers.

### Writing and reading

- Open or create a log with `open`. Use `open_reader` for read-only access.
- Append one record or an atomic batch. Choose `Latency`, `Throughput` or
  `MultiWriter` with `open_with_profile`.
- Retry one record with `append_once`, an atomic batch with
  `append_many_once`, or independent records with `append_keyed`. Reuse
  the original keys and bytes. Completed keys survive garbage collection.
- All profiles read a fresh manifest before new claims. Ordinary appends
  that exhaust their retries on confirmed conflicts remain retryable.
- Replay from a position with `replay_from`, resume from
  `Record::checkpoint`, and follow new writes with `tail` or `tail_from`.
- Drain a shared writer with `flush` or `shutdown`. Use
  `Error::retry_advice` to distinguish safe retries from durable writes
  and uncertain outcomes. Reconcile uncertain ordinary writes before
  resubmitting them.

### Recovery and maintenance

- Recover unpublished fragments on open and resume interrupted garbage
  collection. Reader cursors bound how far collection can advance.
  Deregister a stopped reader with `CursorStore::remove` and its witness.
- Compact completed receipts into an immutable index while writers run.
  Use `compact_receipts_with_options` to bound page concurrency and
  `cleanup_receipt_archive` to reclaim abandoned archive objects.
- Share batch receipts across eligible keys. Interleaved retries read each
  group at most once per lookup pass. Retrying a recently archived key
  alongside new keys preserves batching of the new records.
- Monitor storage, reader, writer and maintenance activity through
  OpenTelemetry and tracing.

### Storage requirements

The store must support atomic creation, ETag-conditional updates and
read-after-write consistency. Use a fresh prefix for each log. Version
0.1.0 reads the v5 binary manifest and does not migrate experimental
formats. Use the same version for all writers and maintenance jobs.
Include the entire log prefix in backups, including `idempotency/groups/`.

See the [operations guide](docs/operations.md) for permissions, recovery
procedures and the limits of retrying an incomplete write after collection.
