# Changelog

## 0.2.0

This release introduces `Writer` and `Reader` for application code and
moves storage components to `s3wal::low_level`. On new logs, keyed retries
return the original position even if a writer crashed after publication
and garbage collection has since removed the record.

### Migrating from 0.1.0

Upgrade readers, writers and maintenance jobs before creating v6 logs.
Version 0.1.0 cannot open them. Existing logs stay on v5, where pending
retries can still expire after collection. Check the format with
`reader.storage_format().await?`. See the [storage format guide](docs/operations.md#storage-format)
for compatibility details.

| 0.1.0 | 0.2.0 |
| --- | --- |
| `open(store, prefix)` | Same call, now returns `Writer`. |
| `open_or_initialize(store, prefix, id)` | `builder(store, prefix).writer_id(id).open()` |
| `open_with_profile(store, prefix, id, profile)` | `builder(store, prefix).writer_id(id).profile(profile).open()` |
| `open_reader(store, prefix)` | Same call, now returns `Reader`. |
| `writer.reader(Default::default()).await?` | `writer.reader()` |
| `oldest_timestamp()`, `next_write_timestamp()` | `oldest_position()`, `next_position()` on readers and manifests. The fields on `ManifestBounds` follow the same naming. |
| `RecordStream<'_>` | `RecordStream` owns its reader. |
| `append_with_options_outcome(data, None)` | Use `writer.append(data)` and `Error::retry_advice`. Typed outcomes remain available on low-level writers. |
| `garbage_collect(&options, None)` | `writer.garbage_collect()`. Custom retry settings and `ThrottleOptions` are in `s3wal::low_level`. |
| Split GC phases 1, 2 and 3 | `writer.prepare_collection(keep_at_least)`, `writer.publish_collection(&plan)`, `writer.finish_collection(&plan)`. |
| `ManifestManager::install` | Removed. Use `initialize_from_manifest` for a new log and `writer.publish_collection(&plan)` to advance retention on an existing log. |
| `CursorName<'_>`, `witness.cursor` | `CursorName` owns its name. Read the checkpoint through `witness.cursor()`. |
| Factories, storage, generic handles, scans, pins, raw maintenance functions | Import from `s3wal::low_level`. Convert an open handle with `into_low_level()`. |
| Manifest literals | Construct with `low_level::Manifest::new_empty(writer)`. Inspect the format via `manifest.storage_format()`. |

Use `builder(store, prefix).open_existing().await?` to recover a log
without creating a missing one. The writer ID and profile are optional.
Use `writer.cursors()` and `Cursor::at(position)` for named checkpoints.
Create names with `CursorName::new` and obtain witnesses from the registry.
The unchecked name constructor and placeholder witness constructor are gone.

Use `reader.info().await?` to obtain both positions and the format from
one manifest. `close()` now drains admitted work like `shutdown()`. Release
low-level fragment pins before either call. The low-level
`AppendOutcome` now warns when discarded.

### Storage and reliability

- All profiles read a fresh manifest before new claims. Ordinary appends
  that exhaust their retries on confirmed conflicts remain retryable.
- Deregister a stopped reader with `CursorStore::remove` and its witness.
- New logs use v6. GC preserves keyed results before retiring fragments,
  including when publication succeeded and the writer crashed. Retrying
  a displaced claim can safely move it past a retired slot.
- Keyed retries return `InvalidReceipt` when a retained fragment has the
  claimed upload ID but contradicts the receipt's timestamp or contents.
  Previously a retry could append the same key at a second position.
- V6 adds at most eight bytes to the manifest. Fragment and snapshot
  formats are unchanged.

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
- Replay from a position with `replay_from`, resume from
  `Record::checkpoint`, and follow new writes with `tail` or `tail_from`.
- Drain a shared writer with `flush` or `shutdown`. Use
  `Error::retry_advice` to distinguish safe retries from durable writes
  and uncertain outcomes. Reconcile uncertain ordinary writes before
  resubmitting them.

### Recovery and maintenance

- Recover unpublished fragments on open and resume interrupted garbage
  collection. Reader cursors bound how far collection can advance.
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
