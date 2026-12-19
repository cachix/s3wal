# Changelog

## 0.1.0

First standalone release of `s3wal`, extracted from Chroma's wal3. The crate
uses `object_store` and has no Chroma dependencies.

- Append individual records or atomic batches and replay them by log position.
- Open a log with `open`, stream records with `replay_from`, and follow
  new writes with `tail` or `tail_from`.
- Retry `append_once` with the same key and payload across writers and
  restarts. Completed receipts survive garbage collection.
- Retry an atomic batch with `append_many_once` or group independently
  retryable records with `append_keyed`.
- Compact completed receipts online into indexed pages. Upgrade and drain
  older writers before enabling the `s3wal-v4` manifest. Fragments stay at v2.
- Reclaim abandoned archive objects online with `cleanup_receipt_archive`.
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

Start with a fresh prefix. The `s3wal-v2` manifest and binary fragments
are incompatible with wal3 and experimental `s3wal-v1` logs. The backend
must support atomic creation, ETag-conditional updates and read-after-write
consistency.
