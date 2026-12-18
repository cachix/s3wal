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
- Compact completed receipts offline into indexed segments. The first
  merge upgrades the root to `s3wal-v3` while keeping the v2 fragment format.
- Choose `Latency`, `Throughput` or `MultiWriter` scheduling when opening a writer.
- Distinguish committed, durable, retryable and indeterminate outcomes.
  Reconcile indeterminate writes by operation ID before retrying.
- Recover unpublished fragments on open and resume interrupted garbage
  collection using cursors and retention bounds.

Start with a fresh prefix. The `s3wal-v2` manifest and binary fragments
are incompatible with wal3 and experimental `s3wal-v1` logs. The backend
must support atomic creation, ETag-conditional updates and read-after-write
consistency.
