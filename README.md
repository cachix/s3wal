# s3wal

A Rust write-ahead log for S3 and compatible object stores.

Each log is an ordered sequence of records under one bucket prefix.
Multiple writers can append to the same log using S3 conditional writes,
without a separate coordination service. Each append returns a position
you can use to replay records after a restart.

**Version 0.2.0 creates new logs in [storage format v6](https://github.com/cachix/s3wal/blob/main/docs/operations.md#storage-format).**
Opening a v5 log preserves its format. Upgrade readers, writers and
maintenance jobs before creating v6 logs. Use the same version for all
writers and maintenance jobs and a fresh prefix for each new log.

## Try it locally

Add s3wal, Futures and Tokio to your application.

```sh
cargo add s3wal@0.2.0
cargo add futures
cargo add tokio --features macros,rt-multi-thread
```

For a local checkout, replace the first command with
`cargo add s3wal --path /path/to/s3wal`.

This example writes an order event and reads it back in memory. It runs
without AWS credentials. Paste it into `src/main.rs` and run `cargo run`.

```rust
use std::sync::Arc;
use futures::TryStreamExt;
use s3wal::object_store::memory::InMemory;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = InMemory::new();
    let log = s3wal::open(Arc::new(store), "orders").await?;
    let start = log.append(b"order-42 paid".to_vec()).await?;

    let mut records = log.replay_from(start);
    while let Some(record) = records.try_next().await? {
        println!("{} {}", record.position.offset(), String::from_utf8(record.data)?);
    }
    log.close().await?;
    Ok(())
}
```

Save `record.checkpoint()` after processing a record. Pass that position to
`replay_from` to resume, or `tail_from` to keep following new records.
For new records only, call `log.tail().await?` before the next write.

## Open a log

`s3wal::open(store, prefix)` returns a `Writer` and creates the log if
needed. For a service that must only write to an existing log, use
`open_existing`. Both writer modes recover unpublished uploads.

```rust,no_run
# use std::sync::Arc;
# async fn run(store: Arc<dyn s3wal::object_store::ObjectStore>) -> Result<(), s3wal::Error> {
let log = s3wal::builder(store.clone(), "orders")
    .writer_id("ingest")
    .profile(s3wal::Profile::Throughput)
    .open_existing()
    .await?;
let position = log.append_once("order-42-paid", b"paid".to_vec()).await?;
log.close().await?;

let reader = s3wal::open_reader(store, "orders").await?;
let info = reader.info().await?;
assert!(position < info.next_position);
let mut records = reader.replay_from(position);
# Ok(()) }
```

Use `open_reader` with read-only credentials or `log.reader()` to share
an open writer's snapshot cache. Call `reader.info().await?` to read
`oldest_position`, `next_position` and `storage_format` from one manifest.
Replay streams own their reader and can outlive either handle.
`log.close().await?` drains admitted writes before stopping the worker.
Use `log.shutdown().await?` when sharing the writer through `Arc`.

For custom storage, imports and direct fragment access, see
`s3wal::low_level`. The [0.2 migration guide](https://github.com/cachix/s3wal/blob/main/CHANGELOG.md#migrating-from-010)
lists the public API changes.

## Use S3

Set your AWS credentials and region, then replace the `InMemory::new()`
line with a store pointing to an existing bucket.

```rust,no_run
use s3wal::object_store::aws::AmazonS3Builder;

let store = AmazonS3Builder::from_env()
    .with_bucket_name("my-bucket")
    .build()
    .expect("invalid S3 configuration");
```

The prefix (`orders`) identifies the log. Use a fresh prefix for each new
log and the same prefix to reopen it. An S3-compatible store must support
atomic creation, conditional updates with ETags, and read-after-write
consistency.

## How it works

### Architecture

s3wal runs inside your application. Writers batch records into immutable
objects called **fragments**. Each log has a single **manifest** that
indexes its fragments in order. Adding a fragment to the manifest
publishes its records for readers.

```text
Application process                         S3 log prefix

LogWriter ── batch and upload ────────────► Fragments
          └─ publish using the last ETag ─► Manifest

LogReader ◄─ find ranges by position ────── Manifest and snapshots
          ◄─ fetch and verify records ───── Fragments
```

Writers and readers can run in separate processes. A read-only consumer
can use `open_reader` without starting a writer or recovering uploads.

### Storage layout

A **position** identifies one record. A **fragment number** identifies
one batch. As the log grows, s3wal moves older fragment references into
immutable **snapshots** to keep the manifest small. The records stay in
their original fragments.

```text
orders/manifest/MANIFEST
├── Snapshot   → fragments 1–8    (positions 1–80)
├── Fragment 9                    (positions 81–90)
└── Fragment 10                   (positions 91–93)
```

| Object under `orders/` | Purpose |
| --- | --- |
| `manifest/MANIFEST` | Checksummed binary log index, updated conditionally by ETag |
| `log/Bucket=<bucket>/FragmentSeqNo=<number>.s3wal` | Immutable batch of length-prefixed records with a CRC32 checksum |
| `snapshot/SNAPSHOT.<setsum>` | Index of older fragments or other snapshots |
| `idempotency/claims/<page>` | Shared pages of pending and completed receipts |
| `idempotency/groups/<upload-id>` | Immutable answers for a batch of independent keys until compaction |
| `idempotency/archive/` | Immutable pages of compacted receipts |
| `cursor/REGISTRY` | Each consumer's first required position and the collector's reservation |
| `gc/GARBAGE` | Saved plan for resuming interrupted garbage collection |
| `admission/` | Advisory tickets for competing keyed writers |

### Write path

The next append starts at position 94 in fragment 11. An active writer
with the current manifest can publish an ordinary append in two S3
requests when there is no contention or snapshot rollover.

```text
Application        LogWriter                              S3
    │                  │                                   │
    │── append ───────►│                                   │
    │                  │── PUT fragment 11 ───────────────►│
    │                  │   If-None-Match: *                │
    │                  │◄─ Created ────────────────────────│
    │                  │── PUT manifest ──────────────────►│
    │                  │   If-Match: previous ETag         │
    │                  │◄─ Published, new ETag ────────────│
    │◄─ position 94 ───│                                   │
```

The first request succeeds only if the fragment path is free. The second
succeeds only if the manifest still has the ETag the writer read earlier.

### Concurrent writers and crash recovery

If two writers race for fragment 11, both derive the same object path
from its number. Only one can create it. The other writer can refresh
its view, help publish the winning fragment if necessary, and try its
own records at the next available position.

| What happened? | How recovery works |
| --- | --- |
| The writer stopped before sending the fragment. | Another writer can create fragment 11. |
| The fragment PUT timed out. | The writer checks the stored bytes, including the upload ID. If the result remains uncertain, [reconcile the operation](https://github.com/cachix/s3wal/blob/main/docs/operations.md#append-outcomes) before resubmitting. |
| The writer crashed after upload but before publication. | The manifest still ends at fragment 10. A writer opening the log checks for fragment 11 and can validate and publish it. |
| The manifest changed before publication. | S3 rejects the stale update. The writer checks whether another writer already published its fragment. |
| Publication succeeded but the caller missed the reply. | Readers can see the record. Retrying an ordinary append can duplicate it. |

All writers for a log compete to update one manifest. Share a writer to
batch concurrent appends and spread the cost of both writes across many
records. If you only need ordering within each account, you can
[partition by account](https://github.com/cachix/s3wal/blob/main/examples/partitioned.rs).
Each prefix has its own order and checkpoints.

### Retrying a write

If you plan to retry, use `log.append_once("order-42-paid", data).await?`
on the first attempt.
s3wal stores a receipt so a retry with the same key and bytes can return
the original position. On v6 logs, garbage collection completes pending
receipts for published writes before retiring their records. On v5 logs,
keep records long enough to [resolve pending retries](https://github.com/cachix/s3wal/blob/main/docs/operations.md#when-collection-overtakes-a-retry).

For [batch retries](https://github.com/cachix/s3wal/blob/main/docs/operations.md#batch-retries),
use `append_many_once` when the whole batch must commit together or
`append_keyed` when each record needs its own key.

Run `log.compact_receipts().await?` to
[archive completed keys](https://github.com/cachix/s3wal/blob/main/docs/operations.md#compact-completed-receipts)
while the log is live. Use `log.cleanup_receipt_archive().await?` to
[reclaim abandoned pages](https://github.com/cachix/s3wal/blob/main/docs/operations.md#reclaim-abandoned-archive-objects)
after an interrupted compaction.

### Keeping records for readers

Replay verifies each fragment and yields records in position order.
Save `record.checkpoint()` alongside the state changes from that record.
If you run garbage collection, also keep a cursor for each consumer at
the first position it still needs. Use `log.cursors()` to access the
registry and `Cursor::at(position)` to create a checkpoint. Replay alone does not protect records
from collection. The collector uses the lowest cursor and removes only
whole fragments, updating the manifest before deleting objects.
After registering cursors, run `log.garbage_collect().await?` to retire
records that all consumers have processed.

## Guides

- [Explore the design and tradeoffs](https://github.com/cachix/s3wal/blob/main/docs/DESIGN.md)
- [Choose a writer profile](https://github.com/cachix/s3wal/blob/main/docs/operations.md#writer-profiles)
- [Handle retries and recover after a crash](https://github.com/cachix/s3wal/blob/main/docs/operations.md#retry-a-write-safely)
- [Retain records for readers and collect old data](https://github.com/cachix/s3wal/blob/main/docs/operations.md#garbage-collection-and-recovery)
- [Run benchmarks and compare results](https://github.com/cachix/s3wal/tree/main/benchmarks)
- [Run the tests](https://github.com/cachix/s3wal/blob/main/docs/testing.md)

Derived from [Chroma's wal3](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3).
Licensed under [Apache 2.0](https://github.com/cachix/s3wal/blob/main/LICENSE).
