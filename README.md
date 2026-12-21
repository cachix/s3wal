# s3wal

A Rust write-ahead log for S3 and compatible object stores.

Each log is an ordered sequence of records under one bucket prefix.
Multiple writers can append to the same log using S3 conditional writes,
without a separate coordination service. Each append returns a position
you can use to replay records after a restart.

## Try it locally

Add s3wal and the dependencies for this example to a Rust project.

```sh
cargo add s3wal --git https://github.com/cachix/s3wal
cargo add futures
cargo add tokio --features macros,rt-multi-thread
```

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

A writer batches records into immutable objects called **fragments**.
One **manifest** per log tells readers which fragments are published
and in what order. As the log grows, s3wal moves older fragment references
into **snapshots** to keep the manifest small.

```text
orders/manifest/MANIFEST
├── Snapshot   → fragments 1–8    (positions 1–80)
├── Fragment 9                    (positions 81–90)
└── Fragment 10                   (positions 91–93)
```

Suppose two writers race to append at position 94. Both try to create
fragment 11, and S3 accepts only one of those writes. To make the fragment
visible to readers, the winner updates the manifest using the ETag it read
earlier. S3 rejects the update if the manifest has changed.

If the winner crashes between upload and publication, the manifest still
ends at fragment 10. The next writer to open the log knows where to look
for fragment 11 because the fragment number determines its path. It can
then finish publishing the upload.

All writers for a log compete to update one manifest. Share a writer to
batch concurrent appends and spread the cost of both writes across many
records. If you only need ordering within each account, you can
[partition by account](https://github.com/cachix/s3wal/blob/main/examples/partitioned.rs).
Each prefix has its own order and checkpoints.

### Retrying a write

An append can succeed even if the caller times out. If you plan to retry,
use `log.append_once("order-42-paid", data).await?` on the first attempt.
s3wal stores a receipt so a retry with the same key and bytes can return
the original position. Completed receipts survive garbage collection.
Keep records long enough to [resolve pending retries](https://github.com/cachix/s3wal/blob/main/docs/operations.md#when-collection-overtakes-a-retry).

For [batch retries](https://github.com/cachix/s3wal/blob/main/docs/operations.md#batch-retries),
use `append_many_once` when the whole batch must commit together or
`append_keyed` when each record needs its own key.

### Keeping records for readers

Replay verifies each fragment and yields records in position order.
Save `record.checkpoint()` alongside the state changes from that record.
If you run garbage collection, also keep a cursor for each consumer at
the first position it still needs. Replay alone does not protect records
from collection. The collector uses the lowest cursor and removes only
whole fragments, updating the manifest before deleting objects.

## Guides

- [Choose a writer profile](https://github.com/cachix/s3wal/blob/main/docs/operations.md#writer-profiles)
- [Handle retries and recover after a crash](https://github.com/cachix/s3wal/blob/main/docs/operations.md#retry-a-write-safely)
- [Retain records for readers and collect old data](https://github.com/cachix/s3wal/blob/main/docs/operations.md#garbage-collection-and-recovery)
- [Run benchmarks and compare results](https://github.com/cachix/s3wal/tree/main/benchmarks)
- [Run the tests](https://github.com/cachix/s3wal/blob/main/docs/testing.md)

Derived from [Chroma's wal3](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3).
Licensed under [Apache 2.0](https://github.com/cachix/s3wal/blob/main/LICENSE).
