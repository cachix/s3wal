# s3wal

A Rust write-ahead log for S3 and compatible object stores.

Each append returns a position. Save the next position in your application’s
checkpoint so you can resume replay after a restart.
Multiple writers can share a log using S3 conditional writes, without a
separate coordination service.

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

**If you retry writes**, use `log.append_once("order-42-paid", data).await?`.
Retry with the same key and bytes to get the original position. For
[batch retries](https://github.com/cachix/s3wal/blob/main/docs/operations.md#batch-retries),
use `append_many_once` when the whole batch must commit together or
`append_keyed` when each record needs its own key.

## Guides

- [Choose a writer profile](https://github.com/cachix/s3wal/blob/main/docs/operations.md#writer-profiles)
- [Handle retries and recover after a crash](https://github.com/cachix/s3wal/blob/main/docs/operations.md#retry-a-write-safely)
- [Retain records for readers and collect old data](https://github.com/cachix/s3wal/blob/main/docs/operations.md#garbage-collection-and-recovery)
- [Run benchmarks and compare results](https://github.com/cachix/s3wal/tree/main/benchmarks)
- [Run the tests](https://github.com/cachix/s3wal/blob/main/docs/testing.md)

Derived from [Chroma's wal3](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3).
Licensed under [Apache 2.0](https://github.com/cachix/s3wal/blob/main/LICENSE).
