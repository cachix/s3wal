# s3wal

A Rust write-ahead log for S3 and compatible object stores.

Each append returns a position. Save the next position in your application’s
checkpoint so you can resume replay after a restart.
Multiple writers can share a log using S3 conditional writes, without a
separate coordination service.

## Try it locally

In a Rust project, add s3wal from GitHub and Tokio from crates.io.

```sh
cargo add s3wal --git https://github.com/cachix/s3wal
cargo add tokio --features macros,rt-multi-thread
```

This example writes an order event and reads it back in memory. It runs
without AWS credentials. Paste it into `src/main.rs` and run `cargo run`.

```rust
use std::sync::Arc;
use s3wal::{object_store::memory::InMemory, open_or_initialize, Limits};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = InMemory::new();
    let log = open_or_initialize(Arc::new(store), "orders", "writer-1").await?;
    let start = log.append(b"order-42 paid".to_vec()).await?;

    let reader = log.reader(Default::default()).await.ok_or("no reader")?;
    for fragment in reader.scan(start, Limits::UNLIMITED).await? {
        let (_, records, _, _) = reader.read_records(&fragment).await?;
        for (position, bytes) in records {
            if position >= start {
                println!("{} {}", position.offset(), String::from_utf8(bytes)?);
            }
        }
    }
    log.close().await?;
    Ok(())
}
```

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

**If you retry writes**, include a stable operation ID in each record and
use `append_with_options_outcome`. A write can succeed even if its response
is lost. For an `Indeterminate` outcome, reopen the log and check for the
operation ID before retrying.

## Guides

- [Choose a writer profile](https://github.com/cachix/s3wal/blob/main/docs/operations.md#writer-profiles)
- [Handle retries and recover after a crash](https://github.com/cachix/s3wal/blob/main/docs/operations.md#append-outcomes)
- [Retain records for readers and collect old data](https://github.com/cachix/s3wal/blob/main/docs/operations.md#garbage-collection-and-recovery)
- [Run benchmarks and compare results](https://github.com/cachix/s3wal/tree/main/benchmarks)
- [Run the tests](https://github.com/cachix/s3wal/blob/main/docs/testing.md)

Derived from [Chroma's wal3](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3).
Licensed under [Apache 2.0](https://github.com/cachix/s3wal/blob/main/LICENSE).
