# s3wal

A Rust write-ahead log for S3 and compatible object stores. Writers create
immutable Parquet fragments and publish them by conditionally updating a JSON
manifest. Readers use the manifest to find records by log position.

## Quick start

```rust
use std::sync::Arc;
use s3wal::{object_store::memory::InMemory, Limits, LogReaderOptions};

#[tokio::main]
async fn main() -> Result<(), s3wal::Error> {
    let store = Arc::new(InMemory::new());
    let log = s3wal::open_or_initialize(store, "orders", "writer-1").await?;
    let pos = log.append(b"order received".to_vec()).await?;

    let reader = log.reader(LogReaderOptions::default()).await.unwrap();
    let fragments = reader.scan(pos, Limits::UNLIMITED).await?;
    let (_, records, _, _) = reader.read_parquet(&fragments[0]).await?;
    assert_eq!(records[0], (pos, b"order received".to_vec()));
    log.close().await
}
```

With an existing S3 bucket, construct the store using the AWS configuration
in your environment. Choose a separate prefix for each log.

```no_run
use std::sync::Arc;
use s3wal::object_store::aws::AmazonS3Builder;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let store = AmazonS3Builder::from_env().with_bucket_name("my-bucket").build()?;
let log = s3wal::open_or_initialize(Arc::new(store), "orders", "writer-1").await?;
log.append(b"order received".to_vec()).await?;
log.close().await?;
# Ok(())
# }
```

The backend must support atomic create, conditional updates using ETags, and
read-after-write consistency. Configure encryption on the bucket or client.
The optional attributes in the low-level writer API apply to fragment uploads.

## Concurrent writers

Use `append_with_options_outcome` to distinguish a committed position from
contention. A retryable append can be retried. A durable append has written
the fragment but raced during publication. With an indeterminate outcome,
check the stable log before deciding whether to retry. Blind retries can
duplicate records.

## Tests

Run `cargo test --locked` for the in-memory suite and local HTTP tests.
To also exercise the S3 integration tests against MinIO, create a disposable
bucket named `s3wal-tests` in `us-east-1`, set `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` to the test credentials, and run

```sh
S3WAL_TEST_ENDPOINT=http://127.0.0.1:9000 cargo test --locked
```

Each test uses a unique prefix. Discard the bucket after testing.

## Origin

Extracted from [Chroma wal3 at 0c870b8](https://github.com/domenkozar/chroma/tree/0c870b88a3b93dd67e60acf49c7e49ba2016de3c/rust/wal3)
under the Apache 2.0 license (see `LICENSE`). The fork retains the S3 log format,
typed append outcomes, and conditional manifest refresh. It replaces Chroma
dependencies with `object_store` and omits the Spanner replication backend.
The original design notes in `DESIGN.md` describe the storage protocol and
historical Chroma deployment, including some APIs that differ from this crate.
