mod meter;
mod publication;
use casita::experimental::{
    object_store::{
        aws::{AmazonS3Builder, Checksum},
        prefix::PrefixStore,
    },
    wal3_storage,
};
use std::sync::Arc;
type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let endpoint = std::env::var("S3WAL_TEST_ENDPOINT")?;
    let reps = std::env::args()
        .nth(1)
        .ok_or("repetitions")?
        .parse::<usize>()?;
    let endpoint = meter::forward(&endpoint).await?;
    let builder = AmazonS3Builder::new()
        .with_bucket_name("s3wal-tests")
        .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY")?)
        .with_region("us-east-1")
        .with_endpoint(endpoint)
        .with_allow_http(true);
    let wal_client = Arc::new(builder.clone().build()?);
    let payload_client = Arc::new(builder.with_checksum_algorithm(Checksum::SHA256).build()?);
    for rotation in 0..reps {
        let prefix = format!("bench-{rotation}");
        let client = Arc::new(PrefixStore::new(wal_client.clone(), prefix.clone()));
        let payloads = Arc::new(PrefixStore::new(payload_client.clone(), prefix));
        let wal = Arc::new(wal3_storage::Storage::new(client));
        let result = publication::compare(wal, payloads, rotation).await?;
        println!("{result}");
    }
    Ok(())
}
