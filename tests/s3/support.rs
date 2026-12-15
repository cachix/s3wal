use std::sync::Arc;

use object_store::{aws::AmazonS3Builder, prefix::PrefixStore};
use s3wal::Storage;

pub fn storage() -> Storage {
    Storage::new(store())
}

/// Use a unique prefix per test, including when tests share a MinIO bucket.
pub fn store() -> Arc<dyn object_store::ObjectStore> {
    let Ok(endpoint) = std::env::var("S3WAL_TEST_ENDPOINT") else {
        return Arc::new(object_store::memory::InMemory::new());
    };
    let store = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID").expect("test access key"))
        .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY").expect("test secret key"))
        .with_region("us-east-1")
        .with_bucket_name("s3wal-tests")
        .build()
        .unwrap();
    let prefix = format!("test-{}", uuid::Uuid::new_v4());
    Arc::new(PrefixStore::new(store, prefix))
}
