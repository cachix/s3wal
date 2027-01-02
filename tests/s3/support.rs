use std::sync::Arc;

use object_store::client::ReqwestConnector;
use s3wal::low_level::Storage;

#[path = "client.rs"]
mod client;
pub use client::*;

pub fn storage() -> Storage {
    Storage::new(store())
}

/// Use a unique prefix per test, including when tests share an S3 bucket.
pub fn store() -> Arc<dyn object_store::ObjectStore> {
    store_with_connector(ReqwestConnector::default())
}
