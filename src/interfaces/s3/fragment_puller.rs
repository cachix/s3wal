use std::sync::Arc;

use setsum::Setsum;

use crate::storage::{Storage, StorageError};

use crate::interfaces::FragmentConsumer;
use crate::{Error, Fragment, LogPosition, LogReaderOptions};

#[derive(Clone)]
pub struct S3FragmentPuller {
    storage: Arc<Storage>,
    prefix: String,
}

impl S3FragmentPuller {
    pub fn new(_: LogReaderOptions, storage: Arc<Storage>, prefix: String) -> Self {
        Self { storage, prefix }
    }
}

#[async_trait::async_trait]
impl FragmentConsumer for S3FragmentPuller {
    fn fragment_target(&self) -> (&Storage, &str) {
        (&self.storage, &self.prefix)
    }

    async fn read_bytes(&self, path: &str) -> Result<Arc<Vec<u8>>, Error> {
        match super::read_bytes(&self.storage, &self.prefix, path).await? {
            Some(bytes) => Ok(bytes),
            None => Err(Arc::new(StorageError::NotFound {
                path: path.into(),
                source: Box::new(std::io::Error::other("file not found")),
            })
            .into()),
        }
    }

    async fn parse_records(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        super::parse_records(bytes, Some(starting_log_position)).await
    }

    async fn parse_records_fast(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        super::parse_records_fast(bytes, Some(starting_log_position)).await
    }

    async fn read_fragment(
        &self,
        path: &str,
        starting_log_position: LogPosition,
    ) -> Result<Option<Fragment>, Error> {
        super::read_fragment(
            &self.storage,
            &self.prefix,
            path,
            Some(starting_log_position),
        )
        .await
    }
}
