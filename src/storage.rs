//! Storage operations for S3-compatible logs. A store must support atomic
//! create, ETag-based conditional updates and read-after-write consistency.

use std::sync::{atomic::AtomicU64, Arc};

use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, GetOptions, ObjectStore, ObjectStoreExt, Result, UpdateVersion};
pub use object_store::{Error as StorageError, PutMode, PutOptions};

/// Opaque S3 entity tag, including any quotes returned by the store.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ETag(pub String);

impl ETag {
    pub(crate) fn update(&self) -> PutMode {
        PutMode::Update(UpdateVersion {
            e_tag: Some(self.0.clone()),
            version: None,
        })
    }
}

/// A shared handle to a single bucket.
#[derive(Clone, Debug)]
pub struct Storage(Arc<dyn ObjectStore>);

impl Storage {
    /// Wrap an S3 client or another store with the same conditional write semantics.
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self(store)
    }

    /// Create an isolated, volatile store for tests and examples.
    pub fn in_memory() -> Self {
        Self::new(Arc::new(object_store::memory::InMemory::new()))
    }

    pub async fn get(&self, key: &str) -> Result<Arc<Vec<u8>>> {
        Ok(self.get_with_e_tag(key).await?.0)
    }

    pub async fn get_with_e_tag(&self, key: &str) -> Result<(Arc<Vec<u8>>, Option<ETag>)> {
        self.read(key, GetOptions::default()).await
    }

    async fn read(&self, key: &str, options: GetOptions) -> Result<(Arc<Vec<u8>>, Option<ETag>)> {
        let response = self.0.get_opts(&Path::parse(key)?, options).await?;
        let tag = response.meta.e_tag.clone().map(ETag);
        Ok((Arc::new(response.bytes().await?.to_vec()), tag))
    }

    /// Only a NotModified response means the cached value is still valid.
    pub async fn get_if_modified(
        &self,
        key: &str,
        tag: &ETag,
    ) -> Result<Option<(Arc<Vec<u8>>, Option<ETag>)>> {
        let options = GetOptions::default().with_if_none_match(Some(&tag.0));
        match self.read(key, options).await {
            Err(StorageError::NotModified { .. }) => Ok(None),
            other => other.map(Some),
        }
    }

    pub async fn confirm_same(&self, key: &str, tag: &ETag) -> Result<bool> {
        let meta = self.0.head(&Path::parse(key)?).await?;
        Ok(meta.e_tag.as_ref() == Some(&tag.0))
    }

    pub async fn put_bytes(
        &self,
        key: &str,
        bytes: Vec<u8>,
        options: PutOptions,
    ) -> Result<Option<ETag>> {
        let result = self
            .0
            .put_opts(&Path::parse(key)?, bytes.into(), options)
            .await?;
        Ok(result.e_tag.map(ETag))
    }

    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.0
            .list(Some(&Path::parse(prefix)?))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        self.0.delete(&Path::parse(key)?).await
    }

    pub(crate) async fn delete_many(&self, keys: &[String]) -> Result<()> {
        let paths = keys
            .iter()
            .map(Path::parse)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut results = self
            .0
            .delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed());
        while let Some(result) = results.next().await {
            match result {
                Ok(_) | Err(StorageError::NotFound { .. }) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct StorageWrapper {
    pub region: String,
    pub storage: Storage,
    pub prefix: String,
    pub counter: Arc<AtomicU64>,
}

impl StorageWrapper {
    /// Creates a new StorageWrapper.
    pub fn new(region: String, storage: Storage, prefix: String) -> Self {
        Self {
            region,
            storage,
            prefix,
            counter: Arc::new(AtomicU64::new(0)),
        }
    }
}
