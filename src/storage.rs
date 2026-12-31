//! Storage operations for S3-compatible logs. A store must support atomic
//! create, ETag-based conditional updates and read-after-write consistency.

mod snapshot;
pub(crate) use snapshot::SnapshotCreate;

use std::sync::Arc;

use crate::{metrics, FragmentSeqNo};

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

// Path::parse silently strips a leading or trailing slash. Never let a
// noncanonical key or prefix address another log, even through low-level APIs.
fn object_path(key: &str) -> Result<Path> {
    let path = Path::parse(key)?;
    if key.is_empty() || path.as_ref() != key {
        return Err(object_store::path::Error::EmptySegment { path: key.into() }.into());
    }
    Ok(path)
}

pub(crate) fn validate_prefix(prefix: &str) -> std::result::Result<(), crate::Error> {
    object_path(prefix)
        .map(|_| ())
        .map_err(|_| crate::Error::InvalidPrefix(prefix.to_owned()))
}

/// A conditional conflict can be a retry of our own successful upload.
pub(crate) enum FragmentConflict {
    /// Compare the entire object, including the upload ID, immediately.
    VerifyUpload,
    /// The caller resolves the slot through its durable receipt.
    ReconcileReceipt,
}

/// A shared handle to a single bucket.
#[derive(Clone, Debug)]
pub struct Storage {
    client: Arc<dyn ObjectStore>,
    operations: Arc<tokio::sync::Semaphore>,
}

const MAX_IN_FLIGHT: usize = 64;

impl Storage {
    /// Wrap an S3 client or another store with the same conditional write semantics.
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            client: store,
            operations: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT)),
        }
    }

    pub(crate) fn same_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.client, &other.client)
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
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("get");
        let response = self.client.get_opts(&object_path(key)?, options).await?;
        let tag = response.meta.e_tag.clone().map(ETag);
        let data = response.bytes().await?;
        metrics::bytes("get", data.len());
        Ok((Arc::new(data.to_vec()), tag))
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

    pub(crate) async fn head(&self, key: &str) -> Result<object_store::ObjectMeta> {
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("head");
        self.client.head(&object_path(key)?).await
    }

    pub async fn confirm_same(&self, key: &str, tag: &ETag) -> Result<bool> {
        let meta = self.head(key).await?;
        Ok(meta.e_tag.as_ref() == Some(&tag.0))
    }

    pub async fn put_bytes(
        &self,
        key: &str,
        bytes: impl Into<object_store::PutPayload>,
        options: PutOptions,
    ) -> Result<Option<ETag>> {
        let bytes = bytes.into();
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("put");
        metrics::bytes("put", bytes.content_length());
        let result = self
            .client
            .put_opts(&object_path(key)?, bytes, options)
            .await?;
        Ok(result.e_tag.map(ETag))
    }

    pub(crate) async fn create_fragment(
        &self,
        key: &str,
        data: Vec<u8>,
        attributes: Option<object_store::Attributes>,
        conflict: FragmentConflict,
    ) -> std::result::Result<(), crate::Error> {
        let path = object_path(key).map_err(Arc::new)?;
        let _permit = self.operations.acquire().await.unwrap();
        let payload = bytes::Bytes::from(data);
        let mut options = PutOptions::from(PutMode::Create);
        options.attributes = attributes.unwrap_or_default();
        let mut retried = false;
        loop {
            metrics::operation("put");
            metrics::bytes("put", payload.len());
            let write_error = match self
                .client
                .put_opts(&path, payload.clone().into(), options.clone())
                .await
            {
                Ok(_) => return Ok(()),
                Err(
                    err @ (StorageError::PermissionDenied { .. }
                    | StorageError::Unauthenticated { .. }
                    | StorageError::NotSupported { .. }
                    | StorageError::NotImplemented { .. }),
                ) if !retried => return Err(Arc::new(err).into()),
                Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. })
                    if matches!(conflict, FragmentConflict::ReconcileReceipt) =>
                {
                    return Err(crate::Error::LogContentionRetry);
                }
                Err(err) => err,
            };
            // Compare the entire fragment, including its unique upload ID.
            metrics::operation("get");
            let current = async { self.client.get(&path).await?.bytes().await }.await;
            if let Ok(bytes) = &current {
                metrics::bytes("get", bytes.len());
            }
            match current {
                Ok(bytes) if bytes == payload => return Ok(()),
                Ok(_) => return Err(crate::Error::LogContentionRetry),
                Err(StorageError::NotFound { .. })
                    if !retried && matches!(write_error, StorageError::Generic { .. }) =>
                {
                    // A transport failure can precede delivery. The original
                    // PUT could still arrive, so repeat only the exact same
                    // conditional create, never an append at another position.
                    tracing::debug!(key, "retrying missing fragment after a failed PUT");
                    metrics::event("fragment_retry");
                    retried = true;
                }
                Err(read_error) => {
                    tracing::warn!(key, %write_error, %read_error, "could not resolve fragment PUT");
                    return Err(crate::Error::LogContentionFailure);
                }
            }
        }
    }

    pub(crate) fn stream_keys(
        &self,
        prefix: &str,
    ) -> Result<futures::stream::BoxStream<'_, Result<String>>> {
        let path = object_path(prefix.strip_suffix('/').unwrap_or(prefix))?;
        metrics::operation("list");
        let keys = self
            .client
            .list(Some(&path))
            .map_ok(|meta| meta.location.to_string());
        Ok(stream::try_unfold(keys, move |mut keys| async move {
            let _permit = self.operations.acquire().await.unwrap();
            Ok(keys.try_next().await?.map(|key| (key, keys)))
        })
        .boxed())
    }

    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let path = object_path(prefix.strip_suffix('/').unwrap_or(prefix))?;
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("list");
        self.client
            .list(Some(&path))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
    }

    /// Stream keys in buckets that might contain retired fragments. The
    /// caller still checks each key, including those in the boundary bucket.
    pub(crate) async fn list_retired_candidates(
        &self,
        prefix: &str,
        limit: FragmentSeqNo,
    ) -> Result<impl futures::Stream<Item = Result<String>> + Unpin + '_> {
        let root = format!("{prefix}/{}", crate::FRAGMENT_PREFIX_WITH_TRAILING_SLASH);
        let bucket_prefix = format!("{root}Bucket=");
        let last = FragmentSeqNo::from_u64(limit.as_u64().saturating_sub(1)).bucket();
        let buckets = if last == 0 {
            // No discovery request when the first bucket is the only candidate.
            vec![object_path(&format!("{bucket_prefix}{last:016x}"))?]
        } else {
            // GC can leave arbitrarily large gaps. Discover existing buckets
            // instead of probing every historical bucket or assuming LIST order.
            let path = object_path(root.trim_end_matches('/'))?;
            let _permit = self.operations.acquire().await.unwrap();
            metrics::operation("list_delimited");
            match self.client.list_with_delimiter(Some(&path)).await {
                Ok(list) => list
                    .common_prefixes
                    .into_iter()
                    .filter(|p| bucket_start(p, &bucket_prefix).is_some_and(|start| start <= last))
                    .collect(),
                // Preserve support for stores that only implement flat listing.
                Err(StorageError::NotSupported { .. } | StorageError::NotImplemented { .. }) => {
                    vec![path]
                }
                Err(error) => return Err(error),
            }
        };
        let keys = stream::iter(buckets)
            .flat_map(move |bucket| {
                metrics::operation("list");
                self.client.list(Some(&bucket))
            })
            .map_ok(|meta| meta.location.to_string());
        // Release capacity before handing a key to a consumer that may
        // itself need a permit to delete a batch.
        Ok(stream::try_unfold(keys, move |mut keys| async move {
            let _permit = self.operations.acquire().await.unwrap();
            Ok(keys.try_next().await?.map(|key| (key, keys)))
        })
        .boxed())
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("delete");
        self.client.delete(&object_path(key)?).await
    }

    pub(crate) async fn delete_many(&self, keys: &[String]) -> Result<()> {
        let paths = keys
            .iter()
            .map(|key| object_path(key))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let _permit = self.operations.acquire().await.unwrap();
        metrics::operation("delete_many");
        let mut results = self
            .client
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

/// Match only the fixed-width, aligned bucket names used for fragment keys.
fn bucket_start(path: &Path, prefix: &str) -> Option<u64> {
    let hex = path.as_ref().strip_prefix(prefix)?;
    let start = FragmentSeqNo::from_u64(u64::from_str_radix(hex, 16).ok()?).bucket();
    (hex == format!("{start:016x}")).then_some(start)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sweep_skips_buckets_at_and_above_the_exclusive_limit() {
        let storage = Storage::in_memory();
        let key = |n| crate::prefixed_fragment_path("test", FragmentSeqNo::from_u64(n));
        for path in [
            key(1),
            key(4096),
            key(8192),
            key(12288),
            "test/log/Bucket=0000000000000002/foreign".into(),
            "test/log/Bucket=0/foreign".into(),
            "test/log/nested/foreign".into(),
        ] {
            storage
                .put_bytes(&path, vec![1], Default::default())
                .await
                .unwrap();
        }
        // Check the actual listing, before the per-key deletion filter.
        for (limit, expected) in [
            (4096, vec![key(1)]),
            (8192, vec![key(1), key(4096)]),
            (8193, vec![key(1), key(4096), key(8192)]),
        ] {
            let mut candidates: Vec<_> = storage
                .list_retired_candidates("test", FragmentSeqNo::from_u64(limit))
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            candidates.sort_unstable();
            assert_eq!(candidates, expected);
        }
    }
}
