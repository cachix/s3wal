use std::sync::Arc;

use crate::storage::Storage;
use object_store::Attributes;

use crate::interfaces::{FragmentUploader, UploadResult};
use crate::{Error, FragmentSeqNo, LogPosition, MarkDirty};

/// Uploads fragments to S3 storage.
pub struct S3FragmentUploader {
    storage: Storage,
    prefix: String,
    mark_dirty: Arc<dyn MarkDirty>,
}

impl S3FragmentUploader {
    /// Creates a new S3FragmentUploader.
    pub fn new(storage: Storage, prefix: String, mark_dirty: Arc<dyn MarkDirty>) -> Self {
        Self {
            storage,
            prefix,
            mark_dirty,
        }
    }
}

#[async_trait::async_trait]
impl FragmentUploader<(FragmentSeqNo, LogPosition)> for S3FragmentUploader {
    /// upload a fragment
    async fn upload_fragment(
        &self,
        pointer: &(FragmentSeqNo, LogPosition),
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error> {
        let messages_len = messages.len();
        let upload = crate::interfaces::batch_manager::upload_fragment(
            &self.storage,
            &self.prefix,
            pointer.0,
            pointer.1,
            messages,
            fragment_attributes,
            epoch_micros,
        );
        let mark_dirty = async {
            match self.mark_dirty.mark_dirty(pointer.1, messages_len).await {
                Ok(_) | Err(Error::LogContentionDurable) => Ok(()),
                Err(err) => Err(err),
            }
        };
        let (upload, marked) = futures::future::join(upload, mark_dirty).await;
        let (path, setsum, num_bytes) = upload?;
        if let Err(error) = marked {
            // Recovery will retry the hook. Replaying a successful upload
            // could append the same records at a different position.
            tracing::warn!(%error, "mark_dirty failed after fragment creation");
            return Err(Error::LogContentionDurable);
        }
        Ok(UploadResult {
            path,
            setsum,
            num_bytes,
        })
    }

    fn storage(&self) -> &Storage {
        &self.storage
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }
}
