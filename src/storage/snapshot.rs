//! Share overlapping creates of a content-addressed snapshot. Each writer
//! still publishes its own manifest with the original ETag.
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
};

use tokio::sync::watch;

use super::{object_path, PutMode, Storage, StorageError};

type Key = (usize, String);
static PENDING: LazyLock<Mutex<HashMap<Key, watch::Receiver<()>>>> = LazyLock::new(Mutex::default);

struct Pending(Key);

pub(crate) enum SnapshotCreate {
    Created,
    /// Another request supplied the bytes. Check them against our pointer.
    Existing,
}

impl Drop for Pending {
    fn drop(&mut self) {
        PENDING.lock().unwrap().remove(&self.0);
    }
}

impl Storage {
    pub(crate) async fn create_snapshot(
        &self,
        path: &str,
        data: bytes::Bytes,
    ) -> object_store::Result<SnapshotCreate> {
        let location = object_path(path)?;
        // Opening a writer wraps the same client in a fresh Storage. The
        // borrowed Arc keeps the client address unique throughout the PUT.
        let key = (
            Arc::as_ptr(&self.client).cast::<()>() as usize,
            path.to_owned(),
        );
        let (done, pending) = loop {
            let mut other = {
                let mut uploads = PENDING.lock().unwrap();
                if let Some(rx) = uploads.get(&key) {
                    rx.clone()
                } else {
                    let (tx, rx) = watch::channel(());
                    uploads.insert(key.clone(), rx);
                    break (tx, Pending(key));
                }
            };
            // A closed channel without a value means cancellation or
            // failure. Compete for the next attempt in that case.
            if other.changed().await.is_ok() {
                return Ok(SnapshotCreate::Existing);
            }
        };
        tracing::trace!(name: "snapshot_put", "writing snapshot");
        let _permit = self.operations.acquire().await.unwrap();
        crate::metrics::operation("put");
        crate::metrics::bytes("put", data.len());
        let result = self
            .client
            .put_opts(&location, data.into(), PutMode::Create.into())
            .await;
        // Forget the attempt before waking waiters. GC can delete snapshots,
        // so a later caller must never reuse a completed upload.
        drop(pending);
        let outcome = match result {
            Ok(_) => SnapshotCreate::Created,
            Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => {
                SnapshotCreate::Existing
            }
            Err(error) => return Err(error),
        };
        let _ = done.send(());
        Ok(outcome)
    }
}
