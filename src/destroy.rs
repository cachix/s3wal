use std::sync::Arc;

use futures::TryStreamExt;

use crate::interfaces::ManifestPublisher;
use crate::manifest::{manifest_path, snapshot_setsum};
use crate::writer::{valid_group, valid_hash, valid_page, valid_ticket, DELETE_BATCH_SIZE};
use crate::{
    parse_fragment_path, unprefixed_fragment_path, unprefixed_snapshot_path, Error, FragmentSeqNo,
};

// A fragment basename alone also matches objects in nested logs. Only
// accept the exact relative keys that this log can write.
fn owned_key(path: &str) -> bool {
    if path.starts_with("log/") {
        return parse_fragment_path(path).is_some_and(|seq| {
            seq >= FragmentSeqNo::BEGIN && path == unprefixed_fragment_path(seq)
        });
    }
    if path.starts_with("snapshot/") {
        return snapshot_setsum(path).is_ok_and(|sum| path == unprefixed_snapshot_path(sum));
    }
    path == crate::gc::GARBAGE_PATH
        || path == crate::cursors::REGISTRY_PATH
        || path.strip_prefix("admission/").is_some_and(valid_ticket)
        || path
            .strip_prefix("idempotency/claims/")
            .is_some_and(valid_page)
        || path
            .strip_prefix("idempotency/groups/")
            .is_some_and(valid_group)
        || path
            .strip_prefix("idempotency/archive/")
            .is_some_and(valid_hash)
}

/// Destroy the log addressed by this manifest publisher. Stop all writers
/// and maintenance first. An unknown key, including a nested log, aborts
/// the preflight before any deletes. Retry after a storage failure.
pub async fn destroy(manifest_publisher: &dyn ManifestPublisher) -> Result<(), Error> {
    let (storage, prefix) = manifest_publisher.manifest_target();
    crate::storage::validate_prefix(prefix)?;
    if manifest_publisher.manifest_load().await?.is_none() {
        tracing::warn!("refusing to erase {prefix} without a manifest");
        return Ok(());
    }

    let root = format!("{prefix}/");
    let manifest = manifest_path(prefix);
    // Check the entire prefix before deleting. Stream it again to keep
    // memory bounded even for a log with millions of live fragments.
    for deleting in [false, true] {
        let mut keys = storage.stream_keys(prefix).map_err(Arc::new)?;
        let mut batch = Vec::with_capacity(DELETE_BATCH_SIZE);
        let mut found_manifest = false;
        while let Some(key) = keys.try_next().await.map_err(Arc::new)? {
            if key == manifest {
                found_manifest = true;
                continue;
            }
            if !key.strip_prefix(&root).is_some_and(owned_key) {
                return Err(Error::GarbageCollection(format!(
                    "unrecognized log object: {key}"
                )));
            }
            if deleting {
                batch.push(key);
                if batch.len() == DELETE_BATCH_SIZE {
                    storage.delete_many(&batch).await.map_err(Arc::new)?;
                    batch.clear();
                }
            }
        }
        if !found_manifest {
            return Err(Error::UninitializedLog);
        }
        if !batch.is_empty() {
            storage.delete_many(&batch).await.map_err(Arc::new)?;
        }
    }

    // Leave the manifest in place until all other deletes have succeeded
    // so that an interrupted destroy can be retried.
    let mut remaining = storage.stream_keys(prefix).map_err(Arc::new)?;
    while let Some(key) = remaining.try_next().await.map_err(Arc::new)? {
        if key != manifest {
            return Err(Error::GarbageCollection(format!(
                "object left after destroy: {key}"
            )));
        }
    }
    storage.delete_many(&[manifest]).await.map_err(Arc::new)?;
    Ok(())
}
