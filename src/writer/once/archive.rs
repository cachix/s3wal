//! Offline merge of completed receipts. The root manifest CAS is the
//! commit point. Both sides of the switch can tolerate duplicate objects.
use futures::future::try_join_all;
use serde::{de::DeserializeOwned, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use super::{hash, Receipt};
use crate::{storage::PutMode, Error, LogPosition, S3LogWriter, Storage, StorageError};

const PAGE: usize = 4096;
type Entries = BTreeMap<String, (String, LogPosition)>;
// Last key of each non-overlapping segment -> content hash.
type Index = BTreeMap<String, String>;

pub(crate) fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

async fn read<T: DeserializeOwned>(store: &Storage, root: &str, id: &str) -> Result<T, Error> {
    if !valid_hash(id) {
        return Err(Error::InvalidReceipt);
    }
    let bytes = store.get(&format!("{root}{id}")).await.map_err(Arc::new)?;
    if hash(&bytes) != id {
        return Err(Error::InvalidReceipt);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::InvalidReceipt)
}

async fn write(store: &Storage, root: &str, object: &impl Serialize) -> Result<String, Error> {
    let bytes = serde_json::to_vec(object).map_err(|_| Error::InvalidReceipt)?;
    let id = hash(&bytes);
    let path = format!("{root}{id}");
    match store.put_bytes(&path, bytes, PutMode::Create.into()).await {
        Ok(_) => (),
        Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => {
            // A retry can meet a segment left by an interrupted merge.
            if hash(&store.get(&path).await.map_err(Arc::new)?) != id {
                return Err(Error::InvalidReceipt);
            }
        }
        Err(e) => return Err(Arc::new(e).into()),
    }
    Ok(id)
}

pub(in crate::writer) struct Archive {
    root: String,
    index: Index,
    cached: tokio::sync::Mutex<Option<(String, Entries)>>,
}

impl S3LogWriter {
    pub(super) async fn receipt_index(&self) -> Result<Option<&Archive>, Error> {
        let factory = &self.new_manifest_publisher;
        let store = &factory.storage;
        // The archive is immutable for the lifetime of an open handle.
        let archive = self
            .archive
            .get_or_try_init(|| async {
                let (writer, _) = self.ensure_open().await?;
                let Some(id) = writer.manifest_manager.latest().manifest.receipt_archive else {
                    return Ok::<_, Error>(None);
                };
                let root = format!("{}/idempotency/archive/", factory.prefix);
                let index: Index = read(store, &root, &id).await?;
                if index.is_empty()
                    || index
                        .iter()
                        .any(|(key, id)| !valid_hash(key) || !valid_hash(id))
                {
                    return Err(Error::InvalidReceipt);
                }
                Ok(Some(Archive {
                    root,
                    index,
                    cached: Default::default(),
                }))
            })
            .await?;
        Ok(archive.as_ref())
    }

    pub(super) async fn archived(
        &self,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let store = &self.new_manifest_publisher.storage;
        let Some(archive) = self.receipt_index().await? else {
            return Ok(None);
        };
        let Some((_, id)) = archive
            .index
            .range::<str, _>((std::ops::Bound::Included(key), std::ops::Bound::Unbounded))
            .next()
        else {
            return Ok(None);
        };
        let mut cached = archive.cached.lock().await;
        if cached.as_ref().is_none_or(|(current, _)| current != id) {
            *cached = Some((id.clone(), read(store, &archive.root, id).await?));
        }
        match cached.as_ref().unwrap().1.get(key) {
            Some((digest, at)) if digest == payload => Ok(Some(*at)),
            Some(_) => Err(Error::IdempotencyConflict),
            None => Ok(None),
        }
    }
}

async fn flush(
    store: &Storage,
    root: &str,
    entries: &mut Entries,
    index: &mut Index,
) -> Result<(), Error> {
    let last = entries.last_key_value().unwrap().0.clone();
    index.insert(last, write(store, root, entries).await?);
    entries.clear();
    Ok(())
}

/// Compact completed receipts, returning the number of individual objects retired.
/// Pending claims stay in place. Retrying after interruption is safe.
///
/// **Offline maintenance only.** Stop all clients, drain outstanding requests
/// and exclude other maintenance for the entire operation. Reopen all handles
/// afterwards, including after an error. The first merge upgrades the manifest
/// to v3. Older clients cannot open it. Back up the entire prefix together.
pub async fn compact_receipts(store: &Storage, prefix: &str) -> Result<usize, Error> {
    crate::storage::validate_prefix(prefix)?;
    let path = crate::manifest::manifest_path(prefix);
    let (bytes, tag) = store.get_with_e_tag(&path).await.map_err(Arc::new)?;
    let tag = tag.ok_or(Error::InvalidReceipt)?;
    let mut manifest = crate::interfaces::s3::decode_manifest(&bytes)?;
    let root = format!("{prefix}/idempotency/archive/");
    let hot = format!("{prefix}/idempotency/v1/");
    let mut paths = store.list_prefix(&hot).await.map_err(Arc::new)?;
    paths.sort_unstable();
    let mut paths = paths.into_iter().peekable();
    let previous: Index = match &manifest.receipt_archive {
        Some(id) => read(store, &root, id).await?,
        None => Index::new(),
    };
    let mut index = Index::new();
    let mut entries = Entries::new();
    let mut retired = Vec::new();
    // Merge sorted live keys with one previous page at a time. Never
    // materialize the full history of payloads or positions in memory.
    for page in previous.iter().map(Some).chain([None]) {
        let mut old = match page {
            Some((last, id)) => {
                let entries: Entries = read(store, &root, id).await?;
                if entries.keys().next_back() != Some(last) {
                    return Err(Error::InvalidReceipt);
                }
                entries
            }
            None => Entries::new(),
        };
        let bound = page.map(|(last, _)| format!("{hot}{last}"));
        loop {
            let mut chunk = Vec::new();
            while chunk.len() < 16 {
                let Some(path) = paths.next_if(|p| bound.as_ref().is_none_or(|last| p <= last))
                else {
                    break;
                };
                chunk.push(path);
            }
            if chunk.is_empty() {
                break;
            }
            let receipts = try_join_all(chunk.iter().map(|p| Receipt::load(store, p))).await?;
            for (p, receipt) in chunk.into_iter().zip(receipts) {
                let key = p
                    .strip_prefix(&hot)
                    .filter(|s| valid_hash(s))
                    .ok_or(Error::InvalidReceipt)?;
                let (receipt, _) = receipt.ok_or(Error::InvalidReceipt)?;
                if !receipt.committed {
                    continue;
                }
                let value = (receipt.payload, receipt.position);
                while old.keys().next().is_some_and(|k| k.as_str() < key) {
                    let (k, v) = old.pop_first().unwrap();
                    entries.insert(k, v);
                    if entries.len() == PAGE {
                        flush(store, &root, &mut entries, &mut index).await?;
                    }
                }
                if old.remove(key).is_some_and(|prior| prior != value) {
                    return Err(Error::InvalidReceipt);
                }
                entries.insert(key.to_owned(), value);
                retired.push(p);
                if entries.len() == PAGE {
                    flush(store, &root, &mut entries, &mut index).await?;
                }
            }
        }
        for (k, v) in old {
            entries.insert(k, v);
            if entries.len() == PAGE {
                flush(store, &root, &mut entries, &mut index).await?;
            }
        }
    }
    if !entries.is_empty() {
        flush(store, &root, &mut entries, &mut index).await?;
    }
    if index.is_empty() {
        return Ok(0);
    }
    let id = write(store, &root, &index).await?;
    if manifest.receipt_archive.as_ref() != Some(&id) {
        manifest.receipt_archive = Some(id.clone());
        let bytes = crate::interfaces::s3::encode_manifest(&manifest)?;
        store
            .put_bytes(&path, bytes, tag.update().into())
            .await
            .map_err(Arc::new)?;
    }
    // A failed or ambiguous root write above must never reach deletion.
    let mut live: HashSet<_> = index.into_values().collect();
    live.insert(id);
    let count = retired.len();
    for p in store.list_prefix(&root).await.map_err(Arc::new)? {
        let id = p
            .strip_prefix(&root)
            .filter(|s| valid_hash(s))
            .ok_or(Error::InvalidReceipt)?;
        if !live.contains(id) {
            retired.push(p);
        }
    }
    for chunk in retired.chunks(1000) {
        store.delete_many(chunk).await.map_err(Arc::new)?;
    }
    Ok(count)
}
