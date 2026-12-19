//! Append-only logical index, copy-on-write B+ tree. The manifest's index
//! digest is the generation. A fresh claim checks it *after* conditional
//! create so retirement cannot turn an old key into a new operation.
use super::{hash, Receipt, Uuid};
use crate::{
    storage::PutMode, Error, LogPosition, ManifestManager, ManifestRefresh, S3LogWriter, Storage,
    StorageError,
};
use futures::{future::try_join_all, TryStreamExt};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

const PAGE: usize = 4096;
const FANOUT: usize = 16;
const DEPTH: u8 = 32;
type Entries = BTreeMap<String, (String, LogPosition)>;
type Children = BTreeMap<String, Link>;

#[derive(Clone, Deserialize, Serialize)]
struct Link {
    id: String,
    // ASCII bitmap. Empty on internal links and legacy leaves.
    filter: String,
}

#[derive(Deserialize, Serialize, Default)]
struct Directory {
    level: u8,
    children: Children,
}

#[derive(Serialize, Deserialize)]
struct Stored<T> {
    // Failed proposals and superseded pages must never share names,
    // even if a concurrent merge builds identical logical contents.
    nonce: [u8; 16],
    data: T,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IndexFile {
    Current(Stored<Directory>),
    Legacy(BTreeMap<String, String>),
}
#[derive(Deserialize)]
#[serde(untagged)]
enum PageFile {
    Current(Stored<Entries>),
    Legacy(Entries),
}

pub(crate) fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn probes(key: &str, n: usize) -> impl Iterator<Item = (usize, u8)> + '_ {
    // Independent words of the already hashed key. Six bits per printable
    // character let probes address individual bytes without decoding.
    (0..5).map(move |i| {
        let word = u32::from_str_radix(&key[i * 8..i * 8 + 8], 16).unwrap() as usize;
        let bit = word % (n * 6);
        (bit / 6, 1 << (bit % 6))
    })
}

fn filter(entries: &Entries) -> String {
    let mut bytes = vec![0u8; (entries.len() * 10).div_ceil(6)];
    for key in entries.keys() {
        for (i, mask) in probes(key, bytes.len()) {
            bytes[i] |= mask;
        }
    }
    // 0..63 mapped to 48..111, including backslash escaped by serde.
    bytes.into_iter().map(|b| char::from(b + 48)).collect()
}

impl Link {
    fn possible(&self, key: &str) -> bool {
        self.filter.is_empty()
            || probes(key, self.filter.len())
                .all(|(i, mask)| (self.filter.as_bytes()[i] - 48) & mask != 0)
    }
}

struct Tree<'a> {
    store: &'a Storage,
    root: String,
}

impl<'a> Tree<'a> {
    fn new(store: &'a Storage, prefix: &str) -> Self {
        Self {
            store,
            root: format!("{prefix}/idempotency/archive/"),
        }
    }

    async fn read<T: DeserializeOwned>(&self, id: &str) -> Result<T, Error> {
        if !valid_hash(id) {
            return Err(Error::InvalidReceipt);
        }
        let bytes = self
            .store
            .get(&format!("{}{id}", self.root))
            .await
            .map_err(Arc::new)?;
        if hash(&bytes) != id {
            return Err(Error::InvalidReceipt);
        }
        serde_json::from_slice(&bytes).map_err(|_| Error::InvalidReceipt)
    }

    async fn directory(&self, id: &str) -> Result<Directory, Error> {
        let dir = match self.read(id).await? {
            IndexFile::Current(file) => file.data,
            IndexFile::Legacy(old) => Directory {
                level: 0,
                children: old
                    .into_iter()
                    .map(|(k, id)| {
                        (
                            k,
                            Link {
                                id,
                                filter: String::new(),
                            },
                        )
                    })
                    .collect(),
            },
        };
        if dir.level > DEPTH
            || dir.children.is_empty()
            || dir.children.iter().any(|(key, v)| {
                !valid_hash(key)
                    || !valid_hash(&v.id)
                    || !v.filter.bytes().all(|b| (48..=111).contains(&b))
            })
        {
            return Err(Error::InvalidReceipt);
        }
        Ok(dir)
    }

    async fn page(&self, id: &str) -> Result<Entries, Error> {
        let entries = match self.read(id).await? {
            PageFile::Current(file) => file.data,
            PageFile::Legacy(old) => old,
        };
        if entries.is_empty() || entries.len() > PAGE || entries.keys().any(|k| !valid_hash(k)) {
            return Err(Error::InvalidReceipt);
        }
        Ok(entries)
    }
}

// Bounded cache keyed by immutable identity, shared across generations.
#[derive(Default)]
pub(in crate::writer) struct Archive {
    generation: Mutex<Option<Option<String>>>,
    dirs: Mutex<VecDeque<(String, Arc<Directory>)>>,
    pages: Mutex<VecDeque<(String, Arc<Entries>)>>,
}

async fn cached<T>(
    cache: &Mutex<VecDeque<(String, Arc<T>)>>,
    id: &str,
    capacity: usize,
    load: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<Arc<T>, Error> {
    {
        let mut items = cache.lock().unwrap();
        if let Some(i) = items.iter().position(|(key, _)| key == id) {
            let hit = items.remove(i).unwrap();
            let result = hit.1.clone();
            items.push_back(hit);
            crate::metrics::event("archive_hit");
            return Ok(result);
        }
    }
    crate::metrics::event("archive_miss");
    let item = Arc::new(load.await?);
    let mut items = cache.lock().unwrap();
    if items.len() == capacity {
        items.pop_front();
    }
    items.push_back((id.to_string(), item.clone()));
    Ok(item)
}

impl Archive {
    async fn find(
        &self,
        tree: &Tree<'_>,
        mut id: String,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        for _ in 0..=DEPTH {
            let dir = cached(&self.dirs, &id, 16, tree.directory(&id)).await?;
            let Some((_, link)) = dir
                .children
                .range::<str, _>((std::ops::Bound::Included(key), std::ops::Bound::Unbounded))
                .next()
            else {
                return Ok(None);
            };
            if dir.level > 0 {
                id = link.id.clone();
                continue;
            }
            if !link.possible(key) {
                crate::metrics::event("archive_negative");
                return Ok(None);
            }
            let entries = cached(&self.pages, &link.id, 4, tree.page(&link.id)).await?;
            return match entries.get(key) {
                Some((digest, at)) if digest == payload => Ok(Some(*at)),
                Some(_) => Err(Error::IdempotencyConflict),
                None => Ok(None),
            };
        }
        Err(Error::InvalidReceipt)
    }
}

impl S3LogWriter {
    // All keyed operations on this handle hold the keyed gate.
    pub(super) async fn receipt_index(&self) -> Result<Option<String>, Error> {
        if let Some(generation) = self.archive.generation.lock().unwrap().clone() {
            return Ok(generation);
        }
        let (writer, _) = self.ensure_open().await?;
        let generation = writer.manifest_manager.latest().manifest.receipt_archive;
        self.observe_generation(generation.clone());
        Ok(generation)
    }

    pub(super) fn observe_generation(&self, generation: Option<String>) {
        *self.archive.generation.lock().unwrap() = Some(generation);
    }

    pub(super) async fn refresh_generation(&self) -> Result<(), Error> {
        let manifest = self
            .stream_reader()
            .manifest()
            .await?
            .ok_or(Error::UninitializedLog)?;
        self.observe_generation(manifest.receipt_archive);
        Ok(())
    }

    pub(super) async fn fence(&self, manager: &ManifestManager) -> Result<(), Error> {
        let view = manager.latest();
        let generation = match self.stream_reader().refresh_manifest(&view).await? {
            ManifestRefresh::Changed(next) => next.manifest.receipt_archive,
            ManifestRefresh::Unchanged => view.manifest.receipt_archive,
            ManifestRefresh::Missing => return Err(Error::UninitializedLog),
        };
        self.observe_generation(generation);
        Ok(())
    }

    // Once a key is in the index, any live object at its path is
    // redundant, including a delayed claim for a conflicting payload.
    pub(super) async fn check_claim(
        &self,
        path: &str,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let result = self.archived(key, payload).await;
        if matches!(result, Ok(Some(_)) | Err(Error::IdempotencyConflict)) {
            let _ = self.new_manifest_publisher.storage.delete(path).await;
        }
        result
    }

    pub(super) async fn archived(
        &self,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let factory = &self.new_manifest_publisher;
        let tree = Tree::new(&factory.storage, &factory.prefix);
        for _ in 0..8 {
            let Some(id) = self.receipt_index().await? else {
                return Ok(None);
            };
            let result = self.archive.find(&tree, id.clone(), key, payload).await;
            if !is_missing(&result) {
                return result;
            }
            self.refresh_generation().await?;
            if self.receipt_index().await?.as_ref() == Some(&id) {
                return result;
            }
        }
        Err(Error::LogContentionRetry)
    }
}

fn is_missing<T>(result: &Result<T, Error>) -> bool {
    matches!(result,Err(Error::StorageError(e)) if matches!(e.as_ref(),StorageError::NotFound{..}))
}

struct Merge<'a> {
    tree: Tree<'a>,
    created: Vec<String>,
    obsolete: Vec<String>,
}

fn blocks<V>(
    items: BTreeMap<String, V>,
    limit: usize,
) -> impl Iterator<Item = BTreeMap<String, V>> {
    let mut items = items.into_iter();
    std::iter::from_fn(move || {
        if items.len() == 0 {
            return None;
        }
        let size = items.len().div_ceil(items.len().div_ceil(limit));
        Some(items.by_ref().take(size).collect())
    })
}

impl<'a> Merge<'a> {
    fn new(store: &'a Storage, prefix: &str) -> Self {
        Self {
            tree: Tree::new(store, prefix),
            created: vec![],
            obsolete: vec![],
        }
    }

    async fn write<T: Serialize>(&mut self, data: T) -> Result<String, Error> {
        let file = Stored {
            nonce: *Uuid::new_v4().as_bytes(),
            data,
        };
        let bytes = serde_json::to_vec(&file).map_err(|_| Error::InvalidReceipt)?;
        let id = hash(&bytes);
        let path = format!("{}{id}", self.tree.root);
        self.tree
            .store
            .put_bytes(&path, bytes, PutMode::Create.into())
            .await
            .map_err(Arc::new)?;
        self.created.push(path);
        Ok(id)
    }

    async fn pages(&mut self, values: Entries) -> Result<Children, Error> {
        let mut children = Children::new();
        for entries in blocks(values, PAGE) {
            let last = entries.last_key_value().unwrap().0.clone();
            let filter = filter(&entries);
            let id = self.write(entries).await?;
            children.insert(last, Link { id, filter });
        }
        Ok(children)
    }

    async fn directories(&mut self, level: u8, children: Children) -> Result<Children, Error> {
        if level > DEPTH {
            return Err(Error::InvalidReceipt);
        }
        let mut parents = Children::new();
        for children in blocks(children, FANOUT) {
            let last = children.last_key_value().unwrap().0.clone();
            let id = self.write(Directory { level, children }).await?;
            parents.insert(
                last,
                Link {
                    id,
                    filter: String::new(),
                },
            );
        }
        Ok(parents)
    }

    // Only descend into child ranges with new keys. Reuse untouched links.
    async fn update(
        &mut self,
        id: String,
        dir: Directory,
        mut incoming: Entries,
    ) -> Result<Children, Error> {
        let mut children = Children::new();
        let mut links = dir.children.into_iter().peekable();
        while let Some((end, link)) = links.next() {
            let mut range = Entries::new();
            while incoming
                .keys()
                .next()
                .is_some_and(|k| k <= &end || links.peek().is_none())
            {
                let (k, v) = incoming.pop_first().unwrap();
                range.insert(k, v);
            }
            if range.is_empty() {
                children.insert(end, link);
                continue;
            }
            if dir.level == 0 {
                let mut entries = self.tree.page(&link.id).await?;
                if entries.keys().next_back() != Some(&end) {
                    return Err(Error::InvalidReceipt);
                }
                for (key, value) in range {
                    if entries.get(&key).is_some_and(|old| *old != value) {
                        return Err(Error::InvalidReceipt);
                    }
                    entries.insert(key, value);
                }
                self.obsolete.push(format!("{}{}", self.tree.root, link.id));
                children.extend(self.pages(entries).await?);
            } else {
                let child = self.tree.directory(&link.id).await?;
                if child.level + 1 != dir.level || child.children.keys().next_back() != Some(&end) {
                    return Err(Error::InvalidReceipt);
                }
                children.extend(Box::pin(self.update(link.id, child, range)).await?);
            }
        }
        self.obsolete.push(format!("{}{id}", self.tree.root));
        self.directories(dir.level, children).await
    }

    async fn build(&mut self, base: Option<String>, entries: Entries) -> Result<String, Error> {
        let (mut level, mut links) = if let Some(id) = base {
            let dir = self.tree.directory(&id).await?;
            (dir.level, self.update(id, dir, entries).await?)
        } else {
            let pages = self.pages(entries).await?;
            (0, self.directories(0, pages).await?)
        };
        while links.len() > 1 {
            level += 1;
            links = self.directories(level, links).await?;
        }
        Ok(links.pop_first().ok_or(Error::InvalidReceipt)?.1.id)
    }
}

async fn remove(store: &Storage, paths: &[String]) -> Result<(), Error> {
    for chunk in paths.chunks(1000) {
        store.delete_many(chunk).await.map_err(Arc::new)?;
    }
    Ok(())
}

enum Change<'a> {
    Compact(&'a Entries),
    Sweep(&'a [&'a str]),
}

impl Tree<'_> {
    // Leaf links identify the live pages without downloading their contents.
    // Walk depth first so only a single path of directories stays in memory.
    async fn protect(&self, dir: Directory, candidates: &mut HashSet<&str>) -> Result<(), Error> {
        for (end, link) in dir.children {
            candidates.remove(link.id.as_str());
            if dir.level > 0 {
                let child = self.directory(&link.id).await?;
                if child.level + 1 != dir.level || child.children.keys().next_back() != Some(&end) {
                    return Err(Error::InvalidReceipt);
                }
                Box::pin(self.protect(child, candidates)).await?;
            }
        }
        Ok(())
    }
}

impl Merge<'_> {
    async fn prepare(
        &mut self,
        base: Option<String>,
        change: &Change<'_>,
    ) -> Result<Option<(String, usize)>, Error> {
        match change {
            Change::Compact(entries) => Ok(Some((self.build(base, (*entries).clone()).await?, 0))),
            Change::Sweep(ids) => {
                let id = base.ok_or(Error::InvalidReceipt)?;
                let mut candidates: HashSet<_> = ids.iter().copied().collect();
                candidates.remove(id.as_str());
                self.tree
                    .protect(self.tree.directory(&id).await?, &mut candidates)
                    .await?;
                if candidates.is_empty() {
                    return Ok(None);
                }
                // Rotate the root even when the logical contents are unchanged.
                // All candidates were listed before we read this generation.
                // A proposal that could include one must either have won the
                // CAS first (forcing us to re-mark), or rebuild on our new
                // generation with fresh nonces. Never delete on an uncertain CAS.
                let next = self.build(Some(id), Entries::new()).await?;
                let count = candidates.len();
                self.obsolete.extend(
                    candidates
                        .into_iter()
                        .map(|id| format!("{}{id}", self.tree.root)),
                );
                Ok(Some((next, count)))
            }
        }
    }
}

async fn publish(store: &Storage, prefix: &str, change: Change<'_>) -> Result<usize, Error> {
    let path = crate::manifest::manifest_path(prefix);
    let load = || async {
        crate::interfaces::s3::manifest_load(&Default::default(), store, prefix)
            .await?
            .ok_or(Error::UninitializedLog)
    };
    let (mut manifest, mut tag) = load().await?;
    for _ in 0..16 {
        let base = manifest.receipt_archive.clone();
        let mut merge = Merge::new(store, prefix);
        let result = merge.prepare(base.clone(), &change).await;
        if is_missing(&result) {
            (manifest, tag) = load().await?;
            if base != manifest.receipt_archive {
                remove(store, &merge.created).await?;
                continue;
            }
        }
        let Some((next, reclaimed)) = result? else {
            return Ok(0);
        };
        // Ordinary appends and GC advance the root without changing the
        // generation. Rebase onto that exact manifest and retry just the CAS.
        for _ in 0..64 {
            manifest.receipt_archive = Some(next.clone());
            let bytes = crate::interfaces::s3::encode_manifest(&manifest)?;
            match store.put_bytes(&path, bytes, tag.update().into()).await {
                Ok(_) => return remove(store, &merge.obsolete).await.map(|()| reclaimed),
                Err(StorageError::Precondition { .. } | StorageError::AlreadyExists { .. }) => {
                    (manifest, tag) = load().await?;
                    crate::metrics::event("compaction_retry");
                    if manifest.receipt_archive.as_ref() == Some(&next) {
                        return remove(store, &merge.obsolete).await.map(|()| reclaimed);
                    }
                    if manifest.receipt_archive != base {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                Err(e) => return Err(Arc::new(e).into()),
            }
        }
        if manifest.receipt_archive == base {
            // Sixty-four failed rebases against the same generation are
            // enough. Avoid building another identical proposal.
            return Err(Error::LogContentionRetry);
        }
        // A hidden SDK retry can return a precondition error for a CAS
        // that actually succeeded. A later generation can still reference
        // some of our nodes. Never delete an ambiguous proposal here.
    }
    Err(Error::LogContentionRetry)
}

/// Merge completed receipts into immutable indexed pages while writers
/// and collectors run. Returns the number of individual receipts submitted
/// for retirement. Concurrent runs may count the same receipt.
///
/// Upgrade all writers before the first merge. Clients predating the v4
/// protocol cannot check generations after a delayed claim. The first
/// successful publication upgrades the root. Pending claims stay live.
pub async fn compact_receipts(store: &Storage, prefix: &str) -> Result<usize, Error> {
    crate::storage::validate_prefix(prefix)?;
    let _timer = crate::metrics::timer("compact");
    let hot = format!("{prefix}/idempotency/v1/");
    let mut paths = store.stream_keys(&hot).map_err(Arc::new)?;
    let mut count = 0;
    loop {
        let mut entries = Entries::new();
        let mut retire = vec![];
        let mut more = true;
        while more && retire.len() < PAGE * 2 {
            let mut chunk = vec![];
            while chunk.len() < 16 && retire.len() + chunk.len() < PAGE * 2 {
                let Some(path) = paths.try_next().await.map_err(Arc::new)? else {
                    more = false;
                    break;
                };
                chunk.push(path);
            }
            let loaded = try_join_all(chunk.iter().map(|path| Receipt::load(store, path))).await?;
            for (p, value) in chunk.into_iter().zip(loaded) {
                let key = p
                    .strip_prefix(&hot)
                    .filter(|k| valid_hash(k))
                    .ok_or(Error::InvalidReceipt)?;
                let Some((receipt, _)) = value else { continue };
                if !receipt.committed {
                    continue;
                }
                entries.insert(key.to_string(), (receipt.payload, receipt.position));
                retire.push(p);
            }
        }
        if !entries.is_empty() {
            publish(store, prefix, Change::Compact(&entries)).await?;
            remove(store, &retire).await?;
            count += retire.len();
            crate::metrics::progress("receipts", retire.len());
        }
        if !more {
            return Ok(count);
        }
    }
}

/// Reclaim abandoned receipt archive objects, including interrupted proposals.
/// Writers, compactors and other sweepers can keep running. Returns the number
/// of unreachable objects submitted for deletion, excluding replaced roots.
/// Overlapping runs may count the same objects. Repeat after interruption.
///
/// Run only after upgrading all clients as for [compact_receipts]. If the
/// first compaction stopped before publishing a root, cleanup finishes
/// compaction first. Never destroy, restore or reuse the prefix during a run.
pub async fn cleanup_receipt_archive(store: &Storage, prefix: &str) -> Result<usize, Error> {
    crate::storage::validate_prefix(prefix)?;
    let _timer = crate::metrics::timer("archive_cleanup");
    let root = Tree::new(store, prefix).root;
    // Bound memory independently of the size and ordering of the listing.
    let mut batches = store
        .stream_keys(&root)
        .map_err(Arc::new)?
        .try_chunks(16_384);
    let mut total = 0;
    let mut first = true;
    while let Some(paths) = batches.try_next().await.map_err(|e| Arc::new(e.1))? {
        let ids = paths
            .iter()
            .map(|path| {
                path.strip_prefix(&root)
                    .filter(|id| valid_hash(id))
                    .ok_or(Error::InvalidReceipt)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if first {
            first = false;
            let (manifest, _) =
                crate::interfaces::s3::manifest_load(&Default::default(), store, prefix)
                    .await?
                    .ok_or(Error::UninitializedLog)?;
            if manifest.receipt_archive.is_none() {
                // Older proposals based on None need a real first generation
                // before we can fence them. Never invent an empty archive.
                compact_receipts(store, prefix).await?;
            }
        }
        let count = publish(store, prefix, Change::Sweep(&ids)).await?;
        crate::metrics::progress("archive_cleanup", count);
        total += count;
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn filters_keep_every_member_and_reject_most_absent_keys() {
        let entries: Entries = (0..PAGE as u64)
            .map(|i| (hash(&i.to_be_bytes()), (String::new(), LogPosition::MIN)))
            .collect();
        let link = Link {
            id: String::new(),
            filter: filter(&entries),
        };
        assert!(entries.keys().all(|k| link.possible(k)));
        let probes = (10000u64..11000)
            .filter(|i| link.possible(&hash(&i.to_be_bytes())))
            .count();
        assert!(probes < 30);
    }

    #[tokio::test]
    async fn flat_archive_is_readable_and_upgraded_incrementally() {
        let store = Storage::in_memory();
        let tree = Tree::new(&store, "log");
        let page = Entries::from([(key(1), (hash(b"payload"), LogPosition::from_offset(1)))]);
        let write = async |bytes: Vec<u8>| {
            let id = hash(&bytes);
            store
                .put_bytes(&format!("{}{id}", tree.root), bytes, PutMode::Create.into())
                .await
                .unwrap();
            id
        };
        let page_id = write(serde_json::to_vec(&page).unwrap()).await;
        let old = write(serde_json::to_vec(&BTreeMap::from([(key(1), page_id)])).unwrap()).await;
        let cache = Archive::default();
        let mut merge = Merge::new(&store, "log");
        let next = merge
            .build(
                Some(old.clone()),
                Entries::from([(key(2), (hash(b"x"), LogPosition::from_offset(2)))]),
            )
            .await
            .unwrap();
        for root in [old, next] {
            assert_eq!(
                cache
                    .find(&tree, root, &key(1), &hash(b"payload"))
                    .await
                    .unwrap(),
                Some(LogPosition::from_offset(1))
            );
        }
    }

    #[tokio::test]
    async fn sweep_keeps_shared_descendants_across_listing_batches() {
        let store = Storage::in_memory();
        let mut merge = Merge::new(&store, "log");
        let mut leaves = Children::new();
        // Two levels of directories with one entry per leaf keep this
        // fixture small while exercising the same traversal as a large log.
        let payload = hash(b"payload");
        for i in 1..=17 {
            leaves.extend(
                merge
                    .pages(Entries::from([(
                        key(i),
                        (payload.clone(), LogPosition::from_offset(i)),
                    )]))
                    .await
                    .unwrap(),
            );
        }
        let dirs = merge.directories(0, leaves).await.unwrap();
        let root = merge
            .directories(1, dirs)
            .await
            .unwrap()
            .pop_first()
            .unwrap()
            .1
            .id;
        let mut manifest = crate::Manifest::new_empty("sweep");
        manifest.receipt_archive = Some(root);
        let path = crate::manifest::manifest_path("log");
        store
            .put_bytes(
                &path,
                crate::interfaces::s3::encode_manifest(&manifest).unwrap(),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        for i in 0..16_385 {
            store
                .put_bytes(
                    &format!("{}{i:064x}", merge.tree.root),
                    vec![],
                    PutMode::Create.into(),
                )
                .await
                .unwrap();
        }
        // A listing may still return the old root after an earlier batch
        // has already replaced it, so counts can include an extra deletion.
        assert!(cleanup_receipt_archive(&store, "log").await.unwrap() >= 16_385);
        assert_eq!(store.list_prefix(&merge.tree.root).await.unwrap().len(), 20);
        let manifest =
            crate::interfaces::s3::decode_manifest(&store.get(&path).await.unwrap()).unwrap();
        let current = manifest.receipt_archive.unwrap();
        let cache = Archive::default();
        for i in 1..=17 {
            assert_eq!(
                cache
                    .find(&merge.tree, current.clone(), &key(i), &payload)
                    .await
                    .unwrap(),
                Some(LogPosition::from_offset(i))
            );
        }
        assert_eq!(cleanup_receipt_archive(&store, "log").await.unwrap(), 0);
    }

    // Ordered, evenly spaced digest prefixes make the bulk load reproducible.
    // Remaining hash words supply independent probes for the leaf filters.
    fn key(i: u64) -> String {
        format!("{:08x}{}", i * 200, &hash(&i.to_be_bytes())[..56])
    }

    #[tokio::test]
    async fn archive_updates_one_path() {
        exercise(&[70_000]).await;
    }

    #[tokio::test]
    #[ignore = "archive benchmark, uses about 2 GB of temporary disk"]
    async fn archive_scale() {
        exercise(&[100_000, 1_000_000, 10_000_000]).await;
    }

    async fn exercise(sizes: &[u64]) {
        let temp = tempfile::tempdir().unwrap();
        let store = Storage::new(Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(temp.path()).unwrap(),
        ));
        let mut root = None;
        let mut from = 0;
        let payload = hash(b"payload");
        let start = Instant::now();
        for &n in sizes {
            while from < n {
                let to = n.min(from + 8192);
                let mut merge = Merge::new(&store, "log");
                let entries = (from..to)
                    .map(|i| {
                        (
                            key(2 * i),
                            (payload.clone(), LogPosition::from_offset(i + 1)),
                        )
                    })
                    .collect();
                root = Some(merge.build(root, entries).await.unwrap());
                remove(&store, &merge.obsolete).await.unwrap();
                from = to;
            }
            let elapsed = start.elapsed();
            let id = root.as_ref().unwrap();
            let tree = Tree::new(&store, "log");
            let cache = Archive::default();
            let depth = tree.directory(id).await.unwrap().level as usize + 2;
            let tick = Instant::now();
            for i in 0..1000 {
                let absent = key(2 * (n * i / 1000) + 1);
                assert_eq!(
                    cache
                        .find(&tree, id.clone(), &absent, &payload)
                        .await
                        .unwrap(),
                    None
                );
            }
            let misses = tick.elapsed();
            let tick = Instant::now();
            for i in 0..100 {
                let at = n * i / 100;
                assert_eq!(
                    cache
                        .find(&tree, id.clone(), &key(2 * at), &payload)
                        .await
                        .unwrap(),
                    Some(LogPosition::from_offset(at + 1))
                );
            }
            let hits = tick.elapsed();
            assert!(cache.pages.lock().unwrap().len() <= 4);
            assert!(cache.dirs.lock().unwrap().len() <= 16);
            let mut merge = Merge::new(&store, "log");
            let update =
                Entries::from([(key(1), (payload.clone(), LogPosition::from_offset(n + 1)))]);
            let next = merge.build(root.clone(), update).await.unwrap();
            assert_eq!(
                cache.find(&tree, next, &key(1), &payload).await.unwrap(),
                Some(LogPosition::from_offset(n + 1))
            );
            assert_eq!(merge.obsolete.len(), depth);
            remove(&store, &merge.created).await.unwrap();
            let peak = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
            let peak = peak
                .lines()
                .find(|line| line.starts_with("VmHWM"))
                .unwrap_or_default();
            eprintln!("keys={n} elapsed={elapsed:?} depth={depth} miss1000={misses:?} hit100={hits:?} rewritten={depth} created={} {peak}",merge.created.len());
        }
    }
}
