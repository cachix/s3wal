//! Immutable sorted runs over a copy-on-write B+ tree. The manifest's index
//! digest is the generation. Check it after claiming unless the batch's
//! conditional writes prove absence at the pre-claim manifest read.
#[cfg(test)]
use super::Receipt;
use super::{hash, hot, Uuid};
use crate::{
    storage::PutMode, Error, LogPosition, ManifestManager, ManifestRefresh, S3LogWriter, Storage,
    StorageError,
};
use futures::{StreamExt, TryStreamExt};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

const PAGE: usize = 4096;
// Only level zero carries membership filters. Keep those GETs small and
// give the cheaper routing levels room to cover the same key space.
const LEAF_LINKS: usize = 8;
const ROOT_LEAVES: usize = 16;
const BRANCHES: usize = 64;
const CACHED_DIRS: usize = 32;
const DEPTH: u8 = 32;
const GROUP: usize = PAGE * 2;
// Leave room for appends and maintenance sharing the storage handle.
const PAGE_CONCURRENCY: NonZeroUsize = NonZeroUsize::new(32).unwrap();
const FOLD_AT: usize = 8 * GROUP;

mod group;
mod packed;
mod runs;
mod xor8;
pub(crate) use group::valid_group;
pub(super) use group::MAX_GROUP_MEMBERS;
use packed::Page;
use runs::Index;
type Entries = BTreeMap<String, (String, LogPosition)>;
type Children = BTreeMap<String, Link>;

#[derive(Clone)]
struct Link {
    id: String,
    filter: Filter,
}

#[derive(Default)]
struct Directory {
    level: u8,
    children: Children,
}

// One table for validating object names and decoding canonical digest
// bytes. Uppercase and non-ASCII bytes must never alias a stored key.
const NIBBLE: [u8; 256] = {
    let mut table = [u8::MAX; 256];
    let mut i = 0;
    while i < 16 {
        table[b"0123456789abcdef"[i] as usize] = i as u8;
        i += 1;
    }
    table
};

pub(crate) fn valid_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| NIBBLE[b as usize] != u8::MAX)
}

// Decode a whole digest or just the words needed by a filter in one pass.
fn decode_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    if s.len() != 2 * N {
        return None;
    }
    let mut out = [0; N];
    for (byte, &[a, b]) in out.iter_mut().zip(s.as_bytes().as_chunks::<2>().0) {
        let hi = NIBBLE[a as usize];
        let lo = NIBBLE[b as usize];
        if hi | lo == u8::MAX {
            return None;
        }
        *byte = (hi << 4) | lo;
    }
    Some(out)
}

fn filter_word(key: &str, i: usize) -> u32 {
    // All keys come from validated paths, pages or freshly hashed IDs.
    u32::from_be_bytes(decode_hex(&key[8 * i..8 * i + 8]).unwrap())
}

// Every cold lookup pays for the run filters in the root. Give pages
// below it more bits to reduce false positives during duplicate checks.
const ROOT_BITS: usize = 11;
const BASE_BITS: usize = 14;

#[derive(Clone, Copy)]
enum PageKind {
    Run,
    Root,
    Base,
}

#[derive(Clone)]
enum Filter {
    Route,
    Bloom { bits: Vec<u8> },
    Xor { xor8: Vec<u8> },
}

impl Link {
    fn possible(&self, key: &str) -> bool {
        match &self.filter {
            Filter::Route => true,
            Filter::Xor { xor8 } => xor8::possible(xor8, key),
            Filter::Bloom { bits } => (1..8).all(|i| {
                let bit = filter_word(key, i) as usize % (bits.len() * 8);
                bits[bit / 8] & (1 << (bit % 8)) != 0
            }),
        }
    }
}

impl Directory {
    fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let index = packed::decode_index(bytes)?;
        if !index.runs.is_empty() {
            return Err(Error::InvalidReceipt);
        }
        Ok(index.base)
    }

    fn limit(level: u8) -> usize {
        if level == 0 {
            ROOT_LEAVES
        } else {
            BRANCHES
        }
    }

    fn validate(&self) -> Result<(), Error> {
        if self.level > DEPTH
            || self.children.is_empty()
            || self.children.len() > Self::limit(self.level)
            || self.children.iter().any(|(key, v)| {
                !valid_hash(key)
                    || !valid_hash(&v.id)
                    || match &v.filter {
                        Filter::Xor { xor8 } => self.level > 0 || xor8.len() != xor8::SIZE,
                        Filter::Route => self.level == 0,
                        Filter::Bloom { bits } => {
                            self.level > 0
                                || bits.is_empty()
                                || bits.len() > (PAGE * BASE_BITS).div_ceil(8)
                        }
                    }
            })
        {
            return Err(Error::InvalidReceipt);
        }
        Ok(())
    }

    fn child(&self, key: &str) -> Option<&Link> {
        self.children
            .range::<str, _>((std::ops::Bound::Included(key), std::ops::Bound::Unbounded))
            .next()
            .map(|(_, link)| link)
    }
}

struct Tree<'a> {
    store: &'a Storage,
    root: String,
    #[cfg(test)]
    reads: distributed::Reads,
}

impl<'a> Tree<'a> {
    fn new(store: &'a Storage, prefix: &str) -> Self {
        Self {
            store,
            root: format!("{prefix}/idempotency/archive/"),
            #[cfg(test)]
            reads: Default::default(),
        }
    }

    async fn verified(&self, id: &str) -> Result<Arc<Vec<u8>>, Error> {
        if !valid_hash(id) {
            return Err(Error::InvalidReceipt);
        }
        let bytes = self
            .store
            .get(&format!("{}{id}", self.root))
            .await
            .map_err(Arc::new)?;
        #[cfg(test)]
        self.reads.record(bytes.len());
        if hash(&bytes) != id {
            return Err(Error::InvalidReceipt);
        }
        Ok(bytes)
    }

    async fn directory(&self, id: &str) -> Result<Directory, Error> {
        Directory::decode(self.verified(id).await?.as_slice())
    }
}

// Bounded cache keyed by immutable identity, shared across generations.
#[derive(Default)]
pub(in crate::writer) struct Archive {
    generation: Mutex<Option<Option<String>>>,
    roots: Mutex<VecDeque<(String, Arc<Index>)>>,
    dirs: Mutex<VecDeque<(String, Arc<Directory>)>>,
    pages: Mutex<VecDeque<(String, Arc<Page>)>>,
    groups: Mutex<VecDeque<(String, Arc<group::Group>)>>,
    #[cfg(test)]
    serial_checks: bool,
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
    // A concurrent writer lookup or compactor may have filled the same slot.
    if let Some((_, hit)) = items.iter().find(|(key, _)| key == id) {
        return Ok(hit.clone());
    }
    if items.len() == capacity {
        items.pop_front();
    }
    items.push_back((id.to_string(), item.clone()));
    Ok(item)
}

impl Archive {
    async fn refresh(&self, store: &Storage, prefix: &str) -> Result<Option<String>, Error> {
        let (manifest, _) =
            crate::interfaces::s3::manifest_load(&Default::default(), store, prefix)
                .await?
                .ok_or(Error::UninitializedLog)?;
        *self.generation.lock().unwrap() = Some(manifest.receipt_archive.clone());
        Ok(manifest.receipt_archive)
    }

    // Writers seed the generation from their publisher. Maintenance loads
    // it lazily on the first pending receipt, sharing the same retry logic.
    async fn lookup(
        &self,
        store: &Storage,
        prefix: &str,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let cached = self.generation.lock().unwrap().clone();
        let mut generation = match cached {
            Some(id) => id,
            None => self.refresh(store, prefix).await?,
        };
        let tree = Tree::new(store, prefix);
        for _ in 0..8 {
            let Some(id) = generation else {
                return Ok(None);
            };
            let result = self.find(&tree, id.clone(), key, payload).await;
            if !is_missing(&result) {
                return result;
            }
            generation = self.refresh(store, prefix).await?;
            if generation.as_ref() == Some(&id) {
                return result;
            }
        }
        Err(Error::LogContentionRetry)
    }

    async fn find(
        &self,
        tree: &Tree<'_>,
        id: String,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let root = cached(&self.roots, &id, 1, tree.index(&id)).await?;
        // Runs are disjoint by key, even though their key ranges overlap.
        for run in root.runs.iter().rev() {
            if let Some(position) = self.find_in(tree, &run.directory, key, payload).await? {
                return Ok(Some(position));
            }
        }
        self.find_in(tree, &root.base, key, payload).await
    }

    async fn find_in(
        &self,
        tree: &Tree<'_>,
        root: &Directory,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let mut dir = root;
        let mut child;
        loop {
            let Some(link) = dir.child(key) else {
                return Ok(None);
            };
            let level = dir.level;
            if level > 0 {
                child = cached(&self.dirs, &link.id, CACHED_DIRS, tree.directory(&link.id)).await?;
                if child.level + 1 != level {
                    return Err(Error::InvalidReceipt);
                }
                dir = &child;
                continue;
            }
            if !link.possible(key) {
                crate::metrics::event("archive_negative");
                return Ok(None);
            }
            let page = cached(&self.pages, &link.id, 4, tree.leaf(&link.id)).await?;
            return page.find(key, payload);
        }
    }
}

impl S3LogWriter {
    // All keyed operations on this handle hold the keyed gate.
    pub(super) async fn receipt_index(&self) -> Result<Option<String>, Error> {
        if let Some(generation) = self.keyed().archive.generation.lock().unwrap().clone() {
            return Ok(generation);
        }
        let (writer, _) = self.ensure_open().await?;
        let generation = writer.manifest_manager.latest().manifest.receipt_archive;
        self.observe_generation(generation.clone());
        Ok(generation)
    }

    pub(super) fn observe_generation(&self, generation: Option<String>) {
        *self.keyed().archive.generation.lock().unwrap() = Some(generation);
    }

    pub(super) async fn refresh_generation(&self) -> Result<(), Error> {
        let factory = &self.new_manifest_publisher;
        self.keyed()
            .archive
            .refresh(&factory.storage, &factory.prefix)
            .await?;
        Ok(())
    }

    // The post-create read fences archive retirement and checks whether
    // a peer published our proposed slot. Keep the refreshed view for
    // reconciliation even when the fragment itself has since disappeared.
    pub(super) async fn refresh_claim(&self, manager: &mut ManifestManager) -> Result<bool, Error> {
        let view = manager.latest();
        match self.stream_reader().refresh_manifest(&view).await? {
            ManifestRefresh::Changed(next) => {
                let advanced =
                    next.manifest.next_write_timestamp() > view.manifest.next_write_timestamp();
                self.observe_generation(next.manifest.receipt_archive.clone());
                *manager = manager.fork_at(*next)?;
                Ok(advanced)
            }
            ManifestRefresh::Unchanged => {
                self.observe_generation(view.manifest.receipt_archive);
                Ok(false)
            }
            ManifestRefresh::Missing => Err(Error::UninitializedLog),
        }
    }

    // Once a key is in the index, any live object at its path is
    // redundant, including a delayed claim for a conflicting payload.
    pub(super) async fn check_claim(
        &self,
        page: &Arc<hot::Page>,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let result = self.archived(key, payload).await;
        if matches!(result, Ok(Some(_)) | Err(Error::IdempotencyConflict)) {
            let _ = page
                .retire(&self.new_manifest_publisher.storage, &[key.to_owned()])
                .await;
        }
        result
    }

    pub(super) async fn archived(
        &self,
        key: &str,
        payload: &str,
    ) -> Result<Option<LogPosition>, Error> {
        let factory = &self.new_manifest_publisher;
        self.keyed()
            .archive
            .lookup(&factory.storage, &factory.prefix, key, payload)
            .await
    }
}

fn is_missing<T>(result: &Result<T, Error>) -> bool {
    matches!(result,Err(Error::StorageError(e)) if matches!(e.as_ref(),StorageError::NotFound{..}))
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
enum Layout {
    // Earlier packed trees used 16 children and 11 bits at every level.
    Uniform,
    // Current routing and fanout, with 11-bit Bloom filters for all runs.
    Bloom,
    Current,
}

struct Merge<'a> {
    tree: Tree<'a>,
    cache: Option<&'a Archive>,
    checked: runs::Checked,
    created: Vec<String>,
    obsolete: Vec<String>,
    #[cfg(test)]
    layout: Layout,
}

// Never let a repeat submission change an archived payload or position.
fn merge_entries(entries: &mut Entries, incoming: Entries) -> Result<(), Error> {
    use std::collections::btree_map::Entry;
    for (key, value) in incoming {
        match entries.entry(key) {
            Entry::Vacant(slot) => {
                slot.insert(value);
            }
            Entry::Occupied(slot) if slot.get() != &value => return Err(Error::InvalidReceipt),
            Entry::Occupied(_) => {}
        }
    }
    Ok(())
}

// Spread entries evenly across the minimum number of nonempty blocks.
fn block_size(len: usize, limit: usize) -> usize {
    len.div_ceil(len.div_ceil(limit))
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
        let size = block_size(items.len(), limit);
        Some(items.by_ref().take(size).collect())
    })
}

impl<'a> Merge<'a> {
    fn new(store: &'a Storage, prefix: &str) -> Self {
        Self {
            tree: Tree::new(store, prefix),
            cache: None,
            checked: Default::default(),
            created: vec![],
            obsolete: vec![],
            #[cfg(test)]
            layout: Layout::Current,
        }
    }

    async fn put(&mut self, bytes: Vec<u8>) -> Result<String, Error> {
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
        self.pages_for(values, PageKind::Run).await
    }

    async fn pages_for(&mut self, values: Entries, kind: PageKind) -> Result<Children, Error> {
        let mut children = Children::new();
        for entries in blocks(values, PAGE) {
            let last = entries.last_key_value().unwrap().0.clone();
            let link = self.write_page(&entries, kind).await?;
            children.insert(last, link);
        }
        Ok(children)
    }

    fn fanout(&self, level: u8, root: bool) -> usize {
        #[cfg(test)]
        if matches!(self.layout, Layout::Uniform) {
            return ROOT_LEAVES;
        }
        if level == 0 && !root {
            LEAF_LINKS
        } else {
            Directory::limit(level)
        }
    }

    async fn directories(&mut self, level: u8, children: Children) -> Result<Children, Error> {
        if level > DEPTH {
            return Err(Error::InvalidReceipt);
        }
        let mut parents = Children::new();
        for children in blocks(children, self.fanout(level, false)) {
            let last = children.last_key_value().unwrap().0.clone();
            let id = self
                .write_index(Index::tree(Directory { level, children }))
                .await?;
            parents.insert(
                last,
                Link {
                    id,
                    filter: Filter::Route,
                },
            );
        }
        Ok(parents)
    }

    // Only descend into child ranges with new keys. Reuse untouched links.
    // Return the new children so the caller can embed the top directory
    // directly in a root that also holds unmerged runs.
    async fn update(
        &mut self,
        id: String,
        dir: Directory,
        mut incoming: Entries,
        kind: PageKind,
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
                let page = Page::decode(self.read_for_update(&link.id).await?)?;
                if !page.ends_at(&end) {
                    return Err(Error::InvalidReceipt);
                }
                children.extend(self.rewrite_page(page, range, kind).await?);
                self.obsolete.push(format!("{}{}", self.tree.root, link.id));
            } else {
                let child = Directory::decode(self.read_for_update(&link.id).await?.as_slice())?;
                if child.level + 1 != dir.level || child.children.keys().next_back() != Some(&end) {
                    return Err(Error::InvalidReceipt);
                }
                let updated = Box::pin(self.update(link.id, child, range, PageKind::Base)).await?;
                children.extend(self.directories(dir.level - 1, updated).await?);
            }
        }
        self.obsolete.push(format!("{}{id}", self.tree.root));
        Ok(children)
    }

    async fn build_base(
        &mut self,
        base: Option<(String, Directory)>,
        entries: Entries,
    ) -> Result<Directory, Error> {
        let (mut level, mut links) = if let Some((id, dir)) = base {
            (
                dir.level,
                self.update(id, dir, entries, PageKind::Root).await?,
            )
        } else {
            let kind = if entries.len() > ROOT_LEAVES * PAGE {
                PageKind::Base
            } else {
                PageKind::Root
            };
            (0, self.pages_for(entries, kind).await?)
        };
        while links.len() > self.fanout(level, true) {
            links = self.directories(level, links).await?;
            level += 1;
        }
        if links.is_empty() || level > DEPTH {
            return Err(Error::InvalidReceipt);
        }
        Ok(Directory {
            level,
            children: links,
        })
    }

    async fn build_tree(
        &mut self,
        base: Option<(String, Directory)>,
        entries: Entries,
    ) -> Result<String, Error> {
        let dir = self.build_base(base, entries).await?;
        self.write_index(Index::tree(dir)).await
    }
}

// Only obsolete immutable objects are deleted. Mutable pages use ETag updates.
async fn remove(store: &Storage, paths: &[String]) -> Result<(), Error> {
    for chunk in paths.chunks(crate::writer::DELETE_BATCH_SIZE) {
        store.delete_many(chunk).await.map_err(Arc::new)?;
    }
    Ok(())
}

enum Change<'a> {
    Compact(&'a Entries, &'a Archive),
    Sweep(&'a [&'a str]),
}

impl Tree<'_> {
    // Leaf links identify the live pages without downloading their contents.
    // Walk depth first so only a single path of directories stays in memory.
    async fn protect(&self, dir: &Directory, candidates: &mut HashSet<&str>) -> Result<(), Error> {
        for (end, link) in &dir.children {
            candidates.remove(link.id.as_str());
            if dir.level > 0 {
                let child = self.directory(&link.id).await?;
                if child.level + 1 != dir.level || child.children.keys().next_back() != Some(end) {
                    return Err(Error::InvalidReceipt);
                }
                Box::pin(self.protect(&child, candidates)).await?;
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
            Change::Compact(entries, _) if entries.is_empty() && base.is_none() => Ok(None),
            Change::Compact(entries, _) => {
                let next = self.build(base.clone(), (*entries).clone()).await?;
                Ok((base.as_ref() != Some(&next)).then_some((next, 0)))
            }
            Change::Sweep(ids) => {
                let id = base.ok_or(Error::InvalidReceipt)?;
                let mut candidates: HashSet<_> = ids.iter().copied().collect();
                candidates.remove(id.as_str());
                let root = self.tree.index(&id).await?;
                self.tree.protect(&root.base, &mut candidates).await?;
                for run in &root.runs {
                    self.tree.protect(&run.directory, &mut candidates).await?;
                }
                if candidates.is_empty() {
                    return Ok(None);
                }
                // Rotate the root even when the logical contents are unchanged.
                // All candidates were listed before we read this generation.
                // A proposal that could include one must either have won the
                // CAS first (forcing us to re-mark), or rebuild on our new
                // generation with fresh nonces. Never delete on an uncertain CAS.
                let next = self.write_index(root).await?;
                self.obsolete.push(format!("{}{id}", self.tree.root));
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
    let (mut manifest, mut tag) = match load().await {
        Err(Error::UninitializedLog) if matches!(change, Change::Compact(e, _) if e.is_empty()) => {
            return Ok(0);
        }
        result => result?,
    };
    for _ in 0..16 {
        let base = manifest.receipt_archive.clone();
        let mut merge = Merge::new(store, prefix);
        if let Change::Compact(_, cache) = change {
            merge.cache = Some(cache);
        }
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
            let bytes = manifest.encode()?;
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

struct ReceiptGroup {
    entries: Entries,
    retire: Vec<(Arc<hot::Page>, Vec<String>)>,
    more: bool,
}

async fn load_group(
    store: &Storage,
    prefix: &str,
    hot: &str,
    archive: &Archive,
    concurrency: NonZeroUsize,
    paths: &mut futures::stream::BoxStream<'_, Result<String, StorageError>>,
    completions: &Entries,
) -> Result<ReceiptGroup, Error> {
    let mut entries = Entries::new();
    let mut retire = vec![];
    let mut more = true;
    let mut scanned = completions.len();
    while more && scanned + hot::CAPACITY <= GROUP {
        // Reserve room for every row in the outstanding pages. Drain all
        // reads before archive lookups, which need the same storage permits.
        let limit = (GROUP - scanned) / hot::CAPACITY;
        let pages: Vec<_> = paths
            .by_ref()
            .take(limit)
            .map_err(|e| Error::from(Arc::new(e)))
            .map_ok(|path| async move {
                let name = path.strip_prefix(hot).ok_or(Error::InvalidReceipt)?;
                if !hot::valid_page(name) {
                    return Err(Error::InvalidReceipt);
                }
                hot::Page::load(store, &path).await
            })
            .try_buffer_unordered(concurrency.get())
            .try_collect()
            .await?;
        more = pages.len() == limit;
        for page in pages.into_iter().flatten() {
            scanned += page.body.rows.len();
            let mut keys = Vec::new();
            for (key, receipt) in &page.body.rows {
                match receipt {
                    hot::Row::Committed(payload, position) => {
                        if entries
                            .insert(key.clone(), (payload.clone(), *position))
                            .is_some()
                        {
                            return Err(Error::InvalidReceipt);
                        }
                    }
                    // Publish the group and any completed neighbors in one CAS.
                    hot::Row::Pending(_) if completions.contains_key(key) => (),
                    // A stale writer can install a claim after retirement.
                    // Only an archive hit allows us to remove a pending row.
                    hot::Row::Pending(row) => {
                        match archive.lookup(store, prefix, key, &row.payload).await {
                            Ok(Some(_)) | Err(Error::IdempotencyConflict) => (),
                            Ok(None) => continue,
                            Err(err) => return Err(err),
                        }
                    }
                }
                keys.push(key.clone());
            }
            if !keys.is_empty() {
                retire.push((page, keys));
            }
        }
    }
    Ok(ReceiptGroup {
        entries,
        retire,
        more,
    })
}

/// Per-call limits for [compact_receipts_with_options] and
/// [S3LogWriter::compact_receipts_with_options].
///
/// By default the compactor reads or conditionally updates up to 32 receipt pages at once.
#[derive(Clone, Copy, Debug)]
pub struct ReceiptCompactionOptions {
    concurrency: NonZeroUsize,
}

impl Default for ReceiptCompactionOptions {
    fn default() -> Self {
        Self {
            concurrency: PAGE_CONCURRENCY,
        }
    }
}

impl ReceiptCompactionOptions {
    /// Limit concurrent page reads and retirement updates. Values above 32 use 32.
    #[must_use]
    pub fn with_page_concurrency(mut self, limit: NonZeroUsize) -> Self {
        self.concurrency = limit.min(PAGE_CONCURRENCY);
        self
    }
}

/// Merge completed receipts into immutable indexed pages while writers
/// and collectors run. Returns the number of individual receipts submitted
/// for retirement. Concurrent runs may count the same receipt.
///
/// Compaction archives batch receipts before deleting them. A pending
/// row stays live until the archive contains its key. This also clears
/// redundant claims left behind by interrupted writers.
/// Each published group advances one pending range merge. A call without
/// new receipts can advance one range and still return zero.
pub async fn compact_receipts(store: &Storage, prefix: &str) -> Result<usize, Error> {
    compact_receipts_with_options(store, prefix, ReceiptCompactionOptions::default()).await
}

/// Like [compact_receipts], with per-call page concurrency.
/// A failed or cancelled page update can leave part of a published group in
/// storage. Run compaction again to retire the remaining receipts.
pub async fn compact_receipts_with_options(
    store: &Storage,
    prefix: &str,
    options: ReceiptCompactionOptions,
) -> Result<usize, Error> {
    compact_with_cache(store, prefix, None, options).await
}

pub(in crate::writer) async fn compact_with_cache(
    store: &Storage,
    prefix: &str,
    keyed: Option<&super::Keyed>,
    options: ReceiptCompactionOptions,
) -> Result<usize, Error> {
    crate::storage::validate_prefix(prefix)?;
    let _timer = crate::metrics::timer("compact");
    let hot = format!("{prefix}/{}/", hot::ROOT);
    let archive = Archive::default();
    let (mut completions, mut objects) = group::collect(store, prefix, &archive).await?;
    let no_groups = completions.is_empty();
    let mut paths = store.stream_keys(&hot).map_err(Arc::new)?;
    let mut count = 0;
    loop {
        let ReceiptGroup {
            mut entries,
            retire,
            more,
        } = load_group(
            store,
            prefix,
            &hot,
            &archive,
            options.concurrency,
            &mut paths,
            &completions,
        )
        .await?;
        merge_entries(&mut entries, std::mem::take(&mut completions))?;
        // A quiet log can finish a staged merge. Don't take an extra
        // step when a full last group is followed by an empty listing.
        if !entries.is_empty() || (no_groups && count == 0 && !more) {
            // Keep pending-claim generation refreshes independent of the
            // writer. Only share immutable directory lookups.
            let cache = keyed.map_or(&archive, |state| &state.archive);
            publish(store, prefix, Change::Compact(&entries, cache)).await?;
            remove(store, &objects).await?;
            objects.clear();
        }
        let retired: usize = retire.iter().map(|(_, keys)| keys.len()).sum();
        if retired != 0 {
            futures::stream::iter(retire)
                .map(|(page, keys)| async move {
                    let updated = page.retire(store, &keys).await?;
                    // A wide batch relies on cached versions predating its
                    // manifest read. Skip the hint while a writer is active.
                    if let Some(state) = keyed {
                        if let Ok(_guard) = state.gate.try_lock() {
                            state.hot.remember(&updated);
                        }
                    }
                    Ok::<_, Error>(())
                })
                .buffer_unordered(options.concurrency.get())
                .try_collect::<Vec<_>>()
                .await?;
            count += retired;
            crate::metrics::progress("receipts", retired);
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
/// If the first compaction stopped before publishing a root, cleanup finishes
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

    #[tokio::test]
    async fn filters_keep_every_member_and_reject_most_absent_keys() {
        let store = Storage::in_memory();
        let mut merge = Merge::new(&store, "log");
        let entries: Entries = (0..PAGE as u64)
            .map(|i| (hash(&i.to_be_bytes()), (hash(b"x"), LogPosition::MIN)))
            .collect();
        for link in [
            merge.write_page(&entries, PageKind::Run).await.unwrap(),
            merge.write_page(&entries, PageKind::Root).await.unwrap(),
            merge.write_page(&entries, PageKind::Base).await.unwrap(),
        ] {
            assert!(entries.keys().all(|k| link.possible(k)));
            let probes = (10000u64..11000)
                .filter(|i| link.possible(&hash(&i.to_be_bytes())))
                .count();
            assert!(probes < 30);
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
            .put_bytes(&path, manifest.encode().unwrap(), PutMode::Create.into())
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
        assert_eq!(
            store.list_prefix(&merge.tree.root).await.unwrap().len(),
            merge.created.len()
        );
        let manifest = crate::Manifest::decode(&store.get(&path).await.unwrap()).unwrap();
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
            assert!(cache.dirs.lock().unwrap().len() <= CACHED_DIRS);
            let mut merge = Merge::new(&store, "log");
            let update =
                Entries::from([(key(1), (payload.clone(), LogPosition::from_offset(n + 1)))]);
            // This benchmark isolates the underlying tree's single-path update.
            let dir = tree.directory(id).await.unwrap();
            let next = merge
                .build_tree(Some((id.clone(), dir)), update)
                .await
                .unwrap();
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

#[cfg(test)]
mod distributed;

#[cfg(test)]
mod lookup;

#[cfg(test)]
mod run_tests;

#[cfg(all(test, feature = "receipt-profile", target_os = "linux"))]
mod profile;
