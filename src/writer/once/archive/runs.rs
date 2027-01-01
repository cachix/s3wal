//! Buffer distributed updates in immutable runs. Store their leaf links and
//! filters in the generation root so most misses need no additional GETs.
use super::{packed, Directory, Entries, Error, Merge, Page, Tree, FOLD_AT, GROUP, PAGE};
use futures::future::try_join_all;
use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::Arc;

// Keep verified object bodies only until this proposal finishes. Bound
// both allocation capacity and the number of keys for tiny pages.
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_OBJECTS: usize = 64;

#[derive(Default)]
pub(super) struct Checked {
    objects: BTreeMap<String, Arc<Vec<u8>>>,
    bytes: usize,
    #[cfg(test)]
    pub(super) peak: usize,
    #[cfg(test)]
    pub(super) hits: usize,
    #[cfg(test)]
    pub(super) saved: usize,
}

impl Checked {
    fn keep(&mut self, id: &str, data: Arc<Vec<u8>>) {
        if self.objects.len() >= MAX_OBJECTS || data.capacity() > MAX_BYTES - self.bytes {
            return;
        }
        self.objects.entry(id.to_owned()).or_insert_with(|| {
            self.bytes += data.capacity();
            #[cfg(test)]
            {
                self.peak = self.peak.max(self.bytes);
            }
            data
        });
    }

    fn take(&mut self, id: &str) -> Option<Arc<Vec<u8>>> {
        let data = self.objects.remove(id)?;
        self.bytes -= data.capacity();
        #[cfg(test)]
        {
            self.hits += 1;
            self.saved += data.len();
        }
        Some(data)
    }

    fn clear(&mut self) {
        self.objects.clear();
        self.bytes = 0;
    }
}

#[cfg(test)]
#[test]
fn reuse_is_bounded_by_allocations_and_object_count() {
    let mut checked = Checked::default();
    let large = Arc::new(Vec::with_capacity(MAX_BYTES));
    checked.keep("large", large.clone());
    checked.keep("extra", Arc::new(vec![1]));
    assert!(checked.take("extra").is_none());
    assert!(Arc::ptr_eq(&checked.take("large").unwrap(), &large));
    assert_eq!(checked.bytes, 0);

    for i in 0..=MAX_OBJECTS {
        checked.keep(&i.to_string(), Arc::new(vec![1]));
    }
    assert_eq!(checked.objects.len(), MAX_OBJECTS);
    assert_eq!(checked.bytes, MAX_OBJECTS);
    checked.clear();
    assert_eq!(checked.bytes, 0);
    assert!(checked.objects.is_empty());
}

#[derive(Clone, Copy)]
enum Reuse<'a> {
    None,
    All,
    Range(&'a Entries),
}

impl Reuse<'_> {
    fn overlaps(self, bounds: (Bound<&str>, Bound<&str>)) -> bool {
        match self {
            Self::None => false,
            Self::All => true,
            Self::Range(entries) => entries.range::<str, _>(bounds).next().is_some(),
        }
    }
}

pub(super) const MAX_RUNS: usize = FOLD_AT / PAGE + PAGE.ilog2() as usize;

pub(super) struct Index {
    pub(super) base: Directory,
    pub(super) runs: Vec<Run>,
}

pub(super) struct Run {
    pub(super) count: usize,
    pub(super) directory: Directory,
    pub(super) pending: bool,
}

impl Index {
    pub(super) fn tree(base: Directory) -> Self {
        Self {
            base,
            runs: Vec::new(),
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        self.base.validate()?;
        // At most one partial run per power of two, plus the full runs.
        if self.runs.len() > MAX_RUNS {
            return Err(Error::InvalidReceipt);
        }
        let mut total = 0;
        let mut previous = GROUP;
        let mut pending_end = None;
        for run in &self.runs {
            run.directory.validate()?;
            if !(1..=previous).contains(&run.count)
                || (run.count < PAGE && previous.ilog2() == run.count.ilog2())
                || run.directory.level != 0
                || run.directory.children.len() != run.count.div_ceil(PAGE)
            {
                return Err(Error::InvalidReceipt);
            }
            if run.pending {
                // Pending ranges form a prefix of full, ordered groups.
                let first = run.directory.children.first_key_value().unwrap().0;
                if run.count != GROUP
                    || (total != 0 && pending_end.is_none())
                    || pending_end.is_some_and(|end| end >= first)
                {
                    return Err(Error::InvalidReceipt);
                }
                pending_end = run.directory.children.keys().next_back();
            } else {
                pending_end = None;
            }
            total += run.count;
            previous = run.count;
        }
        if total >= FOLD_AT {
            return Err(Error::InvalidReceipt);
        }
        Ok(())
    }
}

impl Tree<'_> {
    pub(super) async fn index(&self, id: &str) -> Result<Index, Error> {
        packed::decode_index(&self.verified(id).await?)
    }
}

// One batch at a time, including recursive walks. Waiting siblings may
// hold decoded directories while their predecessor checks its pages.
pub(super) const CHECK_READS: usize = 4;

enum Candidate {
    Directory(Arc<Directory>),
    Page(Page),
}

impl Merge<'_> {
    pub(super) async fn read_for_update(&mut self, id: &str) -> Result<Arc<Vec<u8>>, Error> {
        match self.checked.take(id) {
            Some(data) => Ok(data),
            None => self.tree.verified(id).await,
        }
    }

    pub(super) async fn page(&mut self, id: &str) -> Result<Entries, Error> {
        Ok(Page::decode(self.read_for_update(id).await?)?.into_entries())
    }

    async fn candidate(
        &self,
        id: &str,
        level: u8,
        keep: bool,
    ) -> Result<(Candidate, Option<Arc<Vec<u8>>>), Error> {
        // Rewriting a directory needs its verified bytes. Elsewhere we can
        // share the writer's decoded directory across groups and generations.
        if let Some(cache) = self.cache.filter(|_| level > 0 && !keep) {
            let child =
                super::cached(&cache.dirs, id, super::CACHED_DIRS, self.tree.directory(id)).await?;
            return Ok((Candidate::Directory(child), None));
        }
        let data = self.tree.verified(id).await?;
        let child = if level > 0 {
            Candidate::Directory(Arc::new(Directory::decode(&data)?))
        } else {
            Candidate::Page(Page::decode(data.clone())?)
        };
        Ok((child, keep.then_some(data)))
    }

    // Concurrent compactors and interrupted retirement can submit a key
    // twice. Siblings cover disjoint ranges, so removing duplicates in
    // one cannot change which other siblings we need to fetch.
    async fn exclude_existing<'d>(
        &mut self,
        dir: &'d Directory,
        mut start: Bound<&'d str>,
        incoming: &mut Entries,
        reuse: Reuse<'_>,
    ) -> Result<(), Error> {
        // Batch only the bottom two levels to bound waiting siblings
        // independently of tree depth. Finish each batch before descending.
        let width = if dir.level > 1 { 1 } else { CHECK_READS };
        #[cfg(test)]
        let width = if self.cache.is_some_and(|c| c.serial_checks) {
            1
        } else {
            width
        };
        let mut children = dir.children.iter();
        loop {
            let mut batch = Vec::new();
            for (end, link) in children.by_ref() {
                if matches!(start, Excluded(key) if key >= end.as_str()) {
                    return Err(Error::InvalidReceipt);
                }
                let bounds = (start, Included(end.as_str()));
                start = Excluded(end);
                let mut range = incoming.range::<str, _>(bounds);
                let needed = if dir.level > 0 {
                    range.next().is_some()
                } else {
                    range.any(|(key, _)| link.possible(key))
                };
                if needed {
                    batch.push((bounds, end, link, reuse.overlaps(bounds)));
                    if batch.len() == width {
                        break;
                    }
                }
            }
            if batch.is_empty() {
                return Ok(());
            }
            let loaded = try_join_all(
                batch
                    .iter()
                    .map(|&(_, _, link, keep)| self.candidate(&link.id, dir.level, keep)),
            )
            .await?;
            // Apply and retain in key order even if the reads completed
            // out of order. This also gives low ranges first use of Checked.
            for ((bounds, end, link, _), (child, data)) in batch.into_iter().zip(loaded) {
                if let Some(data) = data {
                    self.checked.keep(&link.id, data);
                }
                match child {
                    Candidate::Directory(child) => {
                        if child.level + 1 != dir.level
                            || child.children.keys().next_back() != Some(end)
                        {
                            return Err(Error::InvalidReceipt);
                        }
                        Box::pin(self.exclude_existing(&child, bounds.0, incoming, reuse)).await?;
                    }
                    Candidate::Page(page) => {
                        if !page.ends_at(end) {
                            return Err(Error::InvalidReceipt);
                        }
                        // One possible match fetched the whole page. Most
                        // other keys in this range can still skip the
                        // binary search and full digest decode.
                        let mut duplicates = Vec::new();
                        for (key, (digest, at)) in incoming.range::<str, _>(bounds) {
                            if !link.possible(key) {
                                continue;
                            }
                            match page.find(key, digest) {
                                Ok(None) => {}
                                Ok(Some(old)) if old == *at => duplicates.push(key.clone()),
                                _ => return Err(Error::InvalidReceipt),
                            }
                        }
                        for key in duplicates {
                            incoming.remove(&key);
                        }
                    }
                }
            }
        }
    }

    // Every absorbed page stays live until the new generation wins its CAS.
    async fn absorb(&mut self, run: Run, entries: &mut Entries) -> Result<(), Error> {
        let mut count = 0;
        for (end, link) in run.directory.children {
            let page = self.page(&link.id).await?;
            if page.keys().next_back() != Some(&end) {
                return Err(Error::InvalidReceipt);
            }
            count += page.len();
            super::merge_entries(entries, page)?;
            self.obsolete.push(format!("{}{}", self.tree.root, link.id));
        }
        if count != run.count {
            return Err(Error::InvalidReceipt);
        }
        Ok(())
    }

    async fn run(&mut self, entries: Entries, pending: bool) -> Result<Run, Error> {
        Ok(Run {
            count: entries.len(),
            directory: Directory {
                level: 0,
                children: self.pages(entries).await?,
            },
            pending,
        })
    }

    // Keep seven full groups queued. With at most GROUP incoming keys,
    // the first step takes between GROUP and 2 * GROUP - 1 keys, and
    // every later step frees enough space for another full group.
    async fn start_fold(
        &mut self,
        id: String,
        dir: Directory,
        runs: Vec<Run>,
        mut entries: Entries,
    ) -> Result<String, Error> {
        for run in runs {
            self.absorb(run, &mut entries).await?;
        }
        let queued = FOLD_AT - GROUP;
        if entries.len() < FOLD_AT {
            return Err(Error::InvalidReceipt);
        }
        let boundary = entries.keys().nth(entries.len() - queued).unwrap().clone();
        let rest = entries.split_off(&boundary);
        let base = self.build_base(Some((id, dir)), entries).await?;
        let mut runs = Vec::with_capacity(queued / GROUP);
        for group in super::blocks(rest, GROUP) {
            runs.push(self.run(group, true).await?);
        }
        self.write_index(Index { base, runs }).await
    }

    // A shallow base has at most ROOT_LEAVES leaves. It can finish in one step.
    pub(super) async fn fold_all(
        &mut self,
        id: String,
        dir: Directory,
        runs: Vec<Run>,
        mut entries: Entries,
    ) -> Result<String, Error> {
        for run in runs {
            self.absorb(run, &mut entries).await?;
        }
        self.build_tree(Some((id, dir)), entries).await
    }

    pub(super) async fn build(
        &mut self,
        base: Option<String>,
        entries: Entries,
    ) -> Result<String, Error> {
        let result = self.build_proposal(base, entries).await;
        self.checked.clear();
        result
    }

    async fn build_proposal(
        &mut self,
        base: Option<String>,
        mut entries: Entries,
    ) -> Result<String, Error> {
        let Some(id) = base else {
            return self.build_tree(None, entries).await;
        };
        let Index {
            base: dir,
            mut runs,
        } = self.tree.index(&id).await?;
        let advancing = runs.first().is_some_and(|run| run.pending);
        if entries.is_empty() && !advancing {
            return Ok(id);
        }
        // Small trees are cheap to update. Appending beyond the right edge
        // also touches only one path, regardless of the size of the tree.
        let ordered = entries.keys().next() > dir.children.keys().next_back();
        if runs.is_empty() && ((dir.level == 0 && dir.children.len() <= 2) || ordered) {
            return self.build_tree(Some((id, dir)), entries).await;
        }
        let buffered: usize = runs.iter().map(|r| r.count).sum();
        if dir.level == 0 && buffered + entries.len() >= FOLD_AT {
            return self.fold_all(id, dir, runs, entries).await;
        }

        // Check the whole incoming group before publishing any part of
        // it, including keys outside the range being folded this step.
        let starting = !advancing && buffered + entries.len() >= FOLD_AT;
        if !entries.is_empty() {
            for (i, run) in runs.iter().enumerate().rev() {
                // Only a new fold, the next pending range, or a small
                // run being combined can need these pages again.
                let reuse = if starting || (advancing && i == 0) || run.count < PAGE {
                    Reuse::All
                } else {
                    Reuse::None
                };
                self.exclude_existing(&run.directory, Unbounded, &mut entries, reuse)
                    .await?;
            }
        }

        let mut range = Entries::new();
        if advancing {
            self.absorb(runs.remove(0), &mut range).await?;
        }
        if !entries.is_empty() {
            // At the threshold the boundary depends on which keys are
            // duplicates. Keep the low end first, in traversal order.
            let reuse = if advancing {
                Reuse::Range(&range)
            } else if buffered + entries.len() >= FOLD_AT {
                Reuse::All
            } else {
                Reuse::None
            };
            self.exclude_existing(&dir, Unbounded, &mut entries, reuse)
                .await?;
        }

        let base = if advancing {
            self.build_base(Some((id, dir)), range).await?
        } else {
            if entries.is_empty() {
                return Ok(id);
            }
            if buffered + entries.len() >= FOLD_AT {
                return self.start_fold(id, dir, runs, entries).await;
            }
            self.obsolete.push(format!("{}{id}", self.tree.root));
            dir
        };
        if !entries.is_empty() {
            self.buffer(&mut runs, entries).await?;
        }
        self.write_index(Index { base, runs }).await
    }

    async fn buffer(&mut self, runs: &mut Vec<Run>, mut entries: Entries) -> Result<(), Error> {
        // Combine small runs of comparable sizes like a binary counter.
        // Full groups keep their immutable pages until the next base merge.
        while entries.len() < PAGE
            && runs
                .last()
                .is_some_and(|r| r.count.ilog2() <= entries.len().ilog2())
        {
            self.absorb(runs.pop().unwrap(), &mut entries).await?;
        }
        // Keep small runs at the end even when small and full groups
        // alternate. Otherwise full groups can hide unbounded partial runs.
        let slot = runs.partition_point(|r| r.count >= entries.len());
        runs.insert(slot, self.run(entries, false).await?);
        Ok(())
    }
}
