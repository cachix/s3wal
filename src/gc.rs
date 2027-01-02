use std::ops::Add;
use std::sync::Arc;

use setsum::Setsum;

use crate::storage::{ETag, StorageError};

use crate::interfaces::{
    FragmentManagerFactory, FragmentPublisher, ManifestManagerFactory, ManifestPublisher,
};
use crate::manifest::unprefixed_snapshot_path;
use crate::writer::OnceLogWriter;
use crate::{
    deserialize_setsum, prefixed_fragment_path, serialize_setsum, Error, Fragment, FragmentSeqNo,
    GarbageCollectionOptions, LogPosition, LogWriterOptions, Manifest, ScrubError, Snapshot,
    SnapshotCache, SnapshotPointer, ThrottleOptions,
};

pub(crate) const GARBAGE_PATH: &str = "gc/GARBAGE";

// A snapshot pointer records offsets but not fragment sequence numbers.
// Follow its left edge to the actual retained fragment. Only reuse objects
// that this GC pass has already checked against storage or installed.
pub(crate) async fn first_snapshot_fragment(
    publisher: &dyn ManifestPublisher,
    root: &SnapshotPointer,
    verified: &[Snapshot],
) -> Result<Fragment, Error> {
    let mut pointer = root.clone();
    loop {
        let stored;
        let snapshot = match verified.iter().find(|s| s.path == pointer.path_to_snapshot) {
            Some(snapshot) => snapshot,
            None => {
                stored = publisher
                    .snapshot_load_uncached(&pointer)
                    .await?
                    .ok_or_else(|| {
                        Error::CorruptManifest(format!(
                            "missing retained snapshot {}",
                            pointer.path_to_snapshot
                        ))
                    })?;
                &stored
            }
        };
        snapshot.validate_for(&pointer)?;
        if let Some(first) = snapshot.fragments.first() {
            return Ok(first.clone());
        }
        pointer = snapshot
            .snapshots
            .first()
            .cloned()
            .ok_or_else(|| Error::CorruptManifest("empty retained snapshot".into()))?;
    }
}

////////////////////////////////////////////// Garbage /////////////////////////////////////////////

#[derive(Debug, Clone, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Garbage {
    pub snapshots_to_drop: Vec<SnapshotPointer>,
    pub snapshots_to_make: Vec<Snapshot>,
    pub snapshot_for_root: Option<SnapshotPointer>,
    pub fragments_to_drop_start: FragmentSeqNo,
    pub fragments_to_drop_limit: FragmentSeqNo,
    #[serde(
        deserialize_with = "deserialize_setsum",
        serialize_with = "serialize_setsum"
    )]
    pub setsum_to_discard: Setsum,
    pub first_to_keep: LogPosition,
}

/// A saved collection plan bound to the store and prefix used in phase one.
/// Pass it to both publication and deletion. After a restart, repeat phase
/// one with the original retention bound or use [crate::Writer::garbage_collect].
#[derive(Clone, Debug)]
pub struct PreparedGarbage {
    storage: crate::Storage,
    prefix: String,
    first_to_keep: LogPosition,
    limit: FragmentSeqNo,
    digest: String,
    tag: ETag,
}

impl PreparedGarbage {
    pub(crate) fn new(
        target: &impl FragmentPublisher,
        plan: &Garbage,
        tag: Option<ETag>,
    ) -> Result<Self, Error> {
        Ok(Self {
            storage: target.storage().clone(),
            prefix: target.prefix().to_owned(),
            first_to_keep: plan.first_to_keep,
            limit: plan.fragments_to_drop_limit,
            digest: plan.digest()?,
            tag: tag.ok_or_else(|| Error::CorruptGarbage("missing plan ETag".into()))?,
        })
    }

    /// The first position that this plan will retain.
    pub fn first_to_keep(&self) -> LogPosition {
        self.first_to_keep
    }

    pub(crate) fn check_target(&self, target: &impl FragmentPublisher) -> Result<(), Error> {
        crate::interfaces::validate_log_target((&self.storage, &self.prefix), target)
    }

    // Both successful deletion and cancellation leave an empty slot.
    // Only the persisted manifest can distinguish them.
    pub(crate) fn check_committed(&self, manifest: &Manifest) -> Result<(), Error> {
        if manifest.initial_seq_no != Some(self.limit)
            || manifest.oldest_position() != self.first_to_keep
            || manifest.gc_plan_digest.as_deref() != Some(self.digest.as_str())
        {
            return Err(Error::GarbageCollectionPrecondition(self.limit.into()));
        }
        Ok(())
    }

    pub(crate) fn check(&self, plan: &Garbage, tag: &ETag) -> Result<(), Error> {
        if self.first_to_keep != plan.first_to_keep
            || &self.tag != tag
            || self.digest != plan.digest()?
        {
            return Err(Error::GarbageCollectionPrecondition(
                plan.fragments_to_drop_limit.into(),
            ));
        }
        Ok(())
    }
}

// A reset keeps the complete deletion list until we can prove no
// publisher still needs it. The unique marker prevents a delayed reset
// from clearing a subsequent reset of the same plan on content-based ETags.
// It is coordination metadata and is excluded from the manifest digest.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredGarbage<T = Garbage> {
    #[serde(flatten)]
    pub(crate) plan: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) resetting: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cleared: Option<String>,
}

impl<'a> StoredGarbage<&'a Garbage> {
    pub(crate) fn for_write(plan: &'a Garbage) -> Self {
        // Each clear must change the ETag even on content-based stores.
        // An old planner must not replace a new empty marker after
        // another collection cycle. Keep the generation across retries.
        Self {
            plan,
            resetting: None,
            cleared: plan.is_empty().then(|| uuid::Uuid::new_v4().to_string()),
        }
    }
}

impl StoredGarbage {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        serde_json::from_slice(bytes)
            .map_err(|e| Error::CorruptGarbage(format!("could not decode JSON garbage: {e:?}")))
    }

    pub(crate) async fn begin_reset(
        plan: Garbage,
        tag: &ETag,
        storage: &crate::Storage,
        prefix: &str,
    ) -> Result<(Garbage, ETag), Error> {
        let marked = Self {
            plan,
            resetting: Some(uuid::Uuid::new_v4().to_string()),
            cleared: None,
        };
        let bytes = serde_json::to_vec(&marked)
            .map_err(|e| Error::CorruptGarbage(format!("could not encode reset: {e}")))?;
        match storage
            .put_bytes(&Garbage::path(prefix), bytes, tag.update().into())
            .await
        {
            Ok(Some(tag)) => Ok((marked.plan, tag)),
            Ok(None) => Err(Error::CorruptGarbage("missing reset ETag".into())),
            Err(
                StorageError::Precondition { .. }
                | StorageError::NotFound { .. }
                | StorageError::AlreadyExists { .. },
            ) => Err(Error::LogContentionFailure),
            Err(e) => Err(Arc::new(e).into()),
        }
    }
}

impl Garbage {
    pub fn empty() -> Self {
        Garbage {
            snapshots_to_drop: Vec::new(),
            snapshots_to_make: Vec::new(),
            snapshot_for_root: None,
            fragments_to_drop_start: FragmentSeqNo::ZERO,
            fragments_to_drop_limit: FragmentSeqNo::ZERO,
            setsum_to_discard: Setsum::default(),
            first_to_keep: LogPosition::from_offset(1),
        }
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::empty()
    }

    // Hash the typed plan in its fixed serialization order so JSON
    // whitespace or object field order in storage does not affect replay.
    pub(crate) fn digest(&self) -> Result<String, Error> {
        let bytes = serde_json::to_vec(self)
            .map_err(|e| Error::CorruptGarbage(format!("cannot encode GC plan: {e}")))?;
        Ok(crate::writer::hash(&bytes))
    }

    // The repair command drops missing snapshots without scheduling
    // physical fragment deletes. Its fragment range is deliberately empty.
    pub(crate) fn snapshot_only(&self) -> bool {
        self.fragments_to_drop_start == self.fragments_to_drop_limit
            && !self.snapshots_to_drop.is_empty()
    }

    pub fn path(prefix: &str) -> String {
        format!("{}/{}", prefix, GARBAGE_PATH)
    }

    #[allow(clippy::result_large_err)]
    pub async fn new(
        manifest: &Manifest,
        snapshots: &dyn SnapshotCache,
        manifest_publisher: &dyn ManifestPublisher,
        first_to_keep: LogPosition,
    ) -> Result<Option<Self>, Error> {
        let dropped_snapshots = manifest
            .snapshots
            .iter()
            .filter(|snap| snap.limit <= first_to_keep)
            .collect::<Vec<_>>();
        let replaced_snapshots = manifest
            .snapshots
            .iter()
            .filter(|snap| (snap.start..snap.limit).contains(&first_to_keep))
            .collect::<Vec<_>>();
        let dropped_fragments = manifest
            .fragments
            .iter()
            .filter(|frag| frag.limit <= first_to_keep)
            .collect::<Vec<_>>();
        if replaced_snapshots.len() > 1 {
            return Err(Error::CorruptGarbage(
                "More than one snapshot needs replacing".to_string(),
            ));
        }
        let mut ret = Garbage {
            snapshots_to_drop: vec![],
            snapshots_to_make: vec![],
            snapshot_for_root: None,
            fragments_to_drop_start: FragmentSeqNo::ZERO,
            fragments_to_drop_limit: FragmentSeqNo::ZERO,
            setsum_to_discard: Setsum::default(),
            first_to_keep,
        };
        // A whole snapshot can precede a partial one. Dropping it advances
        // the actual boundary without changing the requested cutoff.
        let mut dropped_through = manifest.oldest_position();
        let mut first = true;
        let mut drop_acc = Setsum::default();
        for snap in dropped_snapshots {
            drop_acc += ret
                .drop_snapshot(
                    snap,
                    snapshots,
                    manifest_publisher,
                    &mut first,
                    &mut dropped_through,
                )
                .await?;
        }
        for frag in dropped_fragments {
            drop_acc += ret.drop_fragment(frag, &mut first, &mut dropped_through)?;
        }
        for snap in replaced_snapshots {
            let (drop_delta, root) = ret
                .replace_snapshot_until(
                    snap,
                    snapshots,
                    manifest_publisher,
                    first_to_keep,
                    &mut dropped_through,
                    &mut first,
                )
                .await?;
            drop_acc += drop_delta;
            ret.snapshot_for_root = root;
        }
        if drop_acc != ret.setsum_to_discard {
            return Err(Error::ScrubError(Box::new(ScrubError::CorruptGarbage(
                "setsums don't balance".to_string(),
            ))));
        }
        ret.first_to_keep = dropped_through;
        if !first {
            Ok(Some(ret))
        } else {
            Ok(None)
        }
    }

    #[tracing::instrument(skip(fragment_publisher))]
    pub async fn load(
        options: &ThrottleOptions,
        fragment_publisher: &dyn FragmentPublisher,
    ) -> Result<Option<(Garbage, Option<ETag>)>, Error> {
        Ok(Self::load_stored(options, fragment_publisher)
            .await?
            .map(|(stored, tag)| (stored.plan, tag)))
    }

    pub(crate) async fn load_stored(
        options: &ThrottleOptions,
        fragment_publisher: &dyn FragmentPublisher,
    ) -> Result<Option<(StoredGarbage, Option<ETag>)>, Error> {
        let exp_backoff = crate::ExponentialBackoff::from(*options);
        let mut retries = 0;
        loop {
            match fragment_publisher.read_json_file(GARBAGE_PATH).await {
                Ok((ref garbage, e_tag)) => {
                    let garbage = StoredGarbage::decode(garbage)?;
                    return Ok(Some((garbage, e_tag)));
                }
                Err(err) => {
                    if let Error::StorageError(e) = &err {
                        if matches!(&**e, StorageError::NotFound { path: _, source: _ }) {
                            return Ok(None);
                        }
                    }
                    if !exp_backoff.wait_for_read_retry(&mut retries).await {
                        return Err(err);
                    }
                }
            }
        }
    }

    #[tracing::instrument(skip(self, manifest_publisher, fragment_publisher))]
    pub async fn install(
        &self,
        manifest_publisher: &dyn ManifestPublisher,
        fragment_publisher: &(dyn FragmentPublisher + Sync),
        options: &ThrottleOptions,
        existing: Option<&ETag>,
    ) -> Result<Option<ETag>, Error> {
        self.install_new_snapshots(manifest_publisher).await?;
        fragment_publisher
            .write_garbage(options, existing, self)
            .await
    }

    pub fn prefixed_paths_to_delete(&self, prefix: &str) -> impl Iterator<Item = String> {
        let prefix = Arc::new(prefix.to_string());
        let mut paths = vec![];
        for snap in self.snapshots_to_drop.iter() {
            paths.push(format!("{}/{}", prefix, snap.path_to_snapshot));
        }
        let start = self.fragments_to_drop_start.as_u64();
        let limit = self.fragments_to_drop_limit.as_u64();
        paths.into_iter().chain(
            (start..limit).map(move |seq_no| {
                prefixed_fragment_path(&prefix, FragmentSeqNo::from_u64(seq_no))
            }),
        )
    }

    pub async fn install_new_snapshots(
        &self,
        manifest_publisher: &dyn ManifestPublisher,
    ) -> Result<(), Error> {
        for snap in self.snapshots_to_make.iter() {
            manifest_publisher.snapshot_install(snap).await?;
        }
        Ok(())
    }

    // Phase 1 saved the split path from leaf to root. Recreate missing
    // objects in that order, but never overwrite an incompatible object.
    pub(crate) async fn ensure_replacements(
        &self,
        publisher: &dyn ManifestPublisher,
        oldest: LogPosition,
    ) -> Result<(), Error> {
        // A later collection has already retired this split path.
        if oldest > self.first_to_keep {
            return Ok(());
        }
        for snapshot in &self.snapshots_to_make {
            snapshot.scrub()?;
            let pointer = snapshot.to_pointer();
            match publisher.snapshot_load_uncached(&pointer).await? {
                Some(stored) => stored.check_layout(snapshot)?,
                None => {
                    publisher.snapshot_install(snapshot).await?;
                }
            }
        }
        // A promoted subtree may include objects outside the split path.
        // The record setsum cannot prove where physical deletion must stop.
        if let Some(root) = &self.snapshot_for_root {
            let first = first_snapshot_fragment(publisher, root, &self.snapshots_to_make).await?;
            if first.seq_no != self.fragments_to_drop_limit || first.start != self.first_to_keep {
                return Err(Error::CorruptGarbage(
                    "deletion boundary disagrees with first retained snapshot fragment".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn drop_fragment(
        &mut self,
        frag: &Fragment,
        first: &mut bool,
        first_to_keep: &mut LogPosition,
    ) -> Result<Setsum, Error> {
        let seq_no = frag.seq_no;
        if *first {
            self.fragments_to_drop_start = seq_no;
        } else if seq_no != self.fragments_to_drop_limit {
            return Err(Error::ScrubError(Box::new(
                ScrubError::NonContiguousFragments {
                    expected: self.fragments_to_drop_limit,
                    got: seq_no,
                },
            )));
        }
        self.fragments_to_drop_limit = seq_no.successor().ok_or_else(|| {
            Error::ScrubError(Box::new(ScrubError::Internal(
                "fragment sequence number has no successor".to_string(),
            )))
        })?;
        self.setsum_to_discard += frag.setsum;
        *first = false;
        *first_to_keep = frag.limit;
        Ok(frag.setsum)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn drop_snapshot(
        &mut self,
        ptr: &SnapshotPointer,
        snapshot_cache: &dyn SnapshotCache,
        manifest_publisher: &dyn ManifestPublisher,
        first: &mut bool,
        first_to_keep: &mut LogPosition,
    ) -> Result<Setsum, Error> {
        let snapshot = match snapshot_cache.get(ptr).await? {
            Some(snapshot) => snapshot,
            None => match manifest_publisher.snapshot_load(ptr).await? {
                Some(snapshot) => snapshot,
                None => {
                    return Err(Box::new(ScrubError::MissingSnapshot {
                        reference: ptr.clone(),
                    })
                    .into());
                }
            },
        };
        let mut drop_acc = Setsum::default();
        for snap in snapshot.snapshots.iter() {
            drop_acc += Box::pin(self.drop_snapshot(
                snap,
                snapshot_cache,
                manifest_publisher,
                first,
                first_to_keep,
            ))
            .await?;
        }
        for frag in snapshot.fragments.iter() {
            drop_acc += self.drop_fragment(frag, first, first_to_keep)?;
        }
        if drop_acc == snapshot.setsum {
            self.snapshots_to_drop.push(ptr.clone());
            Ok(snapshot.setsum)
        } else {
            Err(Error::ScrubError(Box::new(
                ScrubError::CorruptSnapshotDrop {
                    lhs: snapshot.setsum,
                    rhs: drop_acc,
                },
            )))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn replace_snapshot(
        &mut self,
        ptr: &SnapshotPointer,
        snapshot_cache: &dyn SnapshotCache,
        manifest_publisher: &dyn ManifestPublisher,
        first_to_keep: &mut LogPosition,
        first: &mut bool,
    ) -> Result<(Setsum, Option<SnapshotPointer>), Error> {
        self.replace_snapshot_until(
            ptr,
            snapshot_cache,
            manifest_publisher,
            *first_to_keep,
            first_to_keep,
            first,
        )
        .await
    }

    async fn replace_snapshot_until(
        &mut self,
        ptr: &SnapshotPointer,
        snapshot_cache: &dyn SnapshotCache,
        manifest_publisher: &dyn ManifestPublisher,
        cutoff: LogPosition,
        dropped_through: &mut LogPosition,
        first: &mut bool,
    ) -> Result<(Setsum, Option<SnapshotPointer>), Error> {
        let snapshot = match snapshot_cache.get(ptr).await? {
            Some(snapshot) => snapshot,
            None => match manifest_publisher.snapshot_load(ptr).await? {
                Some(snapshot) => snapshot,
                None => {
                    return Err(Box::new(ScrubError::MissingSnapshot {
                        reference: ptr.clone(),
                    })
                    .into());
                }
            },
        };
        let mut fragments_to_drop = vec![];
        let mut fragments_to_keep = vec![];
        let mut snapshots_to_drop = vec![];
        let mut snapshots_to_keep = vec![];
        let mut snapshots_to_split = vec![];
        for frag in snapshot.fragments.iter() {
            if frag.limit <= cutoff {
                fragments_to_drop.push(frag);
            } else {
                fragments_to_keep.push(frag.clone());
            }
        }
        for snap in snapshot.snapshots.iter() {
            if snap.limit <= cutoff {
                snapshots_to_drop.push(snap);
            } else if (snap.start..snap.limit).contains(&cutoff) {
                snapshots_to_split.push(snap.clone());
            } else {
                snapshots_to_keep.push(snap.clone());
            }
        }
        if fragments_to_drop.len() + fragments_to_keep.len() != snapshot.fragments.len() {
            return Err(
                Box::new(ScrubError::Internal("fragments don't balance".to_string())).into(),
            );
        }
        if snapshots_to_drop.len() + snapshots_to_split.len() + snapshots_to_keep.len()
            != snapshot.snapshots.len()
            || snapshots_to_split.len() > 1
        {
            return Err(
                Box::new(ScrubError::Internal("snapshots don't balance".to_string())).into(),
            );
        }
        if !fragments_to_drop.is_empty() && !snapshots_to_split.is_empty() {
            return Err(Box::new(ScrubError::Internal(
                "invalid state:  dropping fragments and splitting a snapshot".to_string(),
            ))
            .into());
        }
        // NOTE(rescrv):  Must process snaps, splits, frags in that order to ensure that fragments
        // get rolled up/collected in order.
        let mut drop_acc = Setsum::default();
        for snap in snapshots_to_drop.iter() {
            drop_acc += self
                .drop_snapshot(
                    snap,
                    snapshot_cache,
                    manifest_publisher,
                    first,
                    dropped_through,
                )
                .await?;
        }
        // SAFETY(rescrv):  This has 0 or 1 elements by the snapshot balance check above.
        if let Some(to_split) = snapshots_to_split.pop() {
            let (drop_delta, new_child) = Box::pin(self.replace_snapshot_until(
                &to_split,
                snapshot_cache,
                manifest_publisher,
                cutoff,
                dropped_through,
                first,
            ))
            .await?;
            drop_acc += drop_delta;
            if let Some(new_child) = new_child {
                snapshots_to_keep.insert(0, new_child);
            }
        }
        // A cutoff inside the first fragment can leave this entire
        // subtree intact. Keep the original pointer, even if a previous
        // split recorded a greater depth than the object on disk.
        if fragments_to_drop.is_empty() && snapshots_to_keep == snapshot.snapshots {
            return Ok((drop_acc, Some(ptr.clone())));
        }
        for frag in fragments_to_drop {
            drop_acc += self.drop_fragment(frag, first, dropped_through)?;
        }
        self.snapshots_to_drop.push(ptr.clone());
        // A parent with just one child would use the child's setsum and
        // object key. Promote the child, whether we kept it or just split it.
        match (snapshots_to_keep.as_slice(), fragments_to_keep.as_slice()) {
            ([], []) => return Ok((drop_acc, None)),
            ([child], []) => return Ok((drop_acc, Some(child.clone()))),
            _ => {}
        }
        let snapshots = snapshots_to_keep;
        let fragments = fragments_to_keep;
        let setsum = snapshots
            .iter()
            .map(|s| s.setsum)
            .fold(Setsum::default(), Setsum::add)
            + fragments
                .iter()
                .map(|f| f.setsum)
                .fold(Setsum::default(), Setsum::add);
        let path = unprefixed_snapshot_path(setsum);
        let depth = snapshots.iter().map(|s| s.depth).max().unwrap_or(0) + 1;
        let new_snapshot = Snapshot {
            path,
            setsum,
            depth,
            snapshots,
            fragments,
            writer: "garbage collection".to_string(),
        };
        let replacement = new_snapshot.to_pointer();
        self.snapshots_to_make.push(new_snapshot);
        Ok((drop_acc, Some(replacement)))
    }

    /// Only call this function if you know what bug you are fixing.  The code documents the bug,
    /// but it is omitted from the documentation.
    // NOTE(rescrv):
    // - The bug:  Delete the data before updating the manifest.
    // - The fallout:  The manifest refers to a snapshot that doesn't exist; the next pass fails.
    // - The fix:  Generate a garbage file that erases the snapshots.
    //
    // manifest is the manifest to use for getting snapshots to drop.
    // seq_no is the seq_no of the first fragment to keep.
    // offset is the log position of the first record to keep.
    //
    // To determine these values, find the first snapshot that is in the manifest that wasn't
    // erased.  It will give you the offset as its start.  Follow the left-most snapshot from that
    // snapshot, recursively, until you find the first fragment.  That's your seq_no.
    pub fn bug_patch_construct_garbage_from_manifest(
        manifest: &Manifest,
        seq_no: FragmentSeqNo,
        offset: LogPosition,
    ) -> Garbage {
        let mut garbage = Garbage {
            snapshots_to_drop: vec![],
            snapshots_to_make: vec![],
            snapshot_for_root: manifest
                .snapshots
                .iter()
                .find(|p| p.start == offset)
                .cloned(),
            fragments_to_drop_start: seq_no,
            fragments_to_drop_limit: seq_no,
            setsum_to_discard: Setsum::default(),
            first_to_keep: offset,
        };
        for snapshot in manifest.snapshots.iter() {
            if snapshot.limit <= garbage.first_to_keep {
                garbage.snapshots_to_drop.push(snapshot.clone());
                garbage.setsum_to_discard += snapshot.setsum;
            }
        }
        garbage
    }
}

///////////////////////////////////////// GarbageCollector /////////////////////////////////////////

/// Low-level worker for planning and cleanup without opening a recovering writer.
/// This handle cannot publish a plan. Use [crate::Writer::garbage_collect] for
/// a full collection or [crate::Writer::publish_collection] for a prepared plan.
pub struct GarbageCollector<FP: FragmentManagerFactory, MP: ManifestManagerFactory> {
    log: Arc<OnceLogWriter<FP::Publisher, MP::Publisher>>,
}

impl<FP: FragmentManagerFactory, MP: ManifestManagerFactory> GarbageCollector<FP, MP> {
    /// Open the log into a state where it can be garbage collected.
    pub async fn open(
        options: LogWriterOptions,
        new_fragment_publisher: FP,
        new_manifest_publisher: MP,
    ) -> Result<Self, Error> {
        let batch_manager = new_fragment_publisher.make_publisher().await?;
        crate::interfaces::validate_log_target(
            new_manifest_publisher.manifest_target(),
            &batch_manager,
        )?;
        let manifest_manager = new_manifest_publisher.open_publisher().await?;
        crate::interfaces::validate_log_target(manifest_manager.manifest_target(), &batch_manager)?;
        let log = OnceLogWriter::open_for_read_only_and_stale_ops(
            options.clone(),
            batch_manager,
            manifest_manager,
        )
        .await?;
        Ok(Self { log })
    }

    /// Sweep retired fragment keys without changing the pending GC plan.
    /// See [`crate::Writer::cleanup_retired_fragments`] for details.
    pub async fn cleanup_retired_fragments(&self) -> Result<usize, Error> {
        self.log.cleanup_retired_fragments().await
    }

    /// Discard an unpublished plan. Returns [`Error::Backoff`] if a
    /// collector can still publish it or cleanup has already been authorized.
    /// Resume collection to finish a committed deletion list.
    pub async fn garbage_collect_phase0_reset_garbage(
        &self,
        options: &GarbageCollectionOptions,
    ) -> Result<(), Error> {
        self.log.garbage_collect_phase0_reset_garbage(options).await
    }

    pub async fn garbage_collect_phase1_compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<Option<PreparedGarbage>, Error> {
        self.log.prepare_garbage(options, keep_at_least).await
    }

    /// Delete only the committed plan returned by phase one.
    pub async fn garbage_collect_phase3_delete_garbage(
        &self,
        options: &GarbageCollectionOptions,
        prepared: &PreparedGarbage,
    ) -> Result<(), Error> {
        self.log
            .garbage_collect_phase3_delete_garbage(options, prepared, None)
            .await
    }
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn case_seen_in_the_wild() {
        let manifest_json = include_str!("../tests/s3_AA_construct_garbage/MANIFEST");
        let manifest: Manifest = serde_json::from_str(manifest_json).unwrap();
        let output = Garbage::bug_patch_construct_garbage_from_manifest(
            &manifest,
            FragmentSeqNo::from_u64(806913),
            LogPosition::from_offset(900883),
        );
        assert_eq!(
            output.fragments_to_drop_start,
            FragmentSeqNo::from_u64(806913)
        );
        assert_eq!(
            output.fragments_to_drop_limit,
            FragmentSeqNo::from_u64(806913)
        );
        assert_eq!(
            output.setsum_to_discard.hexdigest(),
            "c921d21a0820be5d3b6f2d90942648f2853188bb0e3c6a22fe3dbd81c1e1c380"
        );
        assert_eq!(output.first_to_keep, LogPosition::from_offset(900883));
        let repaired = manifest.apply_garbage(output.clone()).unwrap().unwrap();
        assert_eq!(repaired.oldest_position(), output.first_to_keep);
        assert!(repaired.garbage_applied(&output).unwrap());
        for snapshot in output.snapshots_to_drop.iter() {
            assert!(snapshot.limit <= output.first_to_keep);
        }
    }

    /// Deserialize from JSON to verify the stable format of Garbage.
    #[test]
    fn deserialize_garbage_from_json() {
        let json = r#"{
            "snapshots_to_drop": [
                {
                    "setsum": "25bdf4e28c8079d3e0324db417fa28eede29f8d7cc34c71fac19c39ca4691792",
                    "path_to_snapshot": "snapshot/SNAPSHOT.25bdf4e28c8079d3e0324db417fa28eede29f8d7cc34c71fac19c39ca4691792",
                    "depth": 1,
                    "start": {"offset": 1},
                    "limit": {"offset": 2379},
                    "num_bytes": 3796051
                }
            ],
            "snapshots_to_make": [
                {
                    "path": "snapshot/SNAPSHOT.abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234",
                    "depth": 2,
                    "setsum": "abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234",
                    "writer": "garbage collection",
                    "snapshots": [],
                    "fragments": [
                        {
                            "path": "log/0/1",
                            "seq_no": 1,
                            "start": {"offset": 1},
                            "limit": {"offset": 100},
                            "num_bytes": 1024,
                            "setsum": "abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234"
                        }
                    ]
                }
            ],
            "snapshot_for_root": {
                "setsum": "1b5797c4029b6664a74ccebba552f95767a22731a375cdddc0538afd01e88116",
                "path_to_snapshot": "snapshot/SNAPSHOT.1b5797c4029b6664a74ccebba552f95767a22731a375cdddc0538afd01e88116",
                "depth": 1,
                "start": {"offset": 2379},
                "limit": {"offset": 4816},
                "num_bytes": 3694483
            },
            "fragments_to_drop_start": 100,
            "fragments_to_drop_limit": 200,
            "setsum_to_discard": "c921d21a0820be5d3b6f2d90942648f2853188bb0e3c6a22fe3dbd81c1e1c380",
            "first_to_keep": {"offset": 900883}
        }"#;

        let garbage: Garbage = serde_json::from_str(json).unwrap();

        // Verify snapshots_to_drop
        assert_eq!(garbage.snapshots_to_drop.len(), 1);
        assert_eq!(
            garbage.snapshots_to_drop[0].setsum.hexdigest(),
            "25bdf4e28c8079d3e0324db417fa28eede29f8d7cc34c71fac19c39ca4691792"
        );
        assert_eq!(
            garbage.snapshots_to_drop[0].path_to_snapshot,
            "snapshot/SNAPSHOT.25bdf4e28c8079d3e0324db417fa28eede29f8d7cc34c71fac19c39ca4691792"
        );
        assert_eq!(garbage.snapshots_to_drop[0].depth, 1);
        assert_eq!(
            garbage.snapshots_to_drop[0].start,
            LogPosition::from_offset(1)
        );
        assert_eq!(
            garbage.snapshots_to_drop[0].limit,
            LogPosition::from_offset(2379)
        );
        assert_eq!(garbage.snapshots_to_drop[0].num_bytes, 3796051);

        // Verify snapshots_to_make
        assert_eq!(garbage.snapshots_to_make.len(), 1);
        assert_eq!(
            garbage.snapshots_to_make[0].setsum.hexdigest(),
            "abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234"
        );
        assert_eq!(garbage.snapshots_to_make[0].depth, 2);
        assert_eq!(garbage.snapshots_to_make[0].writer, "garbage collection");
        assert_eq!(garbage.snapshots_to_make[0].fragments.len(), 1);
        assert_eq!(
            garbage.snapshots_to_make[0].fragments[0].seq_no,
            FragmentSeqNo::from_u64(1)
        );

        // Verify snapshot_for_root
        let root = garbage.snapshot_for_root.as_ref().unwrap();
        assert_eq!(
            root.setsum.hexdigest(),
            "1b5797c4029b6664a74ccebba552f95767a22731a375cdddc0538afd01e88116"
        );
        assert_eq!(root.start, LogPosition::from_offset(2379));
        assert_eq!(root.limit, LogPosition::from_offset(4816));

        // Verify fragment identifiers
        assert_eq!(
            garbage.fragments_to_drop_start,
            FragmentSeqNo::from_u64(100)
        );
        assert_eq!(
            garbage.fragments_to_drop_limit,
            FragmentSeqNo::from_u64(200)
        );

        // Verify setsum_to_discard
        assert_eq!(
            garbage.setsum_to_discard.hexdigest(),
            "c921d21a0820be5d3b6f2d90942648f2853188bb0e3c6a22fe3dbd81c1e1c380"
        );

        // Verify first_to_keep
        assert_eq!(garbage.first_to_keep, LogPosition::from_offset(900883));
    }

    #[test]
    fn garbage_path_includes_prefix_and_constant() {
        let path = Garbage::path("my-prefix");
        assert_eq!(path, "my-prefix/gc/GARBAGE");
        println!("garbage_path_includes_prefix_and_constant: path={}", path);
    }

    #[test]
    fn drop_fragment_rejects_gap_in_seq_no() {
        let mut garbage = Garbage::empty();
        let mut first = true;
        let mut first_to_keep = LogPosition::from_offset(1);
        let fragment1 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(2),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        let fragment3 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000003.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(3),
            start: LogPosition::from_offset(3),
            limit: LogPosition::from_offset(4),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        garbage
            .drop_fragment(&fragment1, &mut first, &mut first_to_keep)
            .unwrap();
        let err = garbage
            .drop_fragment(&fragment3, &mut first, &mut first_to_keep)
            .unwrap_err();
        let msg = format!("{}", err);
        println!("drop_fragment_rejects_gap_in_seq_no: err={}", msg);
        assert!(
            msg.contains("NonContiguousFragments"),
            "expected NonContiguousFragments error, got: {}",
            msg
        );
    }

    #[test]
    fn drop_fragment_rejects_out_of_order_seq_no() {
        let mut garbage = Garbage::empty();
        let mut first = true;
        let mut first_to_keep = LogPosition::from_offset(1);
        let fragment2 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000002.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(2),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        let fragment1 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(2),
            limit: LogPosition::from_offset(3),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        garbage
            .drop_fragment(&fragment2, &mut first, &mut first_to_keep)
            .unwrap();
        let err = garbage
            .drop_fragment(&fragment1, &mut first, &mut first_to_keep)
            .unwrap_err();
        let msg = format!("{}", err);
        println!("drop_fragment_rejects_out_of_order_seq_no: err={}", msg);
        assert!(
            msg.contains("NonContiguousFragments"),
            "expected NonContiguousFragments error, got: {}",
            msg
        );
    }

    #[test]
    fn drop_fragment_accepts_contiguous_seq_no() {
        let mut garbage = Garbage::empty();
        let mut first = true;
        let mut first_to_keep = LogPosition::from_offset(1);
        let fragment1 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(2),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        let fragment2 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000002.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(2),
            limit: LogPosition::from_offset(3),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        let fragment3 = Fragment {
            path: "log/Bucket=0000000000000000/FragmentSeqNo=0000000000000003.s3wal".to_string(),
            seq_no: FragmentSeqNo::from_u64(3),
            start: LogPosition::from_offset(3),
            limit: LogPosition::from_offset(4),
            num_bytes: 1,
            setsum: Setsum::default(),
        };
        garbage
            .drop_fragment(&fragment1, &mut first, &mut first_to_keep)
            .unwrap();
        garbage
            .drop_fragment(&fragment2, &mut first, &mut first_to_keep)
            .unwrap();
        garbage
            .drop_fragment(&fragment3, &mut first, &mut first_to_keep)
            .unwrap();
        assert_eq!(garbage.fragments_to_drop_start, FragmentSeqNo::from_u64(1));
        assert_eq!(garbage.fragments_to_drop_limit, FragmentSeqNo::from_u64(4));
        println!(
            "drop_fragment_accepts_contiguous_seq_no: start={}, limit={}",
            garbage.fragments_to_drop_start, garbage.fragments_to_drop_limit
        );
    }
}
