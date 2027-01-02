//! Manifests, and their immutable cousin, snapshots, are the metadata that describe a log.
//!
//! A manifest transitively names every file in object storage that is part of the log.
//!
//! Snapshots are content-addressable and immutable, while manifests get overwritten.  For that
//! reason, writers keep the ETag returned with each manifest for conditional updates.

use setsum::Setsum;

use crate::{
    Error, Fragment, FragmentIdentifier, FragmentSeqNo, Garbage, LogPosition, ManifestWitness,
    ScrubError, ScrubSuccess, SnapshotOptions, SnapshotPointerOrFragmentIdentifier,
};

/////////////////////////////////////////////// paths //////////////////////////////////////////////

pub fn manifest_path(prefix: &str) -> String {
    format!("{prefix}/{}", unprefixed_manifest_path())
}

pub fn unprefixed_manifest_path() -> String {
    "manifest/MANIFEST".to_string()
}

pub fn snapshot_prefix() -> String {
    "snapshot/".to_string()
}

pub fn unprefixed_snapshot_path(setsum: Setsum) -> String {
    format!("{}SNAPSHOT.{}", snapshot_prefix(), setsum.hexdigest())
}

pub fn snapshot_setsum(path: &str) -> Result<Setsum, Error> {
    let setsum = path
        .strip_prefix("snapshot/SNAPSHOT.")
        .ok_or_else(|| Error::CorruptManifest(format!("unparseable snapshot path: {}", path,)))?;
    let setsum = crate::parse_setsum(setsum).ok_or_else(|| {
        Error::CorruptManifest(format!("unparseable snapshot setsum in {}", path,))
    })?;
    Ok(setsum)
}

///////////////////////////////////////////// scrubbing /////////////////////////////////////////////

fn corrupt(source: &str, what: impl Into<String>) -> Box<ScrubError> {
    Box::new(ScrubError::CorruptManifest {
        manifest: source.into(),
        what: what.into(),
    })
}

// A sequence number identifies a fragment, regardless of how many records
// it contains. The first number may be unknown for a snapshot or a subrange.
pub(crate) fn check_sequence(
    fragments: &[Fragment],
    first: Option<FragmentSeqNo>,
) -> Result<(), Box<ScrubError>> {
    let Some(head) = fragments.first() else {
        return Ok(());
    };
    let mut expected = first.unwrap_or(head.seq_no.max(FragmentSeqNo::BEGIN));
    for (i, frag) in fragments.iter().enumerate() {
        if i > 0 {
            expected = expected
                .successor()
                .ok_or_else(|| corrupt(&frag.path, "fragment sequence overflow"))?;
        }
        if frag.seq_no != expected {
            return Err(Box::new(ScrubError::NonContiguousFragments {
                expected,
                got: frag.seq_no,
            }));
        }
    }
    Ok(())
}

// A root contains a snapshot prefix and a direct fragment tail. Snapshot
// pointers carry record ranges, but do not say how many fragments they cover.
fn scrub_layout(
    source: &str,
    snapshots: &[SnapshotPointer],
    fragments: &[Fragment],
    mut next: Option<LogPosition>,
    first_seq: Option<FragmentSeqNo>,
) -> Result<ScrubSuccess, Box<ScrubError>> {
    if snapshots.iter().any(|p| p.depth == 0) {
        return Err(corrupt(source, "zero snapshot depth"));
    }
    let mut bytes_read = 0u64;
    let mut calculated_setsum = Setsum::default();
    let ranges = snapshots
        .iter()
        .map(|p| (p.start, p.limit, p.num_bytes, p.setsum))
        .chain(
            fragments
                .iter()
                .map(|f| (f.start, f.limit, f.num_bytes, f.setsum)),
        );
    for (start, limit, bytes, sum) in ranges {
        if start >= limit || next.is_some_and(|expected| start != expected) {
            return Err(corrupt(
                source,
                format!("invalid range {start:?}..{limit:?}, expected start {next:?}"),
            ));
        }
        next = Some(limit);
        bytes_read = bytes_read
            .checked_add(bytes)
            .ok_or_else(|| corrupt(source, "byte count overflow"))?;
        calculated_setsum += sum;
    }
    if snapshots.is_empty() {
        check_sequence(fragments, first_seq)?;
    } else {
        check_sequence(fragments, None)?;
        if let (Some(first), Some(tail)) = (first_seq, fragments.first()) {
            // Each snapshot contains at least one fragment, and each
            // fragment contains at least one record. Check exact adjacency
            // across snapshot boundaries when the reader resolves them.
            let hidden = tail.seq_no.as_u64().checked_sub(first.as_u64());
            let records = tail.start.offset() - snapshots[0].start.offset();
            if !hidden.is_some_and(|n| (snapshots.len() as u64..=records).contains(&n)) {
                return Err(corrupt(
                    source,
                    "fragment sequence inconsistent with snapshot prefix",
                ));
            }
        }
    }
    Ok(ScrubSuccess {
        calculated_setsum,
        bytes_read,
        short_read: false,
    })
}

////////////////////////////////////////// SnapshotPointer /////////////////////////////////////////

/// A SnapshotPointer is a pointer to a snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Deserialize, serde::Serialize)]
pub struct SnapshotPointer {
    #[serde(
        deserialize_with = "super::deserialize_setsum",
        serialize_with = "super::serialize_setsum"
    )]
    pub setsum: setsum::Setsum,
    pub path_to_snapshot: String,
    pub depth: u8,
    pub start: LogPosition,
    pub limit: LogPosition,
    pub num_bytes: u64,
}

impl From<&Snapshot> for SnapshotPointer {
    fn from(snap: &Snapshot) -> Self {
        snap.to_pointer()
    }
}

///////////////////////////////////////////// Snapshot /////////////////////////////////////////////

/// A snapshot is, transitively, a set of contiguous fragments.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Snapshot {
    pub path: String,
    pub depth: u8,
    #[serde(
        deserialize_with = "super::deserialize_setsum",
        serialize_with = "super::serialize_setsum"
    )]
    pub setsum: Setsum,
    pub writer: String,
    pub snapshots: Vec<SnapshotPointer>,
    pub fragments: Vec<Fragment>,
}

impl Snapshot {
    /// Sums up the number of bytes referred to by this snapshot.
    pub fn num_bytes(&self) -> u64 {
        self.snapshots.iter().map(|s| s.num_bytes).sum::<u64>()
            + self.fragments.iter().map(|f| f.num_bytes).sum::<u64>()
    }

    /// Validate one snapshot without fetching its children.
    pub fn scrub(&self) -> Result<ScrubSuccess, Box<ScrubError>> {
        if self.fragments.is_empty() == self.snapshots.is_empty() {
            return Err(corrupt(
                &self.path,
                "expected either fragments or child snapshots",
            ));
        }
        if self.depth == 0 || self.snapshots.iter().any(|s| s.depth >= self.depth) {
            return Err(corrupt(&self.path, "snapshot depth does not decrease"));
        }
        let result = scrub_layout(&self.path, &self.snapshots, &self.fragments, None, None)?;
        if result.calculated_setsum != self.setsum
            || self.path != unprefixed_snapshot_path(self.setsum)
        {
            return Err(corrupt(
                &self.path,
                "snapshot setsum, contents and path disagree",
            ));
        }
        Ok(result)
    }

    // The logical record checksum does not cover fragment sequence numbers,
    // individual byte counts or child paths. Writer IDs may differ.
    pub(crate) fn check_layout(&self, expected: &Snapshot) -> Result<(), Error> {
        if self.fragments != expected.fragments || self.snapshots != expected.snapshots {
            return Err(Error::CorruptManifest(format!(
                "snapshot layout mismatch for {}",
                expected.path
            )));
        }
        Ok(())
    }

    pub(crate) fn validate_for(&self, pointer: &SnapshotPointer) -> Result<(), Error> {
        let checked = self
            .scrub()
            .map_err(|e| Error::CorruptManifest(e.to_string()))?;
        // A GC split can reuse a shallower object with identical contents.
        if self.depth > pointer.depth
            || self.path != pointer.path_to_snapshot
            || self.setsum != pointer.setsum
            || checked.bytes_read != pointer.num_bytes
            || self.minimum_log_position() != pointer.start
            || self.limiting_log_position() != pointer.limit
        {
            return Err(Error::CorruptManifest(format!(
                "snapshot does not match pointer {}",
                pointer.path_to_snapshot
            )));
        }
        Ok(())
    }

    /// Return the the next address to insert into the log.
    pub fn limiting_log_position(&self) -> LogPosition {
        let frags = self
            .fragments
            .iter()
            .map(|f| f.limit)
            .max_by_key(|p| p.offset());
        let snaps = self
            .snapshots
            .iter()
            .map(|s| s.limit)
            .max_by_key(|p| p.offset());
        match (frags, snaps) {
            (Some(f), Some(s)) => LogPosition {
                offset: std::cmp::max(f.offset, s.offset),
            },
            (Some(f), None) => f,
            (None, Some(s)) => s,
            (None, None) => LogPosition::from_offset(1),
        }
    }

    /// Return the lowest addressable offset in the log.
    pub fn minimum_log_position(&self) -> LogPosition {
        let frags = self
            .fragments
            .iter()
            .map(|f| f.start)
            .min_by_key(|p| p.offset());
        let snaps = self
            .snapshots
            .iter()
            .map(|s| s.start)
            .min_by_key(|p| p.offset());
        match (frags, snaps) {
            (Some(f), Some(s)) => LogPosition {
                offset: std::cmp::min(f.offset, s.offset),
            },
            (Some(f), None) => f,
            (None, Some(s)) => s,
            (None, None) => LogPosition::from_offset(1),
        }
    }

    pub fn to_pointer(&self) -> SnapshotPointer {
        SnapshotPointer {
            setsum: self.setsum,
            path_to_snapshot: self.path.clone(),
            depth: self.depth,
            start: self.minimum_log_position(),
            limit: self.limiting_log_position(),
            num_bytes: self.num_bytes(),
        }
    }
}

///////////////////////////////////////////// Manifest /////////////////////////////////////////////

/// The manifest format used by a log. Opening a log preserves its format.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StorageFormat {
    /// Pending keyed writes may expire when records are collected.
    V5,
    /// Collection preserves keyed results for published records.
    V6,
}

/// Where GC must check for incomplete receipts before retiring records.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum ReceiptCoverage {
    /// A v5 log may already have retired unresolved writes.
    #[default]
    Legacy,
    /// Every retained winner already has a durable answer.
    Clean,
    /// Only the last fragment may need checks on these primary shards.
    Tail(u64),
    /// Check these primary shards across the retiring range.
    Range(u64),
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Manifest {
    /// SHA-256 digest of the most recently committed garbage collection plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_plan_digest: Option<String>,
    /// Digest of the immutable receipt index on a compacted log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_archive: Option<String>,
    /// Conservative coverage of any outstanding receipt completions.
    #[serde(default)]
    pub(crate) receipt_coverage: ReceiptCoverage,
    #[serde(
        deserialize_with = "super::deserialize_setsum",
        serialize_with = "super::serialize_setsum"
    )]
    pub setsum: Setsum,
    #[serde(
        default,
        deserialize_with = "super::deserialize_setsum",
        serialize_with = "super::serialize_setsum"
    )]
    pub collected: Setsum,
    pub acc_bytes: u64,
    pub writer: String,
    pub snapshots: Vec<SnapshotPointer>,
    pub fragments: Vec<Fragment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_offset: Option<LogPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_seq_no: Option<FragmentIdentifier>,
}

impl Manifest {
    /// Inspect the storage format without exposing receipt bookkeeping.
    pub fn storage_format(&self) -> StorageFormat {
        match self.receipt_coverage {
            ReceiptCoverage::Legacy => StorageFormat::V5,
            _ => StorageFormat::V6,
        }
    }

    /// Generate a new manifest that's empty and suitable for initialization.
    pub fn new_empty(writer: &str) -> Self {
        Self {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            writer: writer.to_string(),
            snapshots: vec![],
            fragments: vec![],
            initial_offset: None,
            initial_seq_no: None,
        }
    }

    /// Possibly generate a new snapshot from self if the conditions are right.
    ///
    /// This just creates a snapshot.  Install it to object store and then call apply_snapshot when
    /// it is durable to modify the manifest.
    pub fn generate_snapshot(
        &self,
        snapshot_options: SnapshotOptions,
        writer: &str,
    ) -> Option<Snapshot> {
        let writer = writer.to_string();
        // Collection and concurrent rollovers can leave shallower pointers
        // after a full run. Never skip intervening pointers to reach fanout.
        // A single child would have the same object path as its parent.
        let fanout = snapshot_options.snapshot_rollover_threshold.max(2);
        let run = self
            .snapshots
            .chunk_by(|a, b| a.depth == b.depth)
            .filter(|run| run.len() >= fanout && run[0].depth < u8::MAX)
            .max_by_key(|run| run[0].depth);
        if let Some(run) = run {
            let depth = run[0].depth;
            let mut snapshots = run[run.len() - fanout..].to_vec();
            // Include a shallower leading pointer from a previous GC split.
            let first = &self.snapshots[0];
            if first.depth < depth && first.limit == snapshots[0].start {
                snapshots.insert(0, first.clone());
            }
            let mut setsum = Setsum::default();
            for pointer in &snapshots {
                setsum += pointer.setsum;
            }
            let path = unprefixed_snapshot_path(setsum);
            tracing::info!("generating snapshot {path}");
            return Some(Snapshot {
                path,
                depth: depth + 1,
                setsum,
                writer,
                snapshots,
                fragments: vec![],
            });
        }
        // Fragments are in sequence order. Leave the newest one in the
        // manifest so the next sequence number is always recoverable.
        let count = snapshot_options.fragment_rollover_threshold;
        if count == 0 || self.fragments.len() <= count {
            return None;
        }
        let fragments = self.fragments[..count].to_vec();
        let mut setsum = Setsum::default();
        for fragment in &fragments {
            setsum += fragment.setsum;
        }
        let path = unprefixed_snapshot_path(setsum);
        tracing::info!("generating snapshot {path}");
        Some(Snapshot {
            path,
            depth: 1,
            setsum,
            writer,
            snapshots: vec![],
            fragments,
        })
    }

    /// Given a snapshot, apply it to the manifest.  This modifies the manifest to refer to the
    /// snapshot and removes from the manifest all data that is now part of the snapshot.
    pub fn apply_snapshot(&mut self, snapshot: &Snapshot) -> Result<(), Error> {
        self.scrub()?;
        snapshot.scrub()?;
        // Match every entry before mutating, including paths and byte
        // counts that the setsum does not cover.
        if let Some(first) = snapshot.snapshots.first() {
            let start = self.snapshots.partition_point(|p| p.start < first.start);
            if !self.snapshots[start..].starts_with(&snapshot.snapshots) {
                return Err(Error::CorruptManifest(
                    "snapshot must replace adjacent pointers".into(),
                ));
            }
            let end = start + snapshot.snapshots.len();
            self.snapshots.splice(start..end, [snapshot.to_pointer()]);
        } else {
            // A new leaf replaces a prefix and must preserve the direct tail.
            if snapshot.fragments.len() >= self.fragments.len()
                || !self.fragments.starts_with(&snapshot.fragments)
            {
                return Err(Error::CorruptManifest(
                    "snapshot must replace a fragment prefix and leave a tail".into(),
                ));
            }
            self.fragments.drain(..snapshot.fragments.len());
            self.snapshots.push(snapshot.to_pointer());
        }
        self.scrub()?;
        Ok(())
    }

    /// A valid append advances both the next sequence number and the record offset.
    pub fn can_apply_fragment(&self, fragment: &Fragment) -> bool {
        Some(fragment.seq_no) == self.next_fragment_seq_no()
            && fragment.start == self.next_position()
            && fragment.start < fragment.limit
    }

    /// Modify the manifest to apply the fragment to it.
    pub fn apply_fragment(&mut self, fragment: Fragment) {
        self.apply_with_shards(fragment, 0);
    }

    pub(crate) fn apply_with_shards(&mut self, fragment: Fragment, shards: u64) {
        use ReceiptCoverage::*;
        self.receipt_coverage = match self.receipt_coverage {
            Legacy => Legacy,
            Clean if shards == 0 => Clean,
            Clean => Tail(shards),
            Tail(prior) | Range(prior) => Range(prior | shards),
        };
        self.setsum += fragment.setsum;
        self.acc_bytes = self.acc_bytes.saturating_add(fragment.num_bytes);
        self.fragments.push(fragment);
    }

    /// Estimate the size of the manifest in bytes.
    pub fn estimate_size(&self) -> usize {
        let mut acc = 0;
        for fragment in self.fragments.iter() {
            acc += std::mem::size_of::<Fragment>();
            acc += fragment.path.len();
        }
        acc += std::mem::size_of::<Manifest>();
        acc
    }

    /// True iff some fragment overlaps with the given position, by offset.
    pub fn contains_position(&self, position: LogPosition) -> bool {
        self.fragments
            .iter()
            .any(|f| f.possibly_contains_position(position))
    }

    /// The oldest LogPosition in the manifest.
    pub fn oldest_position(&self) -> LogPosition {
        let frags = self
            .fragments
            .iter()
            .map(|f| f.start)
            .min_by_key(|p| p.offset());
        let snaps = self
            .snapshots
            .iter()
            .map(|s| s.start)
            .min_by_key(|p| p.offset());
        match (frags, snaps) {
            (Some(f), Some(s)) => LogPosition {
                offset: std::cmp::min(f.offset, s.offset),
            },
            (Some(f), None) => f,
            (None, Some(s)) => s,
            (None, None) => self.initial_offset.unwrap_or(LogPosition::from_offset(1)),
        }
    }

    /// The LogPosition of the next record to be written.
    pub fn next_position(&self) -> LogPosition {
        let frags = self
            .fragments
            .iter()
            .map(|f| f.limit)
            .max_by_key(|p| p.offset());
        let snaps = self
            .snapshots
            .iter()
            .map(|s| s.limit)
            .max_by_key(|p| p.offset());
        match (frags, snaps) {
            (Some(f), Some(s)) => LogPosition {
                offset: std::cmp::max(f.offset, s.offset),
            },
            (Some(f), None) => f,
            (None, Some(s)) => s,
            (None, None) => self.initial_offset.unwrap_or(LogPosition::from_offset(1)),
        }
    }

    /// Return the first direct fragment containing or following the position.
    /// Fragment limits are exclusive. This lookup does not load snapshots.
    pub fn fragment_for_position(&self, position: LogPosition) -> Option<&Fragment> {
        self.fragments.iter().find(|f| f.limit > position)
    }

    /// Round down to the nearest boundary so that the given log position will not bisect a
    /// snapshot or fragment in the manifest.  If the given log position does not overlap any
    /// snapshot or fragment, None will be returned.
    pub fn round_to_boundary(&self, position: LogPosition) -> Option<LogPosition> {
        for snapshot in self.snapshots.iter() {
            if LogPosition::contains_offset(snapshot.start, snapshot.limit, position.offset) {
                return Some(snapshot.start);
            }
        }
        for fragment in self.fragments.iter() {
            if LogPosition::contains_offset(fragment.start, fragment.limit, position.offset) {
                return Some(fragment.start);
            }
        }
        if position == self.next_position() {
            Some(position)
        } else {
            None
        }
    }

    /// Check the root without I/O. Use [crate::low_level::LogReader::scrub] with
    /// unlimited limits to verify the complete sequence through snapshots.
    pub fn scrub(&self) -> Result<ScrubSuccess, Box<ScrubError>> {
        let first = self.initial_seq_no.unwrap_or(FragmentSeqNo::BEGIN);
        if first == FragmentSeqNo::ZERO
            || (first > FragmentSeqNo::BEGIN && self.initial_offset.is_none())
        {
            return Err(corrupt("manifest", "invalid initial fragment boundary"));
        }
        if !self.snapshots.is_empty() && self.fragments.is_empty() {
            // next_fragment_seq_no relies on the last direct fragment.
            return Err(corrupt(
                "manifest",
                "snapshot prefix without a fragment tail",
            ));
        }
        let result = scrub_layout(
            "manifest",
            &self.snapshots,
            &self.fragments,
            Some(self.initial_offset.unwrap_or(LogPosition::from_offset(1))),
            Some(first),
        )?;
        if self.setsum != result.calculated_setsum + self.collected {
            return Err(corrupt(
                "manifest",
                "manifest setsum does not match retained and collected records",
            ));
        }
        if self.acc_bytes < result.bytes_read {
            return Err(corrupt(
                "manifest",
                "retained bytes exceed accumulated bytes",
            ));
        }
        Ok(result)
    }

    /// The next sequence number to generate, or None if the log has exhausted them.
    pub fn next_fragment_seq_no(&self) -> Option<FragmentIdentifier> {
        if let Some(max_seq_no) = self.fragments.iter().map(|f| f.seq_no).max() {
            max_seq_no.successor()
        } else {
            Some(self.initial_seq_no.unwrap_or(FragmentIdentifier::BEGIN))
        }
    }

    /// The published bounds identify the collection, but only the digest
    /// ties its complete deletion list to the conditional manifest update.
    pub(crate) fn garbage_applied(&self, garbage: &Garbage) -> Result<bool, Error> {
        if garbage.fragments_to_drop_start < FragmentSeqNo::BEGIN
            || garbage.fragments_to_drop_start > garbage.fragments_to_drop_limit
            || garbage.snapshots_to_drop.iter().any(|snap| {
                snap.start >= garbage.first_to_keep
                    || snap.path_to_snapshot != unprefixed_snapshot_path(snap.setsum)
            })
        {
            return Err(Error::CorruptGarbage("invalid deletion target".into()));
        }
        if self.initial_seq_no != Some(garbage.fragments_to_drop_limit)
            || self.oldest_position() != garbage.first_to_keep
        {
            return Ok(false);
        }
        if self.gc_plan_digest.as_deref() != Some(garbage.digest()?.as_str()) {
            return Err(Error::CorruptGarbage(
                "saved plan does not match the committed GC digest".into(),
            ));
        }
        Ok(true)
    }

    /// Preview the manifest after collection. This only computes an in-memory
    /// value. Use [crate::Writer::publish_collection] to complete pending
    /// receipts and recheck reader cursors before advancing retention.
    ///
    /// ```compile_fail
    /// # use s3wal::low_level::{Garbage, ManifestManager};
    /// # async fn bypass(manager: &ManifestManager, plan: Garbage) {
    /// let view = manager.latest();
    /// let next = view.manifest.apply_garbage(plan).unwrap().unwrap();
    /// manager.install(Some(&view.witness), &next).await.unwrap();
    /// # }
    /// ```
    #[allow(clippy::result_large_err)]
    pub fn apply_garbage(&self, garbage: Garbage) -> Result<Option<Self>, Error> {
        self.with_garbage(&garbage)
    }

    pub(crate) fn with_garbage(&self, garbage: &Garbage) -> Result<Option<Self>, Error> {
        if garbage.is_empty() {
            return Err(Error::GarbageCollectionPrecondition(
                SnapshotPointerOrFragmentIdentifier::Stringy(
                    "cannot apply empty garbage".to_string(),
                ),
            ));
        }
        if self.garbage_applied(garbage)? {
            return Ok(None);
        }
        let mut setsum_to_discard = Setsum::default();
        let start = garbage.fragments_to_drop_start;
        let limit = garbage.fragments_to_drop_limit;
        // Collection removes a prefix. Even when it empties the log it
        // must preserve the next slot, which may hold an unpublished PUT.
        let first = self.initial_seq_no.unwrap_or(FragmentSeqNo::BEGIN);
        if (!garbage.snapshot_only() && start != first)
            || limit <= first
            || self.next_fragment_seq_no().is_some_and(|next| limit > next)
        {
            return Err(Error::GarbageCollectionPrecondition(limit.into()));
        }
        let mut new = self.clone();
        for to_drop in garbage.snapshots_to_drop.iter() {
            if let Some(index) = new.snapshots.iter().position(|s| s == to_drop) {
                if Some(to_drop) != garbage.snapshot_for_root.as_ref() {
                    setsum_to_discard += to_drop.setsum;
                }
                new.snapshots.remove(index);
            }
        }
        new.fragments.retain(|fragment| {
            if (start..limit).contains(&fragment.seq_no) {
                setsum_to_discard += fragment.setsum;
                false
            } else {
                true
            }
        });
        let mut root_setsum = Setsum::default();
        if let Some(snap) = garbage.snapshot_for_root.as_ref() {
            if !new.snapshots.contains(snap) {
                root_setsum = snap.setsum;
                new.snapshots.insert(0, snap.clone());
            }
        }
        if setsum_to_discard - root_setsum != garbage.setsum_to_discard {
            return Err(Error::GarbageCollectionPrecondition(
                SnapshotPointerOrFragmentIdentifier::Stringy(format!(
                    "Setsum mismatch: {} != {}",
                    setsum_to_discard.hexdigest(),
                    garbage.setsum_to_discard.hexdigest()
                )),
            ));
        }
        // Only the planned root has had its first retained fragment
        // checked. A concurrent rollover may have changed the layout.
        if new.snapshots.first() != garbage.snapshot_for_root.as_ref() {
            return Err(Error::GarbageCollectionPrecondition(limit.into()));
        }
        new.gc_plan_digest = Some(garbage.digest()?);
        new.collected += garbage.setsum_to_discard;
        new.initial_offset = Some(garbage.first_to_keep);
        new.initial_seq_no = Some(garbage.fragments_to_drop_limit);
        // The retiring prefix is checked before the CAS. With only one
        // fragment left, all remaining uncertainty belongs to that tail.
        new.receipt_coverage = match new.receipt_coverage {
            ReceiptCoverage::Legacy => ReceiptCoverage::Legacy,
            _ if new.oldest_position() == new.next_position() => ReceiptCoverage::Clean,
            ReceiptCoverage::Range(mask)
                if new.snapshots.is_empty() && new.fragments.len() == 1 =>
            {
                ReceiptCoverage::Tail(mask)
            }
            coverage => coverage,
        };
        new.scrub()?;

        // Sanity check that new manifest contains valid range of logs
        // From the scrub above we know the manifest is continuous, so we only need to check endpoints
        if new.oldest_position() > garbage.first_to_keep {
            tracing::error!("Manifest after garbage collection does not contain the first log to keep: needs logs since position {:?} to be present, but the smallest log postion available is {:?}", garbage.first_to_keep, new.oldest_position());
            return Err(Error::CorruptManifest(
                "Manifest corruption detected after GC: missing first log to keep".to_string(),
            ));
        }
        if new.next_position() != self.next_position() {
            tracing::error!("Manifest after garbage collection has a different max log position: expected next log position to be {:?}, but got {:?}", self.next_position(), new.next_position());
            return Err(Error::CorruptManifest(
                "Manifest corruption detected after GC: next log position mismatch".to_string(),
            ));
        }
        Ok(Some(new))
    }
}

////////////////////////////////////////// ManifestAndWitness /////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ManifestAndWitness {
    pub manifest: Manifest,
    pub witness: ManifestWitness,
}

/// Result of refreshing a cached manifest witness.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManifestRefresh {
    /// The cached witness still identifies the current manifest.
    Unchanged,
    /// The manifest changed; the new manifest and witness are included so the
    /// caller does not have to issue a second load request.
    Changed(Box<ManifestAndWitness>),
    /// The manifest does not exist.
    Missing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ManifestBounds {
    #[serde(rename = "oldest_timestamp")]
    pub oldest_position: LogPosition,
    #[serde(rename = "next_write_timestamp")]
    pub next_position: LogPosition,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ManifestBoundsAndWitness {
    pub bounds: ManifestBounds,
    pub witness: ManifestWitness,
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use crate::storage::ETag;

    use super::*;

    #[test]
    fn rollover_keeps_pointers_on_both_sides_of_the_run() {
        let options = SnapshotOptions {
            snapshot_rollover_threshold: 2,
            fragment_rollover_threshold: 2,
        };
        let mut root = Manifest::new_empty("test");
        for (i, depth) in [3, 2, 2, 1].into_iter().enumerate() {
            let start = LogPosition::from_offset(i as u64 + 1);
            let mut setsum = Setsum::default();
            setsum.insert(&[i as u8]);
            root.setsum += setsum;
            root.acc_bytes += 1;
            root.snapshots.push(SnapshotPointer {
                path_to_snapshot: unprefixed_snapshot_path(setsum),
                depth,
                setsum,
                start,
                limit: start + 1usize,
                num_bytes: 1,
            });
        }
        let seq_no = FragmentSeqNo::from_u64(5);
        root.apply_fragment(Fragment {
            path: crate::unprefixed_fragment_path(seq_no),
            seq_no,
            start: LogPosition::from_offset(5),
            limit: LogPosition::from_offset(6),
            num_bytes: 1,
            setsum: Setsum::default(),
        });
        let original = root.clone();
        let snapshot = root.generate_snapshot(options, "test").unwrap();
        assert_eq!(snapshot.snapshots, original.snapshots[1..3]);
        let mut changed = snapshot.clone();
        changed.snapshots[0].num_bytes += 1;
        assert!(root.apply_snapshot(&changed).is_err());
        assert_eq!(root, original);
        root.apply_snapshot(&snapshot).unwrap();
        assert_eq!(
            root.snapshots,
            [
                original.snapshots[0].clone(),
                snapshot.to_pointer(),
                original.snapshots[3].clone(),
            ]
        );
        assert_eq!(root.fragments, original.fragments);
        root.scrub().unwrap();

        // Equal depths separated by a shallower pointer are not a run.
        let mut separated = original;
        for (pointer, depth) in separated.snapshots.iter_mut().zip([2, 1, 2, 1]) {
            pointer.depth = depth;
        }
        assert!(separated.generate_snapshot(options, "test").is_none());
    }

    #[test]
    fn paths() {
        assert_eq!("myprefix/manifest/MANIFEST", manifest_path("myprefix"));
        assert_eq!(
            "snapshot/SNAPSHOT.0000000000000000000000000000000000000000000000000000000000000000",
            unprefixed_snapshot_path(Setsum::default())
        );
        assert_eq!("snapshot/", snapshot_prefix(),);
    }

    #[test]
    fn fragment_contains_position() {
        let fragment = Fragment {
            path: "path".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::default(),
        };
        assert!(!fragment.possibly_contains_position(LogPosition::from_offset(0)));
        assert!(fragment.possibly_contains_position(LogPosition::from_offset(1)));
        assert!(fragment.possibly_contains_position(LogPosition::from_offset(41)));
        assert!(!fragment.possibly_contains_position(LogPosition::from_offset(42)));
        assert!(!fragment.possibly_contains_position(LogPosition::from_offset(u64::MAX)));
    }

    #[test]
    fn manifest_contains_position() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 4100,
            setsum: Setsum::default(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::default(),
        };
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 8200,
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(!manifest.contains_position(LogPosition::from_offset(0)));
        assert!(manifest.contains_position(LogPosition::from_offset(1)));
        assert!(manifest.contains_position(LogPosition::from_offset(41)));
        assert!(manifest.contains_position(LogPosition::from_offset(41)));
        assert!(!manifest.contains_position(LogPosition::from_offset(42)));
        assert!(!manifest.contains_position(LogPosition::from_offset(u64::MAX)));
    }

    #[test]
    fn manifest_scrub_setsum() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: Setsum::from_hexdigest(
                "307d93deb6b3e91525dc277027bc34958d8f1e74965e4c027820c3596e0f2847",
            )
            .unwrap(),
            collected: Setsum::default(),
            acc_bytes: 8200,
            snapshots: vec![],
            fragments: vec![fragment1.clone(), fragment2.clone()],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(manifest.scrub().is_ok());
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: Setsum::from_hexdigest(
                "6c5b5ee2c5e741a8d190d215d6cb2802a57ce0d3bb5a1a0223964e97acfa8083",
            )
            .unwrap(),
            collected: Setsum::default(),
            acc_bytes: 8200,
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(manifest.scrub().is_err());
    }

    #[test]
    fn apply_fragment() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 41,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 42,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let mut manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(!manifest.can_apply_fragment(&fragment2));
        assert!(manifest.can_apply_fragment(&fragment1));
        manifest.apply_fragment(fragment1);
        assert!(manifest.can_apply_fragment(&fragment2));
        manifest.apply_fragment(fragment2);
        assert_eq!(
            Manifest {
                gc_plan_digest: None,
                receipt_coverage: crate::ReceiptCoverage::Clean,
                receipt_archive: None,
                writer: "manifest writer 1".to_string(),
                setsum: Setsum::from_hexdigest(
                    "307d93deb6b3e91525dc277027bc34958d8f1e74965e4c027820c3596e0f2847",
                )
                .unwrap(),
                collected: Setsum::default(),
                acc_bytes: 83,
                snapshots: vec![],
                fragments: vec![
                    Fragment {
                        path: "path1".to_string(),
                        seq_no: FragmentSeqNo::from_u64(1),
                        start: LogPosition::from_offset(1),
                        limit: LogPosition::from_offset(22),
                        num_bytes: 41,
                        setsum: Setsum::from_hexdigest(
                            "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465"
                        )
                        .unwrap()
                    },
                    Fragment {
                        path: "path2".to_string(),
                        seq_no: FragmentSeqNo::from_u64(2),
                        start: LogPosition::from_offset(22),
                        limit: LogPosition::from_offset(42),
                        num_bytes: 42,
                        setsum: Setsum::from_hexdigest(
                            "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1"
                        )
                        .unwrap()
                    }
                ],
                initial_offset: None,
                initial_seq_no: None,
            },
            manifest
        );
    }

    #[test]
    fn apply_fragment_with_snapshots() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 41,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 42,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let fragment3 = Fragment {
            path: "path3".to_string(),
            seq_no: FragmentSeqNo::from_u64(3),
            start: LogPosition::from_offset(42),
            limit: LogPosition::from_offset(84),
            num_bytes: 100,
            setsum: Setsum::from_hexdigest(
                "3b82c2baba815ec0f7ead22dc91939cc31bf338bb599ff0435251380fd0722ad",
            )
            .unwrap(),
        };
        let mut manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: fragment1.setsum + fragment2.setsum,
            collected: Setsum::default(),
            acc_bytes: 83,
            snapshots: vec![SnapshotPointer {
                path_to_snapshot: "snap.1".to_string(),
                setsum: fragment1.setsum,
                start: fragment1.start,
                limit: fragment1.limit,
                depth: 1,
                num_bytes: fragment1.num_bytes,
            }],
            fragments: vec![fragment2.clone()],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(manifest.can_apply_fragment(&fragment3));
        manifest.apply_fragment(fragment3.clone());
        assert_eq!(
            Manifest {
                gc_plan_digest: None,
                receipt_coverage: crate::ReceiptCoverage::Clean,
                receipt_archive: None,
                writer: "manifest writer 1".to_string(),
                setsum: Setsum::from_hexdigest(
                    "70ff5599703548d61cc7fa9d53d66d61be4e52ff4bf84b07ad45d6d96b174af4"
                )
                .unwrap(),
                collected: Setsum::default(),
                acc_bytes: 183,
                snapshots: vec![SnapshotPointer {
                    path_to_snapshot: "snap.1".to_string(),
                    setsum: fragment1.setsum,
                    start: fragment1.start,
                    limit: fragment1.limit,
                    depth: 1,
                    num_bytes: fragment1.num_bytes,
                }],
                fragments: vec![fragment2.clone(), fragment3.clone()],
                initial_offset: None,
                initial_seq_no: None,
            },
            manifest
        );
    }

    #[test]
    fn manifest_limiting_log_position_with_initial_offset() {
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(10)),
        };
        assert_eq!(manifest.next_position(), LogPosition::from_offset(100));
        assert_eq!(manifest.oldest_position(), LogPosition::from_offset(100));
        assert_eq!(
            manifest.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(10))
        );
        assert_eq!(
            manifest.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(10))
        );

        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(10),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(200),
            num_bytes: 100,
            setsum: Setsum::default(),
        };
        let manifest_with_fragment = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(10)),
        };
        assert_eq!(
            manifest_with_fragment.next_position(),
            LogPosition::from_offset(200)
        );
        assert_eq!(
            manifest_with_fragment.oldest_position(),
            LogPosition::from_offset(100)
        );
        assert_eq!(
            manifest_with_fragment.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(11)),
        );
    }

    #[test]
    fn manifest_minimum_log_position_with_initial_offset() {
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(10)),
        };
        assert_eq!(manifest.oldest_position(), LogPosition::from_offset(100));
        assert_eq!(manifest.next_position(), LogPosition::from_offset(100));
        assert_eq!(
            manifest.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(10))
        );

        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(10),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(200),
            num_bytes: 100,
            setsum: Setsum::default(),
        };
        let manifest_with_fragment = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(10)),
        };
        assert_eq!(
            manifest_with_fragment.oldest_position(),
            LogPosition::from_offset(100)
        );
        assert_eq!(
            manifest_with_fragment.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(11))
        );
    }

    #[test]
    fn manifest_position_bounds_with_initial_offset_and_snapshots() {
        let snapshot = SnapshotPointer {
            path_to_snapshot: "snap.1".to_string(),
            setsum: Setsum::default(),
            start: LogPosition::from_offset(50),
            limit: LogPosition::from_offset(75),
            depth: 1,
            num_bytes: 25,
        };
        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(200),
            num_bytes: 100,
            setsum: Setsum::default(),
        };

        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 125,
            snapshots: vec![snapshot],
            fragments: vec![fragment],
            initial_offset: Some(LogPosition::from_offset(25)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(1)),
        };

        assert_eq!(manifest.oldest_position(), LogPosition::from_offset(50));
        assert_eq!(manifest.next_position(), LogPosition::from_offset(200));
    }

    #[test]
    fn manifest_serialization_with_initial_offset() {
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(1000)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(100)),
        };

        let serialized = serde_json::to_string(&manifest).unwrap();
        let deserialized: Manifest = serde_json::from_str(&serialized).unwrap();
        assert_eq!(manifest, deserialized);
        assert_eq!(
            deserialized.initial_offset,
            Some(LogPosition::from_offset(1000))
        );
        assert_eq!(
            deserialized.initial_seq_no,
            Some(FragmentSeqNo::from_u64(100))
        );

        let manifest_none = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: None,
            initial_seq_no: None,
        };

        let serialized_none = serde_json::to_string(&manifest_none).unwrap();
        let deserialized_none: Manifest = serde_json::from_str(&serialized_none).unwrap();
        assert_eq!(manifest_none, deserialized_none);
        assert_eq!(deserialized_none.initial_offset, None);
    }

    #[test]
    fn manifest_fragment_operations_with_initial_offset() {
        let mut manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(500)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(50)),
        };

        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(50),
            start: LogPosition::from_offset(500),
            limit: LogPosition::from_offset(600),
            num_bytes: 100,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };

        assert!(manifest.can_apply_fragment(&fragment));
        manifest.apply_fragment(fragment.clone());

        let expected_manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: fragment.setsum,
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment],
            initial_offset: Some(LogPosition::from_offset(500)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(50)),
        };

        assert_eq!(manifest, expected_manifest);
        assert_eq!(
            manifest.next_fragment_seq_no(),
            Some(FragmentSeqNo::from_u64(51))
        );
    }

    #[test]
    fn manifest_fragment_for_position_with_initial_offset() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(150),
            num_bytes: 50,
            setsum: Setsum::default(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(150),
            limit: LogPosition::from_offset(200),
            num_bytes: 50,
            setsum: Setsum::default(),
        };

        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment1.clone(), fragment2.clone()],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(1)),
        };

        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(120)),
            Some(&fragment1)
        );
        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(150)),
            Some(&fragment2)
        );
        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(200)),
            None
        );
        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(175)),
            Some(&fragment2)
        );
        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(50)),
            Some(&fragment1)
        );
        assert_eq!(
            manifest.fragment_for_position(LogPosition::from_offset(250)),
            None
        );
    }

    #[test]
    fn manifest_contains_position_with_initial_offset() {
        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(200),
            num_bytes: 100,
            setsum: Setsum::default(),
        };

        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(1)),
        };

        assert!(!manifest.contains_position(LogPosition::from_offset(50)));
        assert!(manifest.contains_position(LogPosition::from_offset(150)));
        assert!(!manifest.contains_position(LogPosition::from_offset(250)));
    }

    #[test]
    fn manifest_positions_with_initial_offset() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(150),
            num_bytes: 50,
            setsum: Setsum::default(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(150),
            limit: LogPosition::from_offset(200),
            num_bytes: 50,
            setsum: Setsum::default(),
        };

        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 100,
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
            initial_offset: Some(LogPosition::from_offset(100)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(42)),
        };

        assert_eq!(manifest.oldest_position(), LogPosition::from_offset(100));
        assert_eq!(manifest.next_position(), LogPosition::from_offset(200));

        let empty_manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(500)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(50)),
        };

        assert_eq!(
            empty_manifest.oldest_position(),
            LogPosition::from_offset(500)
        );
        assert_eq!(
            empty_manifest.next_position(),
            LogPosition::from_offset(500)
        );
    }

    #[test]
    fn manifest_scrub_accepts_uniform_seq_no_identifiers() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "test_writer".to_string(),
            setsum: Setsum::from_hexdigest(
                "307d93deb6b3e91525dc277027bc34958d8f1e74965e4c027820c3596e0f2847",
            )
            .unwrap(),
            collected: Setsum::default(),
            acc_bytes: 8200,
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
            initial_offset: None,
            initial_seq_no: None,
        };
        assert!(
            manifest.scrub().is_ok(),
            "scrub should accept uniform SeqNo identifiers"
        );
    }

    #[test]
    fn snapshot_scrub_accepts_uniform_seq_no_identifiers() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let combined_setsum = fragment1.setsum + fragment2.setsum;
        let snapshot = Snapshot {
            path: unprefixed_snapshot_path(combined_setsum),
            depth: 1,
            setsum: combined_setsum,
            writer: "test_writer".to_string(),
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
        };
        assert!(
            snapshot.scrub().is_ok(),
            "scrub should accept uniform SeqNo identifiers"
        );
    }

    #[test]
    fn manifest_and_witness_serde_round_trip_empty_manifest() {
        let manifest = Manifest::new_empty("test-writer");
        let witness = ETag("test-etag-12345".to_string());
        let original = ManifestAndWitness { manifest, witness };
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized ManifestAndWitness (empty): {serialized}");
        let deserialized: ManifestAndWitness =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
    }

    #[test]
    fn manifest_and_witness_serde_round_trip_with_fragments() {
        let fragment1 = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(1),
            start: LogPosition::from_offset(1),
            limit: LogPosition::from_offset(22),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
            )
            .unwrap(),
        };
        let fragment2 = Fragment {
            path: "path2".to_string(),
            seq_no: FragmentSeqNo::from_u64(2),
            start: LogPosition::from_offset(22),
            limit: LogPosition::from_offset(42),
            num_bytes: 4100,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "manifest writer 1".to_string(),
            setsum: Setsum::from_hexdigest(
                "307d93deb6b3e91525dc277027bc34958d8f1e74965e4c027820c3596e0f2847",
            )
            .unwrap(),
            collected: Setsum::default(),
            acc_bytes: 8200,
            snapshots: vec![],
            fragments: vec![fragment1, fragment2],
            initial_offset: None,
            initial_seq_no: None,
        };
        let witness = ETag("etag-with-fragments".to_string());
        let original = ManifestAndWitness { manifest, witness };
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized ManifestAndWitness (with fragments): {serialized}");
        let deserialized: ManifestAndWitness =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
    }

    #[test]
    fn manifest_and_witness_serde_round_trip_with_snapshots() {
        let snapshot_setsum = Setsum::from_hexdigest(
            "4eec78e0b5cd15df7b36fd42cdc3aecb1986ffa3655c338201db88f80d855465",
        )
        .unwrap();
        let snapshot_pointer = SnapshotPointer {
            path_to_snapshot: unprefixed_snapshot_path(snapshot_setsum),
            setsum: snapshot_setsum,
            start: LogPosition::from_offset(0),
            limit: LogPosition::from_offset(100),
            depth: 1,
            num_bytes: 5000,
        };
        let fragment = Fragment {
            path: "path1".to_string(),
            seq_no: FragmentSeqNo::from_u64(10),
            start: LogPosition::from_offset(100),
            limit: LogPosition::from_offset(200),
            num_bytes: 3000,
            setsum: Setsum::from_hexdigest(
                "dd901afef0e5d336aaa52a2df7f785c909091fd0aa011980de443a61a889d3e1",
            )
            .unwrap(),
        };
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "snapshot-writer".to_string(),
            setsum: snapshot_setsum + fragment.setsum,
            collected: Setsum::default(),
            acc_bytes: 8000,
            snapshots: vec![snapshot_pointer],
            fragments: vec![fragment],
            initial_offset: None,
            initial_seq_no: None,
        };
        let witness = ETag("snapshot-etag-xyz".to_string());
        let original = ManifestAndWitness { manifest, witness };
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized ManifestAndWitness (with snapshots): {serialized}");
        let deserialized: ManifestAndWitness =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
    }

    #[test]
    fn manifest_and_witness_serde_round_trip_with_initial_offset() {
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "bootstrap".to_string(),
            setsum: Setsum::default(),
            collected: Setsum::default(),
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(LogPosition::from_offset(1000)),
            initial_seq_no: Some(FragmentSeqNo::from_u64(100)),
        };
        let witness = ETag("initial-offset-etag".to_string());
        let original = ManifestAndWitness { manifest, witness };
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized ManifestAndWitness (with initial_offset): {serialized}");
        let deserialized: ManifestAndWitness =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
        assert_eq!(
            deserialized.manifest.initial_offset,
            Some(LogPosition::from_offset(1000))
        );
        assert_eq!(
            deserialized.manifest.initial_seq_no,
            Some(FragmentSeqNo::from_u64(100))
        );
    }

    #[test]
    fn manifest_and_witness_serde_round_trip_with_collected() {
        let collected_setsum = Setsum::from_hexdigest(
            "1111111111111111111111111111111111111111111111111111111111111111",
        )
        .unwrap();
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_coverage: crate::ReceiptCoverage::Clean,
            receipt_archive: None,
            writer: "gc-writer".to_string(),
            setsum: Setsum::default(),
            collected: collected_setsum,
            acc_bytes: 0,
            snapshots: vec![],
            fragments: vec![],
            initial_offset: None,
            initial_seq_no: None,
        };
        let witness = ETag("collected-etag".to_string());
        let original = ManifestAndWitness { manifest, witness };
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized ManifestAndWitness (with collected): {serialized}");
        let deserialized: ManifestAndWitness =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
        assert_eq!(deserialized.manifest.collected, collected_setsum);
    }
}

#[test]
fn rejects_multibyte_digests_without_slicing_inside_a_character() {
    let digest = format!("0é{}", "0".repeat(61));
    assert_eq!(digest.len(), 64);
    assert!(snapshot_setsum(&format!("snapshot/SNAPSHOT.{digest}")).is_err());
    let mut m = serde_json::to_value(Manifest::new_empty("test")).unwrap();
    m["setsum"] = serde_json::Value::String(digest);
    assert!(serde_json::from_value::<Manifest>(m).is_err());
}
