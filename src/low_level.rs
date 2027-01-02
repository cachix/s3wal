//! Storage components for custom backends, imports, and diagnostics.
//!
//! Start with [crate::open] or [crate::open_reader] for application code.
//! Use [crate::Writer::into_low_level] or [crate::Reader::into_low_level] to
//! continue with the same handle when you need direct fragment access.

use crate::{
    deserialize_setsum, serialize_setsum, Error, ExponentialBackoff, LogPosition, Profile,
};
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;
use std::sync::Arc;

pub use crate::copy::copy;
pub use crate::destroy::destroy;
pub use crate::gc::{Garbage, GarbageCollector};
pub use crate::interfaces::s3::{
    create_s3_factories, upload_fragment, ManifestManager, ManifestReader,
    S3FragmentManagerFactory, S3FragmentPuller, S3FragmentUploader, S3ManifestManagerFactory,
};
pub use crate::interfaces::{
    s3, AppendWork, BatchManager, FragmentConsumer, FragmentManagerFactory, FragmentPin,
    FragmentPointer, FragmentPublisher, FragmentUploader, ManifestConsumer, ManifestManagerFactory,
    ManifestPublisher, ManifestWitness, UploadResult,
};
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use crate::interfaces::{
    FaultInjectingFragmentManagerFactory, FaultInjectingFragmentUploader, FragmentUploadFault,
    FragmentUploadFaultInjector, MaybeFaultInjectingFragmentPublisher, FRAGMENT_UPLOAD_FAULT_LABEL,
};
pub use crate::manifest::{
    unprefixed_snapshot_path, Manifest, ManifestAndWitness, ManifestBounds,
    ManifestBoundsAndWitness, ManifestRefresh, Snapshot, SnapshotPointer,
};
pub use crate::reader::{scan_from_manifest, Limits, LogReader};
pub use crate::snapshot_cache::SnapshotCache;
pub use crate::storage::{ETag, Storage, StorageError};
pub use crate::writer::{
    cleanup_receipt_archive, compact_receipts, compact_receipts_with_options, LogWriter, MarkDirty,
};
pub use setsum::Setsum;

/// Conditional object I/O and storage request options.
pub mod storage {
    pub use crate::storage::*;
}

/// A writer using the built-in S3-compatible factories.
pub type S3LogWriter = LogWriter<S3FragmentManagerFactory, S3ManifestManagerFactory>;

///////////////////////////////////// SnapshotPointerOrFragment ////////////////////////////////////

#[derive(Clone, Debug)]
pub enum SnapshotPointerOrFragmentIdentifier {
    SnapshotPointer(SnapshotPointer),
    FragmentIdentifier(FragmentIdentifier),
    Stringy(String),
}

impl From<SnapshotPointer> for SnapshotPointerOrFragmentIdentifier {
    fn from(inner: SnapshotPointer) -> Self {
        Self::SnapshotPointer(inner)
    }
}

impl From<FragmentIdentifier> for SnapshotPointerOrFragmentIdentifier {
    fn from(inner: FragmentIdentifier) -> Self {
        Self::FragmentIdentifier(inner)
    }
}

impl std::fmt::Display for SnapshotPointerOrFragmentIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::SnapshotPointer(ptr) => write!(f, "Snapshot({:?})", ptr.path_to_snapshot),
            Self::FragmentIdentifier(ident) => write!(f, "Fragment({ident})"),
            Self::Stringy(s) => write!(f, "Stringy({s})"),
        }
    }
}

/////////////////////////////////////////// ScrubSuccess ///////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScrubSuccess {
    pub calculated_setsum: Setsum,
    pub bytes_read: u64,
    pub short_read: bool,
}

//////////////////////////////////////////// ScrubError ////////////////////////////////////////////

#[derive(Clone, Debug, thiserror::Error)]
pub enum ScrubError {
    #[error("CorruptManifest: {what}")]
    CorruptManifest { manifest: String, what: String },
    #[error("CorruptFragment: {seq_no} {what}")]
    CorruptFragment {
        manifest: String,
        seq_no: FragmentIdentifier,
        what: String,
    },
    #[error("MismatchedPath: {reference:?} expected {:?} got {:?}", reference.path, empirical.path)]
    MismatchedPath {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MismatchedSeqNo: {reference:?} expected {:?} got {:?}", reference.seq_no, empirical.seq_no)]
    MismatchedSeqNo {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MismatchedNumBytes: {reference:?} expected {:?} got {:?}", reference.num_bytes, empirical.num_bytes)]
    MismatchedNumBytes {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MismatchedStart: {reference:?} expected {:?} got {:?}", reference.start, empirical.start)]
    MismatchedStart {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MismatchedLimit: {reference:?} expected {:?} got {:?}", reference.limit, empirical.limit)]
    MismatchedLimit {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MismatchedSnapshotSetsum: {reference:?} expected {} got {}", reference.setsum.hexdigest(), empirical.setsum.hexdigest())]
    MismatchedSnapshotSetsum {
        reference: SnapshotPointer,
        empirical: Snapshot,
    },
    #[error("MismatchedFragmentSetsum: {reference:?} expected {} got {}", reference.setsum.hexdigest(), empirical.setsum.hexdigest())]
    MismatchedFragmentSetsum {
        reference: Fragment,
        empirical: Fragment,
    },
    #[error("MissingFragment: {reference:?}")]
    MissingFragment { reference: Fragment },
    #[error("MissingFragmentBySetsumPath: {setsum:?} {path:?}")]
    MissingFragmentBySetsumPath { setsum: Setsum, path: String },
    #[error("MissingSnapshotBySetsumPath: {setsum:?} {path:?}")]
    MissingSnapshotBySetsumPath { setsum: Setsum, path: String },
    #[error("MissingSnapshot: {reference:?}")]
    MissingSnapshot { reference: SnapshotPointer },
    #[error("Garbage: expected: {0}")]
    CorruptGarbage(String),
    #[error("Corrupt snapshot replace")]
    CorruptSnapshotDrop { lhs: Setsum, rhs: Setsum },
    #[error("Corrupt snapshot replace")]
    CorruptSnapshotReplace {
        old_snapshot_setsum: Setsum,
        new_snapshot_setsum: Setsum,
        dropped: Setsum,
    },
    #[error("Internal error within scrubbing: {0}")]
    Internal(String),
    #[error("OverallMismatch: {manifest:?} {observed:?}")]
    OverallMismatch {
        manifest: ScrubSuccess,
        observed: ScrubSuccess,
    },
    #[error("The given snapshot rolls up to nothing with garbage")]
    ReplaceDroppedEverything { snapshot: SnapshotPointer },
    #[error("NonContiguousFragments: expected {expected} got {got}")]
    NonContiguousFragments {
        expected: FragmentSeqNo,
        got: FragmentSeqNo,
    },
}

////////////////////////////////////////// SnapshotOptions /////////////////////////////////////////

/// SnapshotOptions control the size of snapshots and manifests.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct SnapshotOptions {
    /// Group this many consecutive pointers of the same depth into a parent.
    pub snapshot_rollover_threshold: usize,
    /// Group this many direct fragments into a leaf, leaving a nonempty tail.
    pub fragment_rollover_threshold: usize,
}

impl Default for SnapshotOptions {
    fn default() -> Self {
        // About 6 KiB per full level in the binary root. Smaller groups
        // lower write traffic but increase cold scan and snapshot requests.
        Self {
            snapshot_rollover_threshold: 128,
            fragment_rollover_threshold: 128,
        }
    }
}

////////////////////////////////////////// ThrottleOptions /////////////////////////////////////////

/// ThrottleOptions control admission to S3 and batch size/interval.
///
/// These are per logical grouping in S3 (which maps to a prefix), so they can be set differently
/// for different prefixes.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct ThrottleOptions {
    /// Target maximum fragment payload in bytes. Defaults to 64 MB.
    #[serde(default = "ThrottleOptions::default_batch_size_bytes")]
    pub batch_size_bytes: usize,
    /// Minimum interval between fragment starts in microseconds. Defaults to 500.
    /// The throughput limit also applies. The first write can start immediately.
    #[serde(default = "ThrottleOptions::default_batch_interval_us")]
    pub batch_interval_us: usize,
    /// The maximum number of operations per second to allow.  Defaults to 2_000.
    #[serde(default = "ThrottleOptions::default_throughput")]
    pub throughput: usize,
    /// Operations per second reserved for retries. Must be positive. Defaults to 1,500.
    #[serde(default = "ThrottleOptions::default_headroom")]
    pub headroom: NonZeroUsize,
}

impl ThrottleOptions {
    fn default_batch_size_bytes() -> usize {
        64_000_000
    }

    fn default_batch_interval_us() -> usize {
        500
    }

    fn default_throughput() -> usize {
        2_000
    }

    fn default_headroom() -> NonZeroUsize {
        NonZeroUsize::new(1_500).unwrap()
    }
}

impl Default for ThrottleOptions {
    fn default() -> Self {
        Self {
            batch_size_bytes: Self::default_batch_size_bytes(),
            batch_interval_us: Self::default_batch_interval_us(),
            throughput: Self::default_throughput(),
            headroom: Self::default_headroom(),
        }
    }
}

impl From<ThrottleOptions> for ExponentialBackoff {
    fn from(options: ThrottleOptions) -> Self {
        ExponentialBackoff::new(options.throughput as f64, options.headroom.get() as f64)
    }
}

/// The outcome of an append whose storage work encountered log contention.
///
/// This describes what s3wal knows about the append itself. Callers that use
/// application-level compare-and-swap records may still need to inspect the
/// stable log before reporting success for [`Self::Durable`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppendContention {
    /// Publication was confirmed from the manifest or through recovery.
    /// Later fragments may still need recovery. Do not resubmit the append.
    Durable,
    /// The append may be retried without first resolving an ambiguous write.
    Retryable,
    /// s3wal cannot determine whether the append became durable.
    Indeterminate,
}

/// A typed append result that keeps contention out of the generic error path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use = "check whether the append committed or encountered contention"]
pub enum AppendOutcome {
    /// The append was published at this log position.
    Committed(LogPosition),
    /// The append encountered contention with the described durability state.
    Contended(AppendContention),
}

///////////////////////////////////// GarbageCollectionOptions /////////////////////////////////////

/// GarbageCollectionOptions control the behavior of garbage collection.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct GarbageCollectionOptions {
    /// Delete retry backoff uses only throughput and headroom.
    /// Batch size and interval apply to fragment writes only.
    #[serde(default)]
    pub throttle: ThrottleOptions,
}

/// A synchronous predicate that can inspect earlier enqueued append metadata before admitting an
/// append.
///
/// The predicate runs while the batch manager holds its admission state lock.  It receives only
/// metadata for earlier enqueued work, not the candidate append, and should not perform storage or
/// other blocking I/O.
pub type AdmissionPredicate = Arc<dyn Fn(&[Vec<Arc<[u8]>>]) -> bool + Send + Sync + 'static>;

/// Optional controls that travel with one append request.
#[derive(Clone)]
pub struct AppendOptions {
    /// Opaque metadata exposed to later admission predicates.
    pub admission_metadata: Vec<Arc<[u8]>>,
    /// Optional admission predicate evaluated before the append is admitted to the batch.
    pub admission_predicate: Option<AdmissionPredicate>,
    /// Optional requirement for the fragment start position selected for this append.
    pub required_fragment_start: Option<LogPosition>,
}

impl AppendOptions {
    /// Create append options with admission metadata and no predicate or fragment-start
    /// requirement.
    pub fn new(admission_metadata: Vec<Arc<[u8]>>) -> Self {
        Self {
            admission_metadata,
            admission_predicate: None,
            required_fragment_start: None,
        }
    }

    /// Create append options with a single admission metadata item.
    pub fn from_single_admission_metadata(admission_metadata: impl Into<Arc<[u8]>>) -> Self {
        Self::new(vec![admission_metadata.into()])
    }

    /// Attach an admission predicate.
    pub fn with_admission_predicate(mut self, admission_predicate: AdmissionPredicate) -> Self {
        self.admission_predicate = Some(admission_predicate);
        self
    }

    /// Attach a required fragment start.
    pub fn with_required_fragment_start(mut self, required_fragment_start: LogPosition) -> Self {
        self.required_fragment_start = Some(required_fragment_start);
        self
    }
}

impl Default for AppendOptions {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl std::fmt::Debug for AppendOptions {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("AppendOptions")
            .field("admission_metadata_count", &self.admission_metadata.len())
            .field(
                "has_admission_predicate",
                &self.admission_predicate.is_some(),
            )
            .field("required_fragment_start", &self.required_fragment_start)
            .finish()
    }
}

/// Options for the low-level writer and factory APIs. Use `profile.into()`
/// to construct these from a [Profile].
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogWriterOptions {
    /// The scheduling policy for appends.
    pub profile: Profile,
    #[serde(skip)]
    pub(crate) throttle_fragment: ThrottleOptions,
    #[serde(skip)]
    pub(crate) throttle_manifest: ThrottleOptions,
    #[serde(skip)]
    pub(crate) snapshot_manifest: SnapshotOptions,
    #[serde(skip)]
    pub(crate) refresh_before_recovery: bool,
    #[serde(skip)]
    pub(crate) yield_after_fragments: Option<usize>,
}

impl From<Profile> for LogWriterOptions {
    fn from(profile: Profile) -> Self {
        Self {
            profile,
            ..Self::default()
        }
    }
}

impl LogWriterOptions {
    pub(crate) fn burst_size(&self) -> usize {
        self.yield_after_fragments.unwrap_or(match self.profile {
            Profile::MultiWriter => 4,
            Profile::Latency | Profile::Throughput => 0,
        })
    }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
impl LogWriterOptions {
    pub fn test_snapshots(mut self, options: SnapshotOptions) -> Self {
        self.snapshot_manifest = options;
        self
    }

    pub fn test_snapshot_options(&self) -> SnapshotOptions {
        self.snapshot_manifest
    }

    pub fn test_refresh(&mut self, enabled: bool) {
        self.refresh_before_recovery = enabled;
    }

    pub fn test_yield_after(&mut self, burst: usize) {
        self.yield_after_fragments = Some(burst);
    }

    pub fn test_fragment_throttle(&mut self) -> &mut ThrottleOptions {
        &mut self.throttle_fragment
    }
}

///////////////////////////////////////// LogReaderOptions /////////////////////////////////////////

/// Options for one log reader.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct LogReaderOptions {
    /// Retry settings for manifest and snapshot reads.
    #[serde(default)]
    pub throttle: ThrottleOptions,
}

/////////////////////////////////////////// FragmentSeqNo //////////////////////////////////////////

/// A FragmentSeqNo is a form of strongly-typed identifier for sequence numbers that identify
/// fragments.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub struct FragmentSeqNo(u64);

impl PartialOrd for FragmentSeqNo {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FragmentSeqNo {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl FragmentSeqNo {
    /// The first fragment sequence number.
    pub const BEGIN: FragmentSeqNo = FragmentSeqNo(1);

    /// The zero fragment sequence number (before any fragments).
    pub const ZERO: FragmentSeqNo = FragmentSeqNo(0);

    /// Creates a new FragmentSeqNo from a u64.
    pub fn from_u64(value: u64) -> Self {
        FragmentSeqNo(value)
    }

    /// Returns the inner u64 value.
    pub fn as_u64(&self) -> u64 {
        self.0
    }

    /// Returns the successor of this FragmentSeqNo, or None if this is the maximum.
    pub fn successor(&self) -> Option<Self> {
        if self.0 == u64::MAX {
            None
        } else {
            Some(FragmentSeqNo(self.0 + 1))
        }
    }

    /// Round down to the nearest multiple of 4k.
    pub fn bucket(&self) -> u64 {
        (self.0 / 4_096) * 4_096
    }
}

impl std::fmt::Display for FragmentSeqNo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Fragments are identified by their sequence number within a log.
pub type FragmentIdentifier = FragmentSeqNo;

///////////////////////////////////////////// Fragment /////////////////////////////////////////////

/// A Fragment is an immutable piece of the log containing adjacent writes.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Fragment {
    pub path: String,
    pub seq_no: FragmentIdentifier,
    pub start: LogPosition,
    pub limit: LogPosition,
    pub num_bytes: u64,
    #[serde(
        deserialize_with = "deserialize_setsum",
        serialize_with = "serialize_setsum"
    )]
    pub setsum: Setsum,
}

impl Fragment {
    pub fn possibly_contains_position(&self, position: LogPosition) -> bool {
        LogPosition::contains_offset(self.start, self.limit, position.offset)
    }

    // A collected key can be recreated at the same offset with a valid CRC.
    // Both replay and receipt recovery must verify the published metadata.
    pub(crate) fn verify_contents(
        &self,
        setsum: Setsum,
        record_count: usize,
        num_bytes: u64,
    ) -> Result<(), Error> {
        if num_bytes != self.num_bytes
            || self.start.offset().checked_add(record_count as u64) != Some(self.limit.offset())
        {
            return Err(Error::CorruptFragment(format!(
                "fragment {} does not match manifest size or range",
                self.path
            )));
        }
        if setsum != self.setsum {
            return Err(Error::CorruptFragment(format!(
                "fragment {} does not match the manifest setsum",
                self.path
            )));
        }
        Ok(())
    }
}

////////////////////////////////////////// Fragment Paths //////////////////////////////////////////

pub(crate) const FRAGMENT_PREFIX_WITH_TRAILING_SLASH: &str = "log/";

pub fn prefixed_fragment_path(prefix: &str, fragment_id: FragmentIdentifier) -> String {
    format!("{prefix}/{}", unprefixed_fragment_path(fragment_id))
}

pub fn unprefixed_fragment_path(seq_no: FragmentSeqNo) -> String {
    format!(
        "{}Bucket={:016x}/FragmentSeqNo={:016x}.s3wal",
        FRAGMENT_PREFIX_WITH_TRAILING_SLASH,
        seq_no.bucket(),
        seq_no.as_u64(),
    )
}

pub fn parse_fragment_path(path: &str) -> Option<FragmentSeqNo> {
    let (_, basename) = path.rsplit_once('/')?;
    let number = basename
        .strip_suffix(".s3wal")?
        .strip_prefix("FragmentSeqNo=")?;
    u64::from_str_radix(number, 16)
        .ok()
        .map(FragmentSeqNo::from_u64)
}

pub fn fragment_path(prefix: &str, path: &str) -> String {
    format!("{prefix}/{path}")
}
