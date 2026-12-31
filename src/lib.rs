#![recursion_limit = "256"]
#![doc = include_str!("../README.md")]

use std::num::NonZeroUsize;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

// Re-export Setsum publicly for downstream crates
pub use setsum::Setsum;

mod backoff;
mod copy;
mod cursors;
mod destroy;
mod fragment;
mod gc;
#[doc(hidden)]
pub mod interfaces;
mod manifest;
mod metrics;
mod reader;
mod replay;
mod snapshot_cache;
pub mod storage;
mod writer;

pub use backoff::ExponentialBackoff;
pub use copy::copy;
pub use cursors::{Cursor, CursorName, CursorStore, CursorWitness, INTRINSIC_CURSOR};
pub use destroy::destroy;
pub use gc::{Garbage, GarbageCollector, PreparedGarbage};
#[doc(hidden)]
pub use interfaces::s3::{
    create_s3_factories, upload_fragment, ManifestManager, ManifestReader,
    S3FragmentManagerFactory, S3FragmentPuller, S3FragmentUploader, S3ManifestManagerFactory,
};
pub use interfaces::FragmentPin;
#[doc(hidden)]
pub use interfaces::{
    AppendWork, BatchManager, FragmentConsumer, FragmentManagerFactory, FragmentPointer,
    FragmentPublisher, FragmentUploader, ManifestConsumer, ManifestManagerFactory,
    ManifestPublisher, ManifestWitness,
};
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use interfaces::{
    FaultInjectingFragmentManagerFactory, FragmentUploadFault, FragmentUploadFaultInjector,
    FRAGMENT_UPLOAD_FAULT_LABEL,
};
pub use manifest::{
    unprefixed_snapshot_path, Manifest, ManifestAndWitness, ManifestBounds,
    ManifestBoundsAndWitness, ManifestRefresh, Snapshot, SnapshotPointer,
};
pub use object_store;
pub use reader::{scan_from_manifest, Limits, LogReader};
pub use replay::{Record, RecordStream};
pub use snapshot_cache::SnapshotCache;
pub use storage::{ETag, Storage, StorageError};
pub use writer::{
    cleanup_receipt_archive, compact_receipts, compact_receipts_with_options, now_micros,
    LogWriter, MarkDirty, ReceiptCompactionOptions,
};

/// A writer backed by one S3-compatible bucket.
pub type S3LogWriter =
    LogWriter<(FragmentSeqNo, LogPosition), S3FragmentManagerFactory, S3ManifestManagerFactory>;

/// Open a read-only handle to an existing log without initializing it or
/// recovering orphan uploads. No write permission is needed for replay.
pub async fn open_reader(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> Result<LogReader, Error> {
    storage::validate_prefix(prefix)?;
    let reader = LogReader::open_classic(
        Default::default(),
        Arc::new(Storage::new(store)),
        prefix.to_owned(),
    )
    .await?;
    reader.manifest().await?.ok_or(Error::UninitializedLog)?;
    Ok(reader)
}

/// Open or create a log with the default profile and a generated writer ID.
pub async fn open(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
) -> Result<S3LogWriter, Error> {
    open_or_initialize(store, prefix, &uuid::Uuid::new_v4().to_string()).await
}

/// Open a log, creating it if the manifest does not exist.
///
/// Use a distinct prefix for each log. The store must support conditional
/// create and update by ETag. Uses [Profile::Latency]. To choose another
/// profile, use [open_with_profile].
pub async fn open_or_initialize(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    writer: &str,
) -> Result<S3LogWriter, Error> {
    open_with_profile(store, prefix, writer, Profile::Latency).await
}

/// Open or initialize a log with a writer profile. MultiWriter refreshes the
/// manifest before claiming new keys. All profiles use the same storage
/// format and durability checks.
pub async fn open_with_profile(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    writer: &str,
    profile: Profile,
) -> Result<S3LogWriter, Error> {
    let options = LogWriterOptions::from(profile);
    let (fragments, manifests) = create_s3_factories(
        options.clone(),
        LogReaderOptions::default(),
        Arc::new(Storage::new(store)),
        prefix.to_owned(),
        writer.to_owned(),
        Arc::new(()),
        Arc::new(()),
    );
    LogWriter::open_or_initialize(options, writer, fragments, manifests, None).await
}

/////////////////////////////////////////////// Error //////////////////////////////////////////////

/// Error captures the different error conditions that can occur when interacting with the log.
#[derive(Clone, Debug, Default, thiserror::Error)]
pub enum Error {
    #[default]
    #[error("success")]
    Success,
    #[error("invalid log prefix {0:?}, expected a nonempty relative object path without a trailing slash")]
    InvalidPrefix(String),
    #[error("uninitialized log")]
    UninitializedLog,
    #[error("already initialized log")]
    AlreadyInitialized,
    #[error("log initialization is incomplete")]
    InitializationIncomplete,
    #[error("fragment and manifest destinations must use the same store and prefix")]
    MismatchedLogTarget,
    #[error("scanned region is garbage collected")]
    GarbageCollected,
    /// The fragment was stored. Check the manifest before resubmitting.
    #[error("fragment stored but publication unconfirmed")]
    PublicationPending(Arc<Fragment>),
    /// An append returning this error has confirmed publication.
    #[error("log contention, but your data is durable")]
    LogContentionDurable,
    #[error("log contention, and your operation may be retried")]
    LogContentionRetry,
    #[error("log contention, and your data may or may not be durable")]
    LogContentionFailure,
    #[error("an idempotency key cannot be empty")]
    EmptyIdempotencyKey,
    #[error("this idempotency key was already used with different data")]
    IdempotencyConflict,
    #[error("garbage collection removed the evidence for a pending append")]
    IdempotencyExpired,
    #[error("invalid idempotency receipt or missing ETag")]
    InvalidReceipt,
    #[error("the log is full")]
    LogFull,
    #[error("the log is closed")]
    LogClosed,
    #[error("an empty batch was passed to append")]
    EmptyBatch,
    #[error("append rejected by admission predicate")]
    AdmissionRejected,
    #[error("perform exponential backoff and retry")]
    Backoff,
    #[error("an internal, otherwise unclassifiable error ({file}:{line})")]
    Internal { file: String, line: u32 },
    #[error("could not find FSN in path: {0}")]
    MissingFragmentSequenceNumber(String),
    #[error("corrupt manifest: {0}")]
    CorruptManifest(String),
    #[error("corrupt fragment: {0}")]
    CorruptFragment(String),
    #[error("corrupt cursor: {0}")]
    CorruptCursor(String),
    #[error("corrupt garbage: {0}")]
    CorruptGarbage(String),
    #[error("missing cursor: {0}")]
    NoSuchCursor(String),
    #[error("garbage collection: {0}")]
    GarbageCollection(String),
    #[error("garbage collection precondition failed: manifest missing this: {0}")]
    GarbageCollectionPrecondition(SnapshotPointerOrFragmentIdentifier),
    #[error("scrub error: {0}")]
    ScrubError(#[from] Box<ScrubError>),
    #[error("storage error: {0}")]
    StorageError(#[from] Arc<crate::storage::StorageError>),
    #[error("overflow error: {0}")]
    Overflow(String),
    #[error("fragment upload unavailable")]
    UploadUnavailable,
}

/// Recommended handling of an append error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryAdvice {
    /// Back off, then retry. Always preserve any idempotency keys and bytes.
    Retry,
    /// Publication was confirmed. Never resubmit an ordinary append.
    Durable,
    /// Check the log first, or retry with the exact same keys and bytes.
    Reconcile,
    /// Stop automatic retries and inspect the error.
    Stop,
}

impl Error {
    /// Classify an append failure. An independently keyed batch can make
    /// partial progress even when the error requires operator attention.
    pub fn retry_advice(&self) -> RetryAdvice {
        match self {
            Self::LogContentionRetry | Self::Backoff => RetryAdvice::Retry,
            Self::LogContentionDurable => RetryAdvice::Durable,
            Self::PublicationPending(_)
            | Self::LogContentionFailure
            | Self::StorageError(_)
            | Self::Internal { .. } => RetryAdvice::Reconcile,
            _ => RetryAdvice::Stop,
        }
    }

    /// Create an internal error with file and line information.
    pub fn internal(file: impl Into<String>, line: impl Into<u32>) -> Self {
        let file = file.into();
        let line = line.into();
        Self::Internal { file, line }
    }
}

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

//////////////////////////////////////////// LogPosition ///////////////////////////////////////////

/// A log position is a pair of an offset and a timestamp.  Every record has a unique log position.
/// A LogPosition only implements equality, which checks both offset and timestamp_us.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    serde::Deserialize,
    serde::Serialize,
)]
pub struct LogPosition {
    /// The offset field of a LogPosition is a strictly increasing timestamp.  It has no gaps and
    /// spans [0, u64::MAX).
    offset: u64,
}

impl LogPosition {
    pub const MAX: LogPosition = LogPosition { offset: u64::MAX };
    pub const MIN: LogPosition = LogPosition { offset: u64::MIN };

    /// Create a position from a persisted checkpoint offset.
    pub fn from_offset(offset: u64) -> Self {
        LogPosition { offset }
    }

    /// The offset of the LogPosition.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// True iff this contains offset.
    pub fn contains_offset(start: LogPosition, end: LogPosition, offset: u64) -> bool {
        start.offset <= offset && offset < end.offset
    }
}

impl std::ops::Add<u64> for LogPosition {
    type Output = LogPosition;

    fn add(self, rhs: u64) -> Self::Output {
        LogPosition {
            offset: self.offset.wrapping_add(rhs),
        }
    }
}

impl std::ops::Add<usize> for LogPosition {
    type Output = LogPosition;

    fn add(self, rhs: usize) -> Self::Output {
        LogPosition {
            offset: self.offset.wrapping_add(rhs as u64),
        }
    }
}

impl std::ops::Sub<u64> for LogPosition {
    type Output = LogPosition;

    fn sub(self, rhs: u64) -> Self::Output {
        LogPosition {
            offset: self.offset.wrapping_sub(rhs),
        }
    }
}

impl std::ops::Sub<LogPosition> for LogPosition {
    type Output = u64;

    fn sub(self, rhs: LogPosition) -> Self::Output {
        self.offset - rhs.offset
    }
}

impl std::ops::AddAssign<usize> for LogPosition {
    fn add_assign(&mut self, rhs: usize) {
        *self = *self + rhs;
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

////////////////////////////////////////// SnapshotOptions /////////////////////////////////////////

/// SnapshotOptions control the size of snapshots and manifests.
#[derive(Copy, Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct SnapshotOptions {
    /// The maximum number of outbound snapshot pointers to embed in a snapshot or manifest.
    #[serde(default = "SnapshotOptions::default_snapshot_rollover_threshold")]
    pub snapshot_rollover_threshold: usize,
    /// The maximum number of fragment pointers to embed in a snapshot or manifest.
    #[serde(default = "SnapshotOptions::default_fragment_rollover_threshold")]
    pub fragment_rollover_threshold: usize,
}

impl SnapshotOptions {
    /// Corresponds to [SnapshotOptions::snapshot_rollover_threshold], or the number of snapshot
    /// pointers to embed in a snapshot or manifest.
    fn default_snapshot_rollover_threshold() -> usize {
        (1 << 18) / SnapshotPointer::JSON_SIZE_ESTIMATE
    }

    /// Corresponds to [SnapshotOptions::fragment_rollover_threshold], or the number of fragment
    /// pointers to embed in a snapshot or manifest.
    fn default_fragment_rollover_threshold() -> usize {
        (1 << 19) / Fragment::JSON_SIZE_ESTIMATE
    }
}

impl Default for SnapshotOptions {
    fn default() -> Self {
        SnapshotOptions {
            snapshot_rollover_threshold: Self::default_snapshot_rollover_threshold(),
            fragment_rollover_threshold: Self::default_fragment_rollover_threshold(),
        }
    }
}

////////////////////////////////////////// AppendOptions ///////////////////////////////////////////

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
pub enum AppendOutcome {
    /// The append was published at this log position.
    Committed(LogPosition),
    /// The append encountered contention with the described durability state.
    Contended(AppendContention),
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

///////////////////////////////////////// LogWriterOptions /////////////////////////////////////////

/// How a writer schedules appends. Choose independently for each writer.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    /// Start writing immediately when the writer is available.
    #[default]
    Latency,
    /// Batch concurrent appenders. After a successful write, briefly wait
    /// for returning producers when multiple append calls were active.
    Throughput,
    /// Periodically let competing writers catch up after a burst of writes.
    /// Refresh the manifest before claiming an idempotency key. After a
    /// keyed slot conflict, briefly wait and check for publication before
    /// attempting recovery. Under contention, use short-lived advisory tickets.
    MultiWriter,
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
    fn burst_size(&self) -> usize {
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

//////////////////////////////////////// CursorStoreOptions ////////////////////////////////////////

/// CursorStoreOptions control the behavior of the cursor store.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CursorStoreOptions {
    /// Concurrent cursor reads and writes per store. Defaults to 10 and
    /// is capped at [`tokio::sync::Semaphore::MAX_PERMITS`].
    #[serde(default = "CursorStoreOptions::default_concurrency")]
    pub concurrency: NonZeroUsize,
}

impl CursorStoreOptions {
    /// Default concurrency for cursor store operations.
    fn default_concurrency() -> NonZeroUsize {
        NonZeroUsize::new(10).unwrap()
    }
}

impl Default for CursorStoreOptions {
    fn default() -> Self {
        Self {
            concurrency: Self::default_concurrency(),
        }
    }
}

///////////////////////////////////// GarbageCollectionOptions /////////////////////////////////////

/// GarbageCollectionOptions control the behavior of garbage collection.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct GarbageCollectionOptions {
    /// Default throttling options for deletes.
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
    /// An estimate on the number of bytes required to serialize this object as JSON.
    pub const JSON_SIZE_ESTIMATE: usize = 256;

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

/////////////////////////////////////////////// util ///////////////////////////////////////////////

// The setsum parser indexes pairs of bytes. Reject multibyte input
// before passing it a string that may not have those UTF-8 boundaries.
fn parse_setsum(s: &str) -> Option<Setsum> {
    if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Setsum::from_hexdigest(s)
}

fn deserialize_setsum<'de, D>(deserializer: D) -> Result<Setsum, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse_setsum(&s).ok_or_else(|| serde::de::Error::custom(format!("invalid setsum: {}", s)))
}

fn serialize_setsum<S>(setsum: &Setsum, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    let s = setsum.hexdigest();
    s.serialize(serializer)
}

////////////////////////////////////////// Fragment Paths //////////////////////////////////////////

const FRAGMENT_PREFIX_WITH_TRAILING_SLASH: &str = "log/";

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

////////////////////////////////////////// LogWriterTrait //////////////////////////////////////////

/// Trait that provides a type-erased interface to LogWriter.
#[async_trait::async_trait]
pub trait LogWriterTrait: std::fmt::Debug + Send + Sync + 'static {
    /// Keep the next fragment open while an append is prepared.  Waits for the active fragment
    /// to publish and for the reservation to fit in the open generation.
    ///
    /// # Errors
    ///
    /// Returns an error when the writer cannot open or is shutting down.
    async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error>;

    /// Append a single message with options and preserve typed contention semantics.
    async fn append_with_options_outcome(
        &self,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> Result<AppendOutcome, Error> {
        classify_append_result(self.append_with_options(message, options).await)
    }

    /// Append a single message to the log.
    async fn append(&self, message: Vec<u8>) -> Result<LogPosition, Error> {
        self.append_with_options(message, None).await
    }

    /// Append a single message to the log with options.
    async fn append_with_options(
        &self,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> Result<LogPosition, Error>;

    /// Append multiple messages to the log atomically.
    async fn append_many(&self, messages: Vec<Vec<u8>>) -> Result<LogPosition, Error> {
        self.append_many_with_options(messages, None, None).await
    }

    /// Append multiple messages atomically, optionally to a pinned fragment generation.
    ///
    /// # Errors
    ///
    /// Returns an error when the append is invalid, rejected, throttled, or cannot be made
    /// durable.
    async fn append_many_with_options(
        &self,
        messages: Vec<Vec<u8>>,
        options: Option<AppendOptions>,
        pin: Option<FragmentPin>,
    ) -> Result<LogPosition, Error>;

    /// Returns a possibly-stale copy of the manifest with a witness for verification.
    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error>;

    /// Returns a reader for this log writer.
    async fn reader(&self, options: LogReaderOptions) -> Result<Arc<dyn LogReaderTrait>, Error>;

    /// Perform phase 1 of garbage collection: compute garbage.
    ///
    /// Returns the saved plan for phase two, or None if nothing can be retired.
    async fn garbage_collect_phase1_compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<Option<PreparedGarbage>, Error>;

    /// Perform phase 2 of garbage collection: update the manifest.
    async fn garbage_collect_phase2_update_manifest(
        &self,
        options: &GarbageCollectionOptions,
        prepared: &PreparedGarbage,
    ) -> Result<(), Error>;

    /// Perform phase 3 of garbage collection: delete garbage files.
    ///
    async fn garbage_collect_phase3_delete_garbage(
        &self,
        options: &GarbageCollectionOptions,
    ) -> Result<(), Error>;

    /// Perform all three phases of garbage collection in sequence.
    async fn garbage_collect(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<(), Error>;
}

fn classify_append_result(result: Result<LogPosition, Error>) -> Result<AppendOutcome, Error> {
    match result {
        Ok(position) => Ok(AppendOutcome::Committed(position)),
        Err(Error::LogContentionDurable) => Ok(AppendOutcome::Contended(AppendContention::Durable)),
        Err(Error::LogContentionRetry) => Ok(AppendOutcome::Contended(AppendContention::Retryable)),
        Err(Error::LogContentionFailure) => {
            Ok(AppendOutcome::Contended(AppendContention::Indeterminate))
        }
        Err(error) => Err(error),
    }
}

#[async_trait::async_trait]
impl<
        P: interfaces::FragmentPointer,
        FP: interfaces::FragmentManagerFactory<FragmentPointer = P> + Send + Sync + 'static,
        MP: interfaces::ManifestManagerFactory<FragmentPointer = P> + Send + Sync + 'static,
    > LogWriterTrait for LogWriter<P, FP, MP>
where
    FP::Consumer: 'static,
    MP::Consumer: 'static,
{
    async fn append_with_options(
        &self,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> Result<LogPosition, Error> {
        LogWriter::append_with_options(self, message, options).await
    }

    async fn append_many_with_options(
        &self,
        messages: Vec<Vec<u8>>,
        options: Option<AppendOptions>,
        pin: Option<FragmentPin>,
    ) -> Result<LogPosition, Error> {
        LogWriter::append_many_with_options(self, messages, options, pin).await
    }

    async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error> {
        LogWriter::acquire_fragment_pin(self, reserved_bytes).await
    }

    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
        LogWriter::manifest_and_witness(self).await
    }

    async fn reader(&self, options: LogReaderOptions) -> Result<Arc<dyn LogReaderTrait>, Error> {
        let reader = LogWriter::reader(self, options).await?;
        Ok(Arc::new(reader))
    }

    async fn garbage_collect_phase1_compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<Option<PreparedGarbage>, Error> {
        LogWriter::garbage_collect_phase1_compute_garbage(self, options, keep_at_least).await
    }

    async fn garbage_collect_phase2_update_manifest(
        &self,
        options: &GarbageCollectionOptions,
        prepared: &PreparedGarbage,
    ) -> Result<(), Error> {
        LogWriter::garbage_collect_phase2_update_manifest(self, options, prepared).await
    }

    async fn garbage_collect_phase3_delete_garbage(
        &self,
        options: &GarbageCollectionOptions,
    ) -> Result<(), Error> {
        LogWriter::garbage_collect_phase3_delete_garbage(self, options).await
    }

    async fn garbage_collect(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<(), Error> {
        LogWriter::garbage_collect(self, options, keep_at_least).await
    }
}

////////////////////////////////////////// LogReaderTrait //////////////////////////////////////////

/// Trait that provides a type-erased interface to LogReader.
#[async_trait::async_trait]
pub trait LogReaderTrait: std::fmt::Debug + Send + Sync + 'static {
    /// Verify that the reader would read the same manifest as the one provided in
    /// manifest_and_witness, but do it in a way that doesn't load the whole manifest.
    async fn verify(&self, manifest_and_witness: &ManifestAndWitness) -> Result<bool, Error>;

    /// Load and return the manifest.
    async fn manifest(&self) -> Result<Option<Manifest>, Error>;

    /// Load and return the manifest with its witness.
    async fn manifest_and_witness(&self) -> Result<Option<ManifestAndWitness>, Error>;

    /// Load and return manifest bounds with their witness.
    async fn manifest_bounds_and_witness(&self) -> Result<Option<ManifestBoundsAndWitness>, Error>;

    /// Return the oldest timestamp in the log.
    async fn oldest_timestamp(&self) -> Result<LogPosition, Error>;

    /// Return the next write timestamp (the position where the next write will be placed).
    async fn next_write_timestamp(&self) -> Result<LogPosition, Error>;

    /// Scan fragments from a given position with limits.
    async fn scan(&self, from: LogPosition, limits: reader::Limits)
        -> Result<Vec<Fragment>, Error>;

    /// Scan fragments from a given position using a backend-specific partial path when available.
    async fn scan_partial(
        &self,
        from: LogPosition,
        limits: reader::Limits,
    ) -> Result<Option<Vec<Fragment>>, Error>;

    /// Scan fragments using a cached manifest.
    ///
    /// This differs from scan in that it takes a loaded manifest.
    async fn scan_with_cache(
        &self,
        manifest: &Manifest,
        from: LogPosition,
        limits: reader::Limits,
        short_read: &mut bool,
    ) -> Result<Vec<Fragment>, Error>;

    /// Read a fragment and return its contents.
    async fn read_records(
        &self,
        fragment: &Fragment,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error>;

    /// Read bytes from the fragment.
    async fn read_bytes(&self, fragment: &Fragment) -> Result<Arc<Vec<u8>>, Error>;

    /// Parse fragment bytes previously returned by read_bytes.
    async fn parse_records(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error>;

    /// Parse fragment bytes previously returned by read_bytes, skipping setsum computation.
    async fn parse_records_fast(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error>;

    /// Scrub the log to verify its integrity.
    async fn scrub(&self, limits: reader::Limits) -> Result<ScrubSuccess, Vec<Error>>;

    /// Load the intrinsic cursor position.
    ///
    /// Returns `Ok(Some(position))` if an intrinsic cursor has been set, or `Ok(None)` if no
    /// intrinsic cursor exists yet.
    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error>;

    /// Update the intrinsic cursor using an init-or-swap pattern.
    ///
    /// When `allow_rollback` is false and the existing cursor is already ahead of `position`, the
    /// update is skipped and `Ok(None)` is returned.  Otherwise returns `Ok(Some(witness))`.
    async fn update_intrinsic_cursor(
        &self,
        position: LogPosition,
        epoch_us: u64,
        writer: &str,
        allow_rollback: bool,
    ) -> Result<Option<CursorWitness>, Error>;
}

#[async_trait::async_trait]
impl<
        P: interfaces::FragmentPointer,
        FC: interfaces::FragmentConsumer,
        MC: interfaces::ManifestConsumer<P>,
    > LogReaderTrait for LogReader<P, FC, MC>
{
    async fn verify(&self, manifest_and_witness: &ManifestAndWitness) -> Result<bool, Error> {
        LogReader::verify(self, manifest_and_witness).await
    }

    async fn manifest(&self) -> Result<Option<Manifest>, Error> {
        LogReader::manifest(self).await
    }

    async fn manifest_and_witness(&self) -> Result<Option<ManifestAndWitness>, Error> {
        LogReader::manifest_and_witness(self).await
    }

    async fn manifest_bounds_and_witness(&self) -> Result<Option<ManifestBoundsAndWitness>, Error> {
        LogReader::manifest_bounds_and_witness(self).await
    }

    async fn oldest_timestamp(&self) -> Result<LogPosition, Error> {
        LogReader::oldest_timestamp(self).await
    }

    async fn next_write_timestamp(&self) -> Result<LogPosition, Error> {
        LogReader::next_write_timestamp(self).await
    }

    async fn scan(
        &self,
        from: LogPosition,
        limits: reader::Limits,
    ) -> Result<Vec<Fragment>, Error> {
        LogReader::scan(self, from, limits).await
    }

    async fn scan_partial(
        &self,
        from: LogPosition,
        limits: reader::Limits,
    ) -> Result<Option<Vec<Fragment>>, Error> {
        LogReader::scan_partial(self, from, limits).await
    }

    async fn scan_with_cache(
        &self,
        manifest: &Manifest,
        from: LogPosition,
        limits: reader::Limits,
        short_read: &mut bool,
    ) -> Result<Vec<Fragment>, Error> {
        LogReader::scan_with_cache(self, manifest, from, limits, short_read).await
    }

    async fn read_records(
        &self,
        fragment: &Fragment,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        LogReader::read_records(self, fragment).await
    }

    async fn read_bytes(&self, fragment: &Fragment) -> Result<Arc<Vec<u8>>, Error> {
        LogReader::read_bytes(self, fragment).await
    }

    async fn parse_records(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        LogReader::parse_records(self, bytes, starting_log_position).await
    }

    async fn parse_records_fast(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        LogReader::parse_records_fast(self, bytes, starting_log_position).await
    }

    async fn scrub(&self, limits: reader::Limits) -> Result<ScrubSuccess, Vec<Error>> {
        LogReader::scrub(self, limits).await
    }

    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
        LogReader::load_intrinsic_cursor(self).await
    }

    async fn update_intrinsic_cursor(
        &self,
        position: LogPosition,
        epoch_us: u64,
        writer: &str,
        allow_rollback: bool,
    ) -> Result<Option<CursorWitness>, Error> {
        LogReader::update_intrinsic_cursor(self, position, epoch_us, writer, allow_rollback).await
    }
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_headroom_must_be_positive() {
        let zero = r#"{"throttle":{"headroom":0}}"#;
        assert!(serde_json::from_str::<LogReaderOptions>(zero).is_err());
        assert!(serde_json::from_str::<GarbageCollectionOptions>(zero).is_err());
        let defaults: ThrottleOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(serde_json::to_value(defaults).unwrap()["headroom"], 1500);
        let positive: ThrottleOptions = serde_json::from_str(r#"{"headroom":1}"#).unwrap();
        assert_eq!(serde_json::to_value(positive).unwrap()["headroom"], 1);
    }

    #[test]
    fn fragment_pacing_defaults_match_deserialized_options() {
        let defaults = LogWriterOptions::default().throttle_fragment;
        assert_eq!(defaults.batch_interval_us, 500);
        assert_eq!(defaults.throughput, 2_000);
        let decoded: ThrottleOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(decoded, defaults);
        let overridden: ThrottleOptions =
            serde_json::from_str(r#"{"batch_interval_us":100000}"#).unwrap();
        assert_eq!(overridden.batch_interval_us, 100_000);
    }

    #[test]
    fn profiles_round_trip_without_tuning_parameters() {
        let defaults: LogWriterOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(defaults, LogWriterOptions::default());
        assert_eq!(defaults.profile, Profile::Latency);
        for (profile, name, burst) in [
            (Profile::Latency, "latency", 0),
            (Profile::Throughput, "throughput", 0),
            (Profile::MultiWriter, "multi_writer", 4),
        ] {
            let options = LogWriterOptions::from(profile);
            let config = serde_json::json!({"profile": name});
            assert_eq!(serde_json::to_value(&options).unwrap(), config);
            let decoded: LogWriterOptions = serde_json::from_value(config).unwrap();
            assert_eq!(decoded, options);
            assert_eq!(decoded.burst_size(), burst);
        }
        assert!(
            serde_json::from_str::<LogWriterOptions>(r#"{"yield_after_fragments":1}"#).is_err()
        );
    }

    #[test]
    fn append_result_preserves_contention_semantics() {
        let position = LogPosition::from_offset(42);
        assert_eq!(
            classify_append_result(Ok(position)).unwrap(),
            AppendOutcome::Committed(position)
        );
        assert_eq!(
            classify_append_result(Err(Error::LogContentionDurable)).unwrap(),
            AppendOutcome::Contended(AppendContention::Durable)
        );
        assert_eq!(
            classify_append_result(Err(Error::LogContentionRetry)).unwrap(),
            AppendOutcome::Contended(AppendContention::Retryable)
        );
        assert_eq!(
            classify_append_result(Err(Error::LogContentionFailure)).unwrap(),
            AppendOutcome::Contended(AppendContention::Indeterminate)
        );
        assert!(matches!(
            classify_append_result(Err(Error::LogFull)),
            Err(Error::LogFull)
        ));
    }

    #[test]
    fn paths() {
        assert_eq!(
            "THIS_IS_THE_COLLECTION/log/Bucket=0000000000000000/FragmentSeqNo=0000000000000001.s3wal",
            prefixed_fragment_path("THIS_IS_THE_COLLECTION", FragmentSeqNo::from_u64(1))
        );
    }

    #[test]
    fn prefixed_fragment_path_seq_no_round_trip() {
        let original = FragmentSeqNo::from_u64(4097);
        let path = prefixed_fragment_path("test_prefix", original);
        println!("prefixed_fragment_path(SeqNo(4097)): {path}");
        let parsed = parse_fragment_path(&path);
        assert_eq!(parsed, Some(original));
    }

    #[test]
    fn fragment_identifier_serde_round_trip() {
        let original = FragmentSeqNo::from_u64(42);
        let serialized = serde_json::to_string(&original).expect("serialization should succeed");
        println!("serialized FragmentSeqNo::from_u64(42): {serialized}");
        let deserialized: FragmentIdentifier =
            serde_json::from_str(&serialized).expect("deserialization should succeed");
        assert_eq!(original, deserialized);
    }

    #[test]
    fn parse_fragment_path_seq_no() {
        let path = "prefix/log/Bucket=0000000000001000/FragmentSeqNo=0000000000001234.s3wal";
        let result = parse_fragment_path(path);
        assert_eq!(result, Some(FragmentSeqNo::from_u64(0x1234)));
    }

    #[test]
    fn parse_fragment_path_invalid() {
        let path = "prefix/log/Unknown=something.s3wal";
        let result = parse_fragment_path(path);
        assert_eq!(result, None);
    }

    #[test]
    fn unprefixed_fragment_path_seq_no_round_trip() {
        let original = FragmentSeqNo::from_u64(4097);
        let path = unprefixed_fragment_path(original);
        println!("unprefixed_fragment_path(SeqNo(4097)): {path}");
        let parsed = parse_fragment_path(&path);
        assert_eq!(parsed, Some(original));
    }

    #[test]
    fn fragment_identifier_seq_no_ordering() {
        let a = FragmentSeqNo::from_u64(1);
        let b = FragmentSeqNo::from_u64(2);
        let c = FragmentSeqNo::from_u64(100);

        assert!(a < b);
        assert!(b < c);
        assert!(a < c);
        assert!(b > a);
        assert!(c > b);
        assert!(c > a);

        let same1 = FragmentSeqNo::from_u64(42);
        let same2 = FragmentSeqNo::from_u64(42);
        assert_eq!(same1.cmp(&same2), std::cmp::Ordering::Equal);
    }
}
