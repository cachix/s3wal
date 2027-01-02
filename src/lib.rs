#![recursion_limit = "256"]
#![doc = include_str!("../README.md")]

use std::num::NonZeroUsize;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

mod backoff;
mod client;
mod copy;
mod cursors;
mod destroy;
mod fragment;
mod gc;
mod interfaces;
pub mod low_level;
mod manifest;
mod metrics;
mod reader;
mod replay;
mod snapshot_cache;
mod storage;
mod writer;

use backoff::ExponentialBackoff;
pub use client::{builder, open, open_reader, Builder, LogInfo, Reader, Writer};
pub use cursors::{Cursor, CursorName, CursorStore, CursorWitness, INTRINSIC_CURSOR};
pub use gc::PreparedGarbage;
pub(crate) use low_level::*;
use manifest::ReceiptCoverage;
pub use manifest::StorageFormat;
pub use object_store;
pub use replay::{Record, RecordStream};
pub use writer::ReceiptCompactionOptions;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod testing;

/////////////////////////////////////////////// Error //////////////////////////////////////////////

/// A log operation failed or returned an uncertain outcome.
///
/// For append failures, use [Error::retry_advice] before resubmitting
/// records. Some errors report writes that are already durable.
#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid log prefix {0:?}, expected a nonempty relative object path without a trailing slash")]
    InvalidPrefix(String),
    #[error("uninitialized log")]
    UninitializedLog,
    #[error("already initialized log")]
    AlreadyInitialized,
    #[error("log initialization is incomplete")]
    InitializationIncomplete,
    #[error("log targets must use the same object store client and prefix")]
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
    #[error("garbage collection precondition failed ({0})")]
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
    pub(crate) fn internal(file: impl Into<String>, line: impl Into<u32>) -> Self {
        let file = file.into();
        let line = line.into();
        Self::Internal { file, line }
    }
}

//////////////////////////////////////////// LogPosition ///////////////////////////////////////////

/// The offset of a record or checkpoint within one log.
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
    /// After a keyed slot conflict, briefly wait and check for publication before
    /// attempting recovery. Check admission for wide keyed batches
    /// (more than 16 candidates) and for smaller writes under contention.
    /// A returning wide writer can skip ticket writes when the queue
    /// is empty and the log still ends at its last publication.
    MultiWriter,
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
