use std::sync::Arc;
use std::time::Duration;

use setsum::Setsum;
use tracing::Span;

use crate::storage::{ETag, Storage};
use object_store::Attributes;

use crate::{
    reader::Limits, AppendOptions, CursorWitness, Error, Fragment, FragmentIdentifier,
    FragmentSeqNo, Garbage, GarbageCollectionOptions, LogPosition, LogWriterOptions, Manifest,
    ManifestAndWitness, ManifestBounds, ManifestBoundsAndWitness, ManifestRefresh, Snapshot,
    SnapshotPointer, ThrottleOptions,
};

pub mod batch_manager;

pub mod s3;

pub use batch_manager::{BatchManager, FragmentPin};

////////////////////////////////////////// FragmentPointer /////////////////////////////////////////

pub trait FragmentPointer: Clone + Send + Sync + 'static {
    fn try_create(ident: FragmentIdentifier, pos: LogPosition) -> Option<Self>;
    fn identifier(&self) -> FragmentIdentifier;
    fn fragment_start(&self) -> Option<LogPosition> {
        None
    }
    fn bootstrap(position: LogPosition) -> Self
    where
        Self: Sized;
}

impl FragmentPointer for (FragmentSeqNo, LogPosition) {
    fn try_create(ident: FragmentIdentifier, pos: LogPosition) -> Option<Self> {
        Some((ident, pos))
    }

    fn identifier(&self) -> FragmentIdentifier {
        self.0
    }

    fn fragment_start(&self) -> Option<LogPosition> {
        Some(self.1)
    }

    fn bootstrap(position: LogPosition) -> Self {
        (FragmentSeqNo::BEGIN, position)
    }
}

////////////////////////////////////// FragmentManagerFactory //////////////////////////////////////

#[async_trait::async_trait]
pub trait FragmentManagerFactory {
    type FragmentPointer: FragmentPointer;
    type Publisher: FragmentPublisher<FragmentPointer = Self::FragmentPointer>;
    type Consumer: FragmentConsumer;
    type Uploader: FragmentUploader<Self::FragmentPointer>;

    async fn make_publisher(&self) -> Result<Self::Publisher, Error>;
    async fn make_consumer(&self) -> Result<Self::Consumer, Error>;
    async fn make_fragment_uploader(&self) -> Result<Self::Uploader, Error>;
    fn write_options(&self) -> LogWriterOptions;
}

//////////////////////////////////// Fragment Upload Fault Injection ///////////////////////////////

#[cfg(any(test, feature = "test-support"))]
mod fault;
#[cfg(any(test, feature = "test-support"))]
pub use fault::*;

///////////////////////////////////////// FragmentUploader /////////////////////////////////////////

/// A successfully stored fragment.
#[derive(Clone, Debug)]
pub struct UploadResult {
    /// The path where the fragment was stored.
    pub path: String,
    /// The setsum of the fragment contents.
    pub setsum: Setsum,
    /// The size of the fragment in bytes.
    pub num_bytes: usize,
}

impl UploadResult {
    pub(crate) fn publication_pending(self, pointer: &impl FragmentPointer, count: usize) -> Error {
        let Some(start) = pointer.fragment_start() else {
            // Without the assigned range we cannot confirm this upload.
            return Error::LogContentionFailure;
        };
        Error::PublicationPending(Arc::new(Fragment {
            path: self.path,
            seq_no: pointer.identifier(),
            start,
            limit: start + count,
            num_bytes: self.num_bytes as u64,
            setsum: self.setsum,
        }))
    }
}

#[async_trait::async_trait]
pub trait FragmentUploader<FP: FragmentPointer>: Send + Sync + 'static {
    /// upload a fragment
    async fn upload_fragment(
        &self,
        pointer: &FP,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error>;

    fn storage(&self) -> &Storage;
    fn prefix(&self) -> &str;
}

///////////////////////////////////////// FragmentPublisher ////////////////////////////////////////

/// One enqueued append request awaiting publication.
pub struct AppendWork {
    pub messages: Vec<Vec<u8>>,
    pub options: Option<AppendOptions>,
    pub tx: tokio::sync::oneshot::Sender<Result<LogPosition, Error>>,
    pub span: Span,
    pub(crate) permit: Option<crate::writer::Permit>,
}

impl AppendWork {
    pub fn new(
        messages: Vec<Vec<u8>>,
        options: Option<AppendOptions>,
        tx: tokio::sync::oneshot::Sender<Result<LogPosition, Error>>,
        span: Span,
    ) -> Self {
        Self {
            messages,
            options,
            tx,
            span,
            permit: None,
        }
    }

    pub fn record_count(&self) -> usize {
        self.messages.len()
    }

    pub fn byte_count(&self) -> usize {
        self.messages.iter().map(|r| r.len()).sum()
    }

    /// Return the admission metadata for this append, using empty metadata for appends without
    /// explicit options.
    pub fn admission_metadata(&self) -> Vec<Arc<[u8]>> {
        self.options
            .as_ref()
            .map(|options| options.admission_metadata.clone())
            .unwrap_or_default()
    }

    /// Return the required fragment start, if this append has one.
    pub fn required_fragment_start(&self) -> Option<LogPosition> {
        self.options
            .as_ref()
            .and_then(|options| options.required_fragment_start)
    }
}

impl std::fmt::Debug for AppendWork {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("AppendWork")
            .field("record_count", &self.record_count())
            .field("byte_count", &self.byte_count())
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
pub trait FragmentPublisher: Send + Sync + 'static {
    type FragmentPointer: FragmentPointer;

    /// Keep the next fragment generation open while an append is prepared.
    ///
    /// `reserved_bytes` counts toward the fragment size limit until the pin is submitted or
    /// dropped.  Waits for the active fragment to publish and for the reservation to fit in the
    /// open generation.
    ///
    /// # Errors
    ///
    /// Returns an error if the publisher is shutting down.
    async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error>;

    /// Enqueue work to be published, consuming a fragment pin atomically when one is supplied.
    async fn push_work(&self, work: AppendWork, pin: Option<FragmentPin>);
    /// Take enqueued work to be published.
    async fn take_work(
        &self,
        manifest_manager: &(dyn ManifestPublisher<Self::FragmentPointer> + Sync),
    ) -> Result<Option<(Self::FragmentPointer, Option<LogPosition>, Vec<AppendWork>)>, Error>;
    /// Finish the previous call to take_work.
    async fn finish_write(&self);

    /// Wait until take_work might have work.
    async fn wait_for_writable(&self);
    /// How long to sleep until take work might have work.
    fn until_next_time(&self) -> Duration;

    /// upload a fragment
    async fn upload_fragment(
        &self,
        pointer: &Self::FragmentPointer,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error>;

    async fn read_json_file(&self, path: &str) -> Result<(Arc<Vec<u8>>, Option<ETag>), Error>;

    fn storage(&self) -> &Storage;
    fn prefix(&self) -> &str;

    /// Start shutting down.  The shutdown is split for historical and unprincipled reasons.
    fn shutdown_prepare(&self);
    /// Finish shutting down.
    fn shutdown_finish(&self);

    /// Write garbage to storage, returning the new ETag if successful.
    async fn write_garbage(
        &self,
        options: &ThrottleOptions,
        existing: Option<&ETag>,
        garbage: &Garbage,
    ) -> Result<Option<ETag>, Error>;

    /// Reset the garbage.
    async fn reset_garbage(&self, options: &ThrottleOptions, e_tag: &ETag) -> Result<(), Error>;
}

///////////////////////////////////////// FragmentConsumer /////////////////////////////////////////

#[async_trait::async_trait]
pub trait FragmentConsumer: Send + Sync + 'static {
    /// The store and prefix from which this consumer reads fragments.
    fn fragment_target(&self) -> (&Storage, &str);

    async fn read_records(
        &self,
        path: &str,
        fragment_first_log_position: LogPosition,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
        let bytes = self.read_bytes(path).await?;
        self.parse_records(&bytes, fragment_first_log_position)
            .await
    }

    async fn read_bytes(&self, path: &str) -> Result<Arc<Vec<u8>>, Error>;

    async fn parse_records(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error>;

    async fn parse_records_fast(
        &self,
        bytes: &[u8],
        starting_log_position: LogPosition,
    ) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error>;

    async fn read_fragment(
        &self,
        path: &str,
        fragment_first_log_position: LogPosition,
    ) -> Result<Option<Fragment>, Error>;
}

////////////////////////////////////// ManifestManagerFactory //////////////////////////////////////

#[async_trait::async_trait]
pub trait ManifestManagerFactory {
    type FragmentPointer: FragmentPointer;
    type Publisher: ManifestPublisher<Self::FragmentPointer>;
    type Consumer: ManifestConsumer<Self::FragmentPointer>;

    /// The store and prefix used for initialization and every publisher.
    fn manifest_target(&self) -> (&Storage, &str);

    /// Rollover policy for building a destination manifest during import.
    fn snapshot_options(&self) -> crate::SnapshotOptions {
        crate::SnapshotOptions::default()
    }

    async fn init_manifest(&self, manifest: &Manifest) -> Result<(), Error>;
    async fn open_publisher(&self) -> Result<Self::Publisher, Error>;
    async fn make_consumer(&self) -> Result<Self::Consumer, Error>;
}

/// Check the factory before initialization and the actual publisher before
/// recovery. A factory can choose a different publisher on every reopen.
pub(crate) fn validate_log_target(
    manifest: (&Storage, &str),
    fragments: &impl FragmentPublisher,
) -> Result<(), Error> {
    validate_target_pair(manifest, (fragments.storage(), fragments.prefix()))
}

/// A cursor can authorize deletion, so readers must enforce the same
/// store identity and prefix checks as writers and collectors.
pub(crate) fn validate_target_pair(
    (storage, prefix): (&Storage, &str),
    (other_storage, other_prefix): (&Storage, &str),
) -> Result<(), Error> {
    crate::storage::validate_prefix(prefix)?;
    if prefix != other_prefix || !storage.same_store(other_storage) {
        return Err(Error::MismatchedLogTarget);
    }
    Ok(())
}

////////////////////////////////////////// ManifestWitness /////////////////////////////////////////

/// The ETag used to validate a cached manifest.
pub type ManifestWitness = ETag;

///////////////////////////////////////// ManifestPublisher ////////////////////////////////////////

#[async_trait::async_trait]
pub trait ManifestPublisher<FP: FragmentPointer>: Send + Sync + 'static {
    /// Recover the manifest so that it can do work.
    async fn recover(&mut self) -> Result<(), Error>;
    /// Return a possibly-stale version of the manifest.
    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error>;
    /// Local start for a pin acquired after the previous upload finished.
    async fn next_fragment_start(&self) -> Result<LogPosition, Error> {
        Ok(self
            .manifest_and_witness()
            .await?
            .manifest
            .next_write_timestamp())
    }
    /// Assign a timestamp for the next fragment that's going to be published on this manifest.
    fn assign_timestamp(&self, record_count: usize) -> Option<FP>;
    /// Reserve a fragment only if it can start at the requested position.
    /// Publishers with a mutable allocation cursor must override this method
    /// and check the condition before advancing the cursor.
    fn assign_timestamp_if(
        &self,
        record_count: usize,
        required_start: Option<LogPosition>,
    ) -> Result<FP, Error> {
        let pointer = self.assign_timestamp(record_count).ok_or(Error::LogFull)?;
        if let (Some(required), Some(assigned)) = (required_start, pointer.fragment_start()) {
            if required != assigned {
                return Err(Error::LogContentionRetry);
            }
        }
        Ok(pointer)
    }

    /// Publish a fragment previously assigned a timestamp using assign_timestamp.
    async fn publish_fragment(
        &self,
        pointer: &FP,
        path: &str,
        messages_len: u64,
        num_bytes: u64,
        setsum: Setsum,
        required_fragment_start: Option<LogPosition>,
    ) -> Result<LogPosition, Error>;
    /// Check if the garbge will apply "cleanly", that is without violating invariants.
    async fn garbage_applies_cleanly(&self, garbage: &Garbage) -> Result<bool, Error>;
    /// Apply a garbage file to the manifest.
    async fn apply_garbage(&self, garbage: Garbage) -> Result<(), Error>;
    /// Compute the garbage assuming at least log position will be kept.
    async fn compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        first_to_keep: LogPosition,
    ) -> Result<Option<Garbage>, Error>;
    /// Snapshot storers and accessors
    async fn snapshot_load(&self, pointer: &SnapshotPointer) -> Result<Option<Snapshot>, Error>;
    /// Read the stored object before GC publishes a replacement or deletes
    /// its predecessor. Publishers with a snapshot cache must bypass it.
    async fn snapshot_load_uncached(
        &self,
        pointer: &SnapshotPointer,
    ) -> Result<Option<Snapshot>, Error> {
        self.snapshot_load(pointer).await
    }
    async fn snapshot_install(&self, snapshot: &Snapshot) -> Result<SnapshotPointer, Error>;
    /// Manifest storers and accessors
    async fn manifest_head(&self, witness: &ManifestWitness) -> Result<bool, Error>;
    async fn manifest_load(&self) -> Result<Option<(Manifest, ManifestWitness)>, Error>;

    /// Shutdown the manifest manager.  Must be called between prepare and finish of
    /// FragmentPublisher shutdown.
    fn shutdown(&self);

    /// The store and prefix containing this manifest and its log objects.
    fn manifest_target(&self) -> (&Storage, &str);

    /// Load the intrinsic cursor position.
    ///
    /// Returns `Ok(Some(position))` if an intrinsic cursor has been set, or `Ok(None)` if no
    /// intrinsic cursor exists yet.  GC uses this to include the intrinsic cursor in the minimum
    /// of all cursors.
    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error>;
}

///////////////////////////////////////// ManifestConsumer /////////////////////////////////////////

#[async_trait::async_trait]
pub trait ManifestConsumer<FP: FragmentPointer>: Send + Sync + 'static {
    /// The store and prefix used for metadata reads and cursor updates.
    fn manifest_target(&self) -> (&Storage, &str);

    /// Apply this reader's retry settings to metadata reads. Consumers
    /// without a retry policy can use the default implementation.
    fn set_throttle(&mut self, _throttle: ThrottleOptions) {}

    /// Snapshot storers and accessors
    async fn snapshot_load(&self, pointer: &SnapshotPointer) -> Result<Option<Snapshot>, Error>;
    /// Read the stored object for scrub. Consumers with a snapshot cache
    /// must override this method to bypass it.
    async fn snapshot_load_uncached(
        &self,
        pointer: &SnapshotPointer,
    ) -> Result<Option<Snapshot>, Error> {
        self.snapshot_load(pointer).await
    }
    /// Manifest storers and accessors
    async fn manifest_head(&self, witness: &ManifestWitness) -> Result<bool, Error>;
    async fn manifest_load(&self) -> Result<Option<(Manifest, ManifestWitness)>, Error>;
    /// Refresh a cached manifest.
    ///
    /// Backends can override this to combine validation and loading into one
    /// conditional request. The default preserves the existing two-operation
    /// behavior for backends without conditional reads.
    async fn manifest_refresh(&self, witness: &ManifestWitness) -> Result<ManifestRefresh, Error> {
        if self.manifest_head(witness).await? {
            return Ok(ManifestRefresh::Unchanged);
        }
        Ok(match self.manifest_load().await? {
            Some((manifest, witness)) => {
                ManifestRefresh::Changed(Box::new(ManifestAndWitness { manifest, witness }))
            }
            None => ManifestRefresh::Missing,
        })
    }
    async fn manifest_bounds_and_witness(&self) -> Result<Option<ManifestBoundsAndWitness>, Error> {
        Ok(self
            .manifest_load()
            .await?
            .map(|(manifest, witness)| ManifestBoundsAndWitness {
                bounds: ManifestBounds {
                    oldest_timestamp: manifest.oldest_timestamp(),
                    next_write_timestamp: manifest.next_write_timestamp(),
                },
                witness,
            }))
    }

    async fn scan_partial(
        &self,
        from: LogPosition,
        limits: Limits,
    ) -> Result<Option<Vec<Fragment>>, Error> {
        let _ = (from, limits);
        Ok(None)
    }

    /// Update the intrinsic cursor using an init-or-swap pattern.
    ///
    /// Loads the current cursor value, then either initializes (if absent) or conditionally
    /// updates (if present) the cursor to the new position.  When `allow_rollback` is false and
    /// the existing cursor is already ahead of `position`, the update is skipped and `Ok(None)` is
    /// returned.  Otherwise returns `Ok(Some(witness))` with the resulting cursor witness.
    async fn update_intrinsic_cursor(
        &self,
        position: LogPosition,
        epoch_us: u64,
        writer: &str,
        allow_rollback: bool,
    ) -> Result<Option<CursorWitness>, Error>;

    /// Load the intrinsic cursor position.
    ///
    /// Returns `Ok(Some(position))` if an intrinsic cursor has been set, or `Ok(None)` if no
    /// intrinsic cursor exists yet.
    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error>;
}

/////////////////////////////////////////////// utils //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::storage::Storage;
    use crate::{FragmentSeqNo, LogPosition};

    #[derive(Clone)]
    struct InjectUnavailable;

    impl FragmentUploadFaultInjector for InjectUnavailable {
        fn fault_for_upload(&self) -> Option<FragmentUploadFault> {
            Some(FragmentUploadFault::Unavailable)
        }
    }

    #[derive(Clone)]
    struct RecordingFactory {
        storage: Storage,
        upload_attempts: Arc<AtomicUsize>,
    }

    struct RecordingUploader {
        storage: Storage,
        upload_attempts: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl FragmentUploader<(FragmentSeqNo, LogPosition)> for RecordingUploader {
        async fn upload_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _messages: Vec<Vec<u8>>,
            _fragment_attributes: Option<Attributes>,
            _epoch_micros: u64,
        ) -> Result<UploadResult, Error> {
            self.upload_attempts.fetch_add(1, Ordering::Relaxed);
            Ok(UploadResult {
                path: "fragment".to_string(),
                setsum: Setsum::default(),
                num_bytes: 0,
            })
        }

        fn storage(&self) -> &Storage {
            &self.storage
        }

        fn prefix(&self) -> &str {
            "prefix"
        }
    }

    #[async_trait::async_trait]
    impl FragmentManagerFactory for RecordingFactory {
        type FragmentPointer = (FragmentSeqNo, LogPosition);
        type Publisher = BatchManager<Self::FragmentPointer, RecordingUploader>;
        type Consumer = crate::S3FragmentPuller;
        type Uploader = RecordingUploader;

        async fn make_publisher(&self) -> Result<Self::Publisher, Error> {
            let fragment_uploader = self.make_fragment_uploader().await?;
            BatchManager::new(LogWriterOptions::default(), fragment_uploader)
                .ok_or_else(|| Error::internal(file!(), line!()))
        }

        async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
            Ok(crate::S3FragmentPuller::new(
                Default::default(),
                Arc::new(self.storage.clone()),
                "prefix".into(),
            ))
        }

        async fn make_fragment_uploader(&self) -> Result<Self::Uploader, Error> {
            Ok(RecordingUploader {
                storage: self.storage.clone(),
                upload_attempts: Arc::clone(&self.upload_attempts),
            })
        }

        fn write_options(&self) -> LogWriterOptions {
            LogWriterOptions::default()
        }
    }

    #[tokio::test]
    async fn fault_injecting_fragment_manager_factory_short_circuits_uploads() {
        let storage = Storage::in_memory();
        let upload_attempts = Arc::new(AtomicUsize::new(0));
        let factory = FaultInjectingFragmentManagerFactory::new(
            RecordingFactory {
                storage,
                upload_attempts: Arc::clone(&upload_attempts),
            },
            Some(Arc::new(InjectUnavailable)),
        );

        let publisher = factory.make_publisher().await.expect("publisher");
        let err = publisher
            .upload_fragment(
                &(FragmentSeqNo::BEGIN, LogPosition::from_offset(1)),
                vec![b"hello".to_vec()],
                None,
                0,
            )
            .await
            .expect_err("fault injection should reject upload");

        assert!(matches!(&err, Error::UploadUnavailable));
        assert_eq!(upload_attempts.load(Ordering::Relaxed), 0);
    }
}
