mod coalesce;
mod once;
pub use once::archive::{cleanup_receipt_archive, compact_receipts};
pub(crate) use once::{archive::valid_hash, turn::valid_ticket};

use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use futures::{StreamExt, TryStreamExt};
use object_store::Attributes;
use opentelemetry::trace::TraceContextExt;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::interfaces::s3::fragment_uploader::S3FragmentUploader;
use crate::interfaces::{
    FragmentManagerFactory, FragmentPointer, FragmentPublisher, ManifestManagerFactory,
    ManifestPublisher,
};
use crate::storage::ETag;
use crate::{
    classify_append_result, AppendOptions, AppendOutcome, AppendWork, BatchManager, CursorStore,
    CursorStoreOptions, Error, ExponentialBackoff, Fragment, FragmentPin, FragmentSeqNo, Garbage,
    GarbageCollectionOptions, LogPosition, LogReader, LogReaderOptions, LogWriterOptions, Manifest,
    ManifestAndWitness, ManifestManager,
};

// Match the S3 client's DeleteObjects chunk size for both GC and retired-key sweeps.
const DELETE_BATCH_SIZE: usize = 1_000;

/// The epoch writer is a counting writer.  Every epoch exists.  An epoch goes
/// unused->used->discarded.  The epoch of a writer is used to determine if and when log contention
/// indicates that a new writer should be created.  The epoch is incremented when a new writer is
/// created and checked before creating a new writer.
#[derive(Clone)]
pub struct EpochWriter<
    P: FragmentPointer = (FragmentSeqNo, LogPosition),
    FP: FragmentPublisher<FragmentPointer = P> = BatchManager<P, S3FragmentUploader>,
    MP: ManifestPublisher<P> = ManifestManager,
> {
    epoch: u64,
    closed: bool,
    // These hashes only decide whether to try GET or conditional PUT first.
    recent_keys: std::collections::VecDeque<String>,
    writer: Option<Arc<OnceLogWriter<P, FP, MP>>>,
    admission: once::Admission,
    // A publisher that confirmed an upload but still needs tail recovery.
    pending: Option<Arc<MP>>,
}

impl<P: FragmentPointer, FP: FragmentPublisher<FragmentPointer = P>, MP: ManifestPublisher<P>>
    Default for EpochWriter<P, FP, MP>
{
    fn default() -> Self {
        Self {
            epoch: 0,
            closed: false,
            recent_keys: Default::default(),
            writer: None,
            admission: Default::default(),
            pending: None,
        }
    }
}

///////////////////////////////////////////// MarkDirty ////////////////////////////////////////////

#[async_trait::async_trait]
pub trait MarkDirty: Send + Sync + 'static {
    async fn mark_dirty(&self, log_position: LogPosition, num_records: usize) -> Result<(), Error>;
}

#[async_trait::async_trait]
impl MarkDirty for () {
    async fn mark_dirty(&self, _: LogPosition, _: usize) -> Result<(), Error> {
        Ok(())
    }
}

///////////////////////////////////////////// LogWriter ////////////////////////////////////////////

// Shared by the submitter and any detached upload. A pin carries its
// admission through submission so a waiting flush cannot block its owner.
pub(crate) type Permit = Arc<tokio::sync::OwnedRwLockReadGuard<()>>;

enum ContentionPolicy {
    Retry,
    Return,
    Pinned(u64),
}

pub struct LogWriter<
    P: FragmentPointer,
    FP: FragmentManagerFactory<FragmentPointer = P>,
    MP: ManifestManagerFactory<FragmentPointer = P>,
> {
    options: LogWriterOptions,
    writer: String,
    new_fragment_publisher: FP,
    new_manifest_publisher: MP,
    _phantom_p: std::marker::PhantomData<P>,
    inner: Mutex<EpochWriter<P, FP::Publisher, MP::Publisher>>,
    archive: once::archive::Archive,
    snapshots: Arc<crate::snapshot_cache::RecentSnapshots>,
    keyed: coalesce::Keyed,
    lifecycle: Arc<tokio::sync::RwLock<()>>,
    reopen_protection: tokio::sync::Mutex<()>,
    fragment_attributes: Option<Attributes>,
}

impl crate::S3LogWriter {
    // Both factories have already validated the prefix when opening this
    // writer. The stream can own a reader without borrowing the writer.
    pub(crate) fn stream_reader(&self) -> LogReader {
        let mut reader = LogReader::new(
            self.new_manifest_publisher.read.clone(),
            self.new_fragment_publisher.build_fragment_puller(),
            self.new_manifest_publisher.build_manifest_reader(),
        );
        reader.replay_cache = self.snapshots.clone();
        reader
    }
}

impl<
        P: FragmentPointer,
        FP: FragmentManagerFactory<FragmentPointer = P>,
        MP: ManifestManagerFactory<FragmentPointer = P>,
    > LogWriter<P, FP, MP>
{
    pub async fn initialize(new_manifest_publisher: &MP, writer: &str) -> Result<(), Error> {
        new_manifest_publisher
            .init_manifest(&Manifest::new_empty(writer))
            .await
    }

    /// Open the log, possibly writing a new manifest to recover it.
    #[allow(clippy::too_many_arguments)]
    pub async fn open(
        options: LogWriterOptions,
        writer: &str,
        new_fragment_publisher: FP,
        new_manifest_publisher: MP,
        fragment_attributes: Option<Attributes>,
    ) -> Result<Self, Error> {
        let inner = EpochWriter::default();
        let writer = writer.to_string();
        let reopen_protection = tokio::sync::Mutex::new(());
        let this = Self {
            options,
            writer,
            new_fragment_publisher,
            new_manifest_publisher,
            _phantom_p: std::marker::PhantomData,
            inner: Mutex::new(inner),
            archive: Default::default(),
            snapshots: Default::default(),
            keyed: Default::default(),
            lifecycle: Default::default(),
            reopen_protection,
            fragment_attributes,
        };
        this.ensure_open().await?;
        Ok(this)
    }

    /// Open or try once to initialize the log.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_or_initialize(
        options: LogWriterOptions,
        writer: &str,
        new_fragment_publisher: FP,
        new_manifest_publisher: MP,
        fragment_attributes: Option<Attributes>,
    ) -> Result<Self, Error> {
        let inner = EpochWriter::default();
        let writer = writer.to_string();
        let reopen_protection = tokio::sync::Mutex::new(());
        let this = Self {
            options,
            writer,
            new_fragment_publisher,
            new_manifest_publisher,
            _phantom_p: std::marker::PhantomData,
            inner: Mutex::new(inner),
            archive: Default::default(),
            snapshots: Default::default(),
            keyed: Default::default(),
            lifecycle: Default::default(),
            reopen_protection,
            fragment_attributes,
        };
        let mut last_err = None;
        for _ in 0..3 {
            match this.ensure_open().await {
                Ok(_) => return Ok(this),
                Err(Error::UninitializedLog) => {
                    last_err = Some(Error::UninitializedLog);
                    match Self::initialize(&this.new_manifest_publisher, &this.writer).await {
                        Ok(_) | Err(Error::AlreadyInitialized) => {}
                        Err(err) => return Err(err),
                    };
                }
                Err(Error::LogContentionRetry) => {
                    last_err = Some(Error::LogContentionRetry);
                }
                Err(err) => {
                    return Err(err);
                }
            }
        }
        Err(last_err.unwrap_or(Error::LogContentionRetry))
    }

    /// Initialize a fresh log with contiguous records at the given offset.
    ///
    /// Use factories from the same call to [`crate::create_s3_factories`].
    /// A nonempty bootstrap reserves the destination before uploading. If
    /// interrupted, check for a completed manifest before retrying with a
    /// fresh prefix. The final dirty notification can fail after publication.
    #[allow(clippy::too_many_arguments)]
    pub async fn bootstrap<D: MarkDirty>(
        _options: &LogWriterOptions,
        writer: &str,
        mark_dirty: D,
        new_fragment_publisher: FP,
        new_manifest_publisher: MP,
        first_record_offset: LogPosition,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
    ) -> Result<(), Error>
    where
        MP: crate::interfaces::ImportTarget,
    {
        let num_records = messages.len();
        let start = first_record_offset;
        let limit = LogPosition::from_offset(
            start
                .offset()
                .checked_add(num_records as u64)
                .ok_or(Error::LogFull)?,
        );
        if num_records > 0 {
            let fragment_publisher = new_fragment_publisher.make_publisher().await?;
            let reservation = crate::interfaces::s3::ManifestReservation::reserve(
                &new_manifest_publisher,
                &fragment_publisher,
            )
            .await?;
            let pointer = P::bootstrap(first_record_offset);
            let epoch_micros = now_micros();
            let upload_result = fragment_publisher
                .upload_fragment(&pointer, messages, fragment_attributes, epoch_micros)
                .await?;
            let num_bytes = upload_result.num_bytes as u64;
            let frag = Fragment {
                path: upload_result.path,
                seq_no: pointer.identifier(),
                start,
                limit,
                num_bytes,
                setsum: upload_result.setsum,
            };
            let empty_manifest = Manifest::new_empty(writer);
            let mut new_manifest = empty_manifest.clone();
            new_manifest.initial_offset = Some(start);
            // SAFETY(rescrv):  This is unit tested to never happen.  If it happens, add more tests.
            if !new_manifest.can_apply_fragment(&frag) {
                tracing::error!("Cannot apply frag to a clean manifest.");
                return Err(Error::internal(file!(), line!()));
            }
            new_manifest.apply_fragment(frag);
            reservation.publish(&new_manifest).await?;
            mark_dirty.mark_dirty(start, num_records).await?;
        } else {
            let empty_manifest = Manifest::new_empty("bootstrap");
            let mut new_manifest = empty_manifest.clone();
            new_manifest.initial_offset = Some(start);
            // SAFETY(rescrv):  If this fails, there's nothing left to do.
            new_manifest_publisher.init_manifest(&new_manifest).await?;
            // No need to mark dirty as the manifest is empty.
        }
        Ok(())
    }

    async fn admit(&self) -> Result<Permit, Error> {
        let permit = self.lifecycle.clone().read_owned().await;
        if self.inner.lock().unwrap().closed {
            return Err(Error::LogClosed);
        }
        Ok(Arc::new(permit))
    }

    /// Wait for earlier appends and detached uploads on this handle to finish.
    /// Drop or submit outstanding fragment pins first. This is a barrier.
    /// Individual append results still determine durability. Reconcile
    /// cancelled or ambiguous requests separately.
    pub async fn flush(&self) -> Result<(), Error> {
        let _exclusive = self.lifecycle.write().await;
        if self.inner.lock().unwrap().closed {
            return Err(Error::LogClosed);
        }
        Ok(())
    }

    /// Drain as in [Self::flush], then stop the writer, including all shared
    /// references to this handle. Safe to repeat. Readers remain independent.
    pub async fn shutdown(&self) -> Result<(), Error> {
        let _exclusive = self.lifecycle.write().await;
        let writer = {
            let _guard = self.reopen_protection.lock().await;
            let mut inner = self.inner.lock().unwrap();
            inner.closed = true;
            inner.writer.take()
        };
        if let Some(writer) = writer {
            writer.close().await?;
        }
        Ok(())
    }

    /// Consume the writer and stop its worker. Use [Self::shutdown] to
    /// first drain work whose submitting future was dropped.
    pub async fn close(self) -> Result<(), Error> {
        // SAFETY(rescrv):  Mutex poisoning.
        let writer = { self.inner.lock().unwrap().writer.take() };
        if let Some(writer) = writer {
            writer.close().await
        } else {
            Ok(())
        }
    }

    /// Append a message to a log.
    pub async fn append(&self, message: Vec<u8>) -> Result<LogPosition, Error> {
        self.append_with_options(message, None).await
    }

    /// Append a message to a log with options.
    pub async fn append_with_options(
        &self,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> Result<LogPosition, Error> {
        self.append_many_with_options(vec![message], options, None)
            .await
    }

    /// Append a message while preserving typed contention semantics.
    pub async fn append_with_options_outcome(
        &self,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> Result<AppendOutcome, Error> {
        classify_append_result(self.append_with_options(message, options).await)
    }

    #[tracing::instrument(skip(self, messages))]
    pub async fn append_many(&self, messages: Vec<Vec<u8>>) -> Result<LogPosition, Error> {
        self.append_many_with_options(messages, None, None).await
    }

    /// Append messages atomically, optionally joining the generation held open by `pin`.
    ///
    /// A supplied pin is consumed by this call and disables transparent contention retries because
    /// it cannot be transferred to a recovered writer generation.
    ///
    /// # Errors
    ///
    /// Returns an error when the batch is empty, rejected by admission, throttled, or cannot be
    /// made durable.
    #[tracing::instrument(skip(self, messages, options, pin))]
    pub async fn append_many_with_options(
        &self,
        messages: Vec<Vec<u8>>,
        options: Option<AppendOptions>,
        pin: Option<FragmentPin>,
    ) -> Result<LogPosition, Error> {
        let _timer = crate::metrics::timer("append");
        let (permit, policy) = if let Some(pin) = &pin {
            let (permit, epoch) = pin.admission.as_ref().ok_or(Error::LogContentionRetry)?;
            if !Arc::ptr_eq(
                tokio::sync::OwnedRwLockReadGuard::rwlock(permit),
                &self.lifecycle,
            ) || !pin.reserves(messages.iter().map(Vec::len).sum())
            {
                return Err(Error::LogContentionRetry);
            }
            (permit.clone(), ContentionPolicy::Pinned(*epoch))
        } else {
            let policy = match options.as_ref().and_then(|o| o.required_fragment_start) {
                Some(_) => ContentionPolicy::Return,
                None => ContentionPolicy::Retry,
            };
            (self.admit().await?, policy)
        };
        let mut pin = pin;
        let once_log_append_many =
            move |log: &Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>| {
                let messages = messages.clone();
                let options = options.clone();
                let pin = pin.take();
                let log = Arc::clone(log);
                let permit = permit.clone();
                async move { log.append(messages, options, pin, permit).await }
            };
        self.handle_errors_and_contention(once_log_append_many, policy)
            .await
    }

    /// Keep the next fragment open while an append is validated and prepared.
    ///
    /// Pins wait for an active fragment to finish and capture the local fragment start.
    /// If a keyed append or collection advances that start, submission returns
    /// [Error::LogContentionRetry]. Acquire a fresh pin and repeat validation.
    ///
    /// # Errors
    ///
    /// Returns [Error::Backoff] if queued work or another pin requires a different
    /// start. Opening or shutting down the writer can also fail.
    pub async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error> {
        let permit = self.admit().await?;
        let (writer, epoch) = self.ensure_open().await?;
        let mut pin = writer
            .batch_manager
            .acquire_fragment_pin(reserved_bytes)
            .await?;
        // Read after acquiring the pin. An earlier upload may have advanced
        // the tail while acquisition waited for capacity.
        pin.bind_start(writer.manifest_manager.next_fragment_start().await?)?;
        pin.admission = Some((permit, epoch));
        Ok(pin)
    }

    pub async fn reader(
        &self,
        options: LogReaderOptions,
    ) -> Option<LogReader<P, FP::Consumer, MP::Consumer>> {
        let fragment_consumer = self.new_fragment_publisher.make_consumer().await.ok()?;
        let manifest_consumer = self.new_manifest_publisher.make_consumer().await.ok()?;
        let mut reader = LogReader::new(options, fragment_consumer, manifest_consumer);
        reader.replay_cache = self.snapshots.clone();
        Some(reader)
    }

    pub async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
        let (writer, pending) = {
            let inner = self.inner.lock().unwrap();
            (inner.writer.clone(), inner.pending.clone())
        };
        if let Some(writer) = writer {
            writer.manifest_and_witness().await
        } else {
            pending
                .ok_or(Error::LogClosed)?
                .manifest_and_witness()
                .await
        }
    }

    pub async fn garbage_collect_phase1_compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<bool, Error> {
        let _timer = crate::metrics::timer("gc");
        let once_log_garbage_collect =
            move |log: &Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>| {
                let options = options.clone();
                let log = Arc::clone(log);
                async move {
                    log.garbage_collect_phase1_compute_garbage(&options, keep_at_least)
                        .await
                }
            };
        self.handle_errors_and_contention(once_log_garbage_collect, ContentionPolicy::Retry)
            .await
    }

    pub async fn garbage_collect_phase2_update_manifest(
        &self,
        options: &GarbageCollectionOptions,
    ) -> Result<(), Error> {
        let _timer = crate::metrics::timer("gc");
        let once_log_garbage_collect =
            move |log: &Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>| {
                let options = options.clone();
                let log = Arc::clone(log);
                async move {
                    log.garbage_collect_phase2_update_manifest(&options, None)
                        .await
                        .map(|_| ())
                }
            };
        self.handle_errors_and_contention(once_log_garbage_collect, ContentionPolicy::Retry)
            .await
    }

    pub async fn garbage_collect_phase3_delete_garbage(
        &self,
        options: &GarbageCollectionOptions,
    ) -> Result<(), Error> {
        let _timer = crate::metrics::timer("gc");
        let once_log_garbage_collect =
            move |log: &Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>| {
                let options = options.clone();
                let log = Arc::clone(log);
                async move {
                    log.garbage_collect_phase3_delete_garbage(&options, None)
                        .await
                }
            };
        self.handle_errors_and_contention(once_log_garbage_collect, ContentionPolicy::Retry)
            .await
    }

    pub async fn garbage_collect(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<(), Error> {
        let _timer = crate::metrics::timer("gc");
        let once_log_garbage_collect =
            move |log: &Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>| {
                let options = options.clone();
                let log = Arc::clone(log);
                async move { log.garbage_collect(&options, keep_at_least).await }
            };
        self.handle_errors_and_contention(once_log_garbage_collect, ContentionPolicy::Retry)
            .await
    }

    /// Sweep stale uploads below the persisted retention boundary. This can
    /// run alongside writes and collection.
    /// Never destroy or reuse the prefix during a sweep.
    ///
    /// Returns the number of keys submitted for deletion. Other collectors
    /// may have already deleted some of them. Safe to repeat after an error.
    pub async fn cleanup_retired_fragments(&self) -> Result<usize, Error> {
        let (writer, _) = self.ensure_open().await?;
        writer.cleanup_retired_fragments().await
    }

    async fn handle_errors_and_contention<O, F: Future<Output = Result<O, Error>>>(
        &self,
        mut f: impl FnMut(&Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>) -> F,
        policy: ContentionPolicy,
    ) -> Result<O, Error> {
        for _ in 0..3 {
            // Select the pin's issuing writer under the same lock that
            // replaces it. A retired pin must never enter recovery on
            // behalf of a newer writer or cancel its queued appends.
            let (writer, epoch) = if let ContentionPolicy::Pinned(epoch) = policy {
                let inner = self.inner.lock().unwrap();
                if inner.epoch != epoch {
                    return Err(Error::LogContentionRetry);
                }
                (
                    inner.writer.clone().ok_or(Error::LogContentionRetry)?,
                    epoch,
                )
            } else {
                self.ensure_open().await?
            };
            match f(&writer).await {
                Ok(out) => {
                    return Ok(out);
                }
                Err(Error::LogContentionDurable) => {
                    self.shutdown_epoch(epoch);
                    // A stale writer can recreate a key that GC has already
                    // deleted. Recovery skips that slot, so a successful PUT
                    // alone cannot establish that the append was published.
                    tracing::debug!(name: "append_reconcile", "checking publication after upload");
                    let Some((recovered, _)) = self
                        .open_unless_published(writer.failed_publication.get())
                        .await
                        .map_err(|_| Error::LogContentionFailure)?
                    else {
                        tracing::debug!(name: "append_already_published", "found uploaded fragment in manifest");
                        return Err(Error::LogContentionDurable);
                    };
                    let previous = writer
                        .manifest_and_witness()
                        .await
                        .map_err(|_| Error::LogContentionFailure)?;
                    let current = recovered
                        .manifest_and_witness()
                        .await
                        .map_err(|_| Error::LogContentionFailure)?;
                    let attempted = previous
                        .manifest
                        .next_fragment_seq_no()
                        .ok_or(Error::LogContentionFailure)?;
                    if current
                        .manifest
                        .initial_seq_no
                        .is_some_and(|first| attempted < first)
                    {
                        if let Err(error) = recovered.cleanup_retired_fragment(attempted).await {
                            tracing::warn!(%error, %attempted, "could not remove retired fragment");
                        }
                        return Err(Error::LogContentionFailure);
                    }
                    return Err(Error::LogContentionDurable);
                }
                Err(Error::LogContentionFailure) => {
                    self.shutdown_epoch(epoch);
                    tracing::debug!(name: "append_unresolved", "append could not confirm upload");
                    return Err(Error::LogContentionFailure);
                }
                Err(Error::LogContentionRetry) => {
                    crate::metrics::event("contention");
                    self.shutdown_epoch(epoch);
                    if !matches!(policy, ContentionPolicy::Retry) {
                        return Err(Error::LogContentionRetry);
                    }
                }
                // These preconditions leave the writer usable.
                Err(
                    err @ (Error::Backoff
                    | Error::AdmissionRejected
                    | Error::EmptyBatch
                    | Error::NoSuchCursor(_)),
                ) => return Err(err),
                Err(err) => {
                    self.shutdown_epoch(epoch);
                    return Err(err);
                }
            }
        }
        Err(Error::LogContentionFailure)
    }

    fn shutdown_epoch(&self, epoch: u64) {
        // SAFETY(rescrv): Mutex poisoning.
        let mut inner = self.inner.lock().unwrap();
        if inner.epoch == epoch {
            if let Some(writer) = inner.writer.take() {
                writer.shutdown();
            }
        }
    }

    async fn ensure_open(
        &self,
    ) -> Result<(Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>, u64), Error> {
        self.open_unless_published(None)
            .await?
            .ok_or_else(|| Error::internal(file!(), line!()))
    }

    // A competing writer can publish our upload, then keep writing faster
    // than we can recover the tail. A matching published fragment settles
    // this append even if the next slot is busy. In that case return None
    // without installing an unrecovered writer. The next open still probes.
    async fn open_unless_published(
        &self,
        uploaded: Option<&Fragment>,
    ) -> Result<Option<(Arc<OnceLogWriter<P, FP::Publisher, MP::Publisher>>, u64)>, Error> {
        let _guard = self.reopen_protection.lock().await;
        if self.inner.lock().unwrap().closed {
            return Err(Error::LogClosed);
        }
        for _ in 0..3 {
            let (epoch, pending) = {
                // SAFETY(rescrv):  Mutex poisoning.
                let mut inner = self.inner.lock().unwrap();
                if let Some(writer) = inner.writer.as_ref() {
                    if !writer.done.load(std::sync::atomic::Ordering::Relaxed) {
                        return Ok(Some((Arc::clone(writer), inner.epoch)));
                    } else {
                        writer.shutdown();
                        inner.writer.take();
                        inner.epoch += 1;
                        continue;
                    }
                }
                (inner.epoch, inner.pending.take())
            };
            let batch_manager = self.new_fragment_publisher.make_publisher().await?;
            // Reuse the load from the confirmation unless a concurrent
            // manifest reader still holds it. Recovery needs exclusive access.
            let manifest_manager = match pending.and_then(Arc::into_inner) {
                Some(publisher) => publisher,
                None => self.new_manifest_publisher.open_publisher().await?,
            };
            if let Some(fragment) = uploaded {
                let current = manifest_manager.manifest_and_witness().await?.manifest;
                if let Some(published) = current
                    .fragments
                    .iter()
                    .find(|f| f.seq_no == fragment.seq_no)
                {
                    if published != fragment
                        || current
                            .initial_seq_no
                            .is_some_and(|first| fragment.seq_no < first)
                    {
                        return Err(Error::LogContentionFailure);
                    }
                    self.inner.lock().unwrap().pending = Some(Arc::new(manifest_manager));
                    return Ok(None);
                }
            }
            let writer = match OnceLogWriter::open(
                self.options.clone(),
                batch_manager,
                manifest_manager,
                self.fragment_attributes.clone(),
            )
            .await
            {
                Ok(writer) => writer,
                Err(Error::LogContentionRetry) => continue,
                Err(err) => return Err(err),
            };
            // SAFETY(rescrv):  Mutex poisoning.
            let mut inner = self.inner.lock().unwrap();
            if inner.epoch == epoch && inner.writer.is_none() {
                inner.epoch += 1;
                if let Some(writer) = inner.writer.take() {
                    writer.shutdown();
                }
                inner.writer = Some(Arc::clone(&writer));
                return Ok(Some((writer, inner.epoch)));
            }
        }
        Err(Error::LogContentionRetry)
    }
}

impl<
        P: FragmentPointer,
        FP: FragmentManagerFactory<FragmentPointer = P>,
        MP: ManifestManagerFactory<FragmentPointer = P>,
    > std::fmt::Debug for LogWriter<P, FP, MP>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogWriter")
            .field("writer", &self.writer)
            .finish()
    }
}

impl<
        P: FragmentPointer,
        FP: FragmentManagerFactory<FragmentPointer = P>,
        MP: ManifestManagerFactory<FragmentPointer = P>,
    > Drop for LogWriter<P, FP, MP>
{
    fn drop(&mut self) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(writer) = inner.writer.as_mut() {
            writer.shutdown();
        }
    }
}

/////////////////////////////////////////// OnceLogWriter //////////////////////////////////////////

/// OnceLogWriter writes to a log once until contention is discovered.  It must then be thrown away
/// and recovered.  Because throw-away and recovery have the exact same network round-trip
/// structure as the recovery procedure does, this allows us to re-use exactly one code path for
/// both.  That code path can then be well-tested because any contention state gets exercised from
/// the perspective of initialization.
pub(crate) struct OnceLogWriter<
    P: FragmentPointer = (FragmentSeqNo, LogPosition),
    FP: FragmentPublisher<FragmentPointer = P> = BatchManager<P, S3FragmentUploader>,
    MP: ManifestPublisher<P> = ManifestManager,
> {
    /// LogWriterOptions are fixed at log creation time.
    /// LogWriter is intentionally cheap to construct and destroy.
    /// Reopen the log to change the options.
    options: LogWriterOptions,
    /// One batch is active per epoch. Failed publication closes the epoch.
    failed_publication: OnceLock<Fragment>,
    /// True iff the log is done.
    done: AtomicBool,
    /// Signalled when the last flusher or in-flight append releases this epoch.
    closed: Arc<tokio::sync::Notify>,
    /// ManifestManager coordinates updates to the manifest.
    manifest_manager: MP,
    /// BatchManager coordinates batching writes to the log.
    batch_manager: FP,
    /// Optional object attributes for fragment uploads.
    fragment_attributes: Option<Attributes>,
}

impl<P: FragmentPointer, FP: FragmentPublisher<FragmentPointer = P>, MP: ManifestPublisher<P>>
    OnceLogWriter<P, FP, MP>
{
    async fn open(
        options: LogWriterOptions,
        batch_manager: FP,
        mut manifest_manager: MP,
        fragment_attributes: Option<Attributes>,
    ) -> Result<Arc<Self>, Error> {
        let done = AtomicBool::new(false);
        manifest_manager.recover().await?;
        let this = Arc::new(Self {
            options,
            failed_publication: OnceLock::new(),
            done,
            closed: Arc::default(),
            manifest_manager,
            batch_manager,
            fragment_attributes,
        });
        let that = Arc::downgrade(&this);
        let _flusher = tokio::task::spawn(async move {
            loop {
                let Some(that) = that.upgrade() else {
                    break;
                };
                if !that.done.load(std::sync::atomic::Ordering::Relaxed) {
                    that.batch_manager.wait_for_writable().await;
                    match that.batch_manager.take_work(&that.manifest_manager).await {
                        Ok(Some((pointer, required_fragment_start, work))) => {
                            Arc::clone(&that)
                                .append_batch(pointer, required_fragment_start, work)
                                .await;
                        }
                        Ok(None) => {
                            let sleep_for = that.batch_manager.until_next_time();
                            drop(that);
                            tokio::time::sleep(sleep_for).await;
                        }
                        Err(err) => {
                            let sleep_for = that.batch_manager.until_next_time();
                            drop(that);
                            tracing::error!("batch_manager.take_work: {:?}", err);
                            tokio::time::sleep(sleep_for).await;
                        }
                    }
                } else {
                    break;
                }
            }
        });
        Ok(this)
    }

    pub(crate) async fn open_for_read_only_and_stale_ops(
        options: LogWriterOptions,
        batch_manager: FP,
        manifest_manager: MP,
    ) -> Result<Arc<Self>, Error> {
        let done = AtomicBool::new(false);
        Ok(Arc::new(Self {
            options,
            failed_publication: OnceLock::new(),
            done,
            closed: Arc::default(),
            manifest_manager,
            batch_manager,
            fragment_attributes: None,
        }))
    }

    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
        self.manifest_manager.manifest_and_witness().await
    }

    fn shutdown(&self) {
        self.batch_manager.shutdown_prepare();
        self.manifest_manager.shutdown();
        self.done.store(true, std::sync::atomic::Ordering::Relaxed);
        self.batch_manager.shutdown_finish();
    }

    async fn close(self: Arc<Self>) -> Result<(), Error> {
        let closed = Arc::clone(&self.closed);
        self.shutdown();
        drop(self);
        // notify_one retains a permit even if we released the last reference.
        closed.notified().await;
        Ok(())
    }

    async fn append(
        self: &Arc<Self>,
        messages: Vec<Vec<u8>>,
        options: Option<AppendOptions>,
        pin: Option<FragmentPin>,
        permit: Permit,
    ) -> Result<LogPosition, Error> {
        if messages.is_empty() {
            return Err(Error::EmptyBatch);
        }
        let append_span = tracing::info_span!("append_span");
        let append_span_clone = append_span.clone();
        async move {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let mut work = AppendWork::new(messages, options, tx, append_span);
            work.permit = Some(permit);
            self.batch_manager.push_work(work, pin).await;
            // Let other ready producers enqueue before claiming the batch.
            // Keep the normal claim path for custom publishers and idle writers.
            if self.options.profile == crate::Profile::Throughput {
                tokio::task::yield_now().await;
            }
            match self.batch_manager.take_work(&self.manifest_manager).await {
                Ok(Some(work)) => {
                    let (pointer, required_fragment_start, work) = work;
                    {
                        tokio::task::spawn(Arc::clone(self).append_batch(
                            pointer,
                            required_fragment_start,
                            work,
                        ));
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::error!(error = %err, "batch manager failed");
                }
            }
            let span = tracing::info_span!("wait_for_durability");
            rx.instrument(span)
                .await
                .map_err(|_| Error::internal(file!(), line!()))?
        }
        .instrument(append_span_clone)
        .await
    }

    async fn append_batch(
        self: Arc<Self>,
        pointer: P,
        required_fragment_start: Option<LogPosition>,
        work: Vec<AppendWork>,
    ) {
        crate::metrics::batch("ordinary", work.iter().map(AppendWork::record_count).sum());
        let append_batch_span = tracing::info_span!("append_batch");
        let mut messages = Vec::with_capacity(work.len());
        let mut notifies = Vec::with_capacity(work.len());
        for work in work.into_iter() {
            let AppendWork {
                messages: work_messages,
                options: _,
                tx,
                span,
                permit,
            } = work;
            notifies.push((work_messages.len(), tx, permit));
            messages.extend(work_messages);
            // NOTE(rescrv):  This returns a context that returns a reference to the span, from
            // which we get a span context that we clone.  My initial read of this was to interpret
            // it as creating a span and that is not the case.
            span.add_link(append_batch_span.context().span().span_context().clone());
        }
        async move {
            if notifies.is_empty() {
                tracing::error!("somehow got empty messages");
                return;
            }
            match self
                .append_batch_internal(pointer, required_fragment_start, messages)
                .await
            {
                Ok(mut log_position) => {
                    for (num_messages, notify, _permit) in notifies.into_iter() {
                        if notify.send(Ok(log_position)).is_err() {
                            // TODO(rescrv):  Counter this.
                        }
                        log_position += num_messages;
                    }
                }
                Err(e) => {
                    for (_, notify, _permit) in notifies.into_iter() {
                        if notify.send(Err(e.clone())).is_err() {
                            // TODO(rescrv):  Counter this.
                        }
                    }
                }
            }
        }
        .instrument(append_batch_span)
        .await
    }

    #[tracing::instrument(skip(self, pointer, messages))]
    async fn append_batch_internal(
        &self,
        pointer: P,
        required_fragment_start: Option<LogPosition>,
        messages: Vec<Vec<u8>>,
    ) -> Result<LogPosition, Error> {
        assert!(!messages.is_empty());
        let messages_len = messages.len();
        let epoch_micros = now_micros();
        let upload_result = self
            .batch_manager
            .upload_fragment(
                &pointer,
                messages,
                self.fragment_attributes.clone(),
                epoch_micros,
            )
            .await
            .inspect_err(|_| {
                self.shutdown();
            })?;
        let log_position = self
            .manifest_manager
            .publish_fragment(
                &pointer,
                &upload_result.path,
                messages_len as u64,
                upload_result.num_bytes as u64,
                upload_result.setsum,
                required_fragment_start,
            )
            .await
            .map_err(|error| {
                // The fragment is already stored. Even if snapshot creation
                // failed, recovery can publish it. Never replay these records.
                tracing::warn!(%error, "publication failed after fragment creation");
                if let Some(start) = pointer.fragment_start() {
                    let _ = self.failed_publication.set(Fragment {
                        path: upload_result.path,
                        seq_no: pointer.identifier(),
                        start,
                        limit: start + messages_len,
                        num_bytes: upload_result.num_bytes as u64,
                        setsum: upload_result.setsum,
                    });
                }
                self.shutdown();
                Error::LogContentionDurable
            })?;
        // Record the records/batches written.
        self.batch_manager.finish_write().await;
        Ok(log_position)
    }

    /// Perform phase 0 of garbage collection.
    ///
    /// Transition any existing gc/GARBAGE state back to empty without deleting queued garbage.
    ///
    #[tracing::instrument(skip(self, _options))]
    pub(crate) async fn garbage_collect_phase0_reset_garbage(
        &self,
        _options: &GarbageCollectionOptions,
    ) -> Result<(), Error> {
        let Some((garbage, e_tag)) =
            Garbage::load(&self.options.throttle_manifest, &self.batch_manager).await?
        else {
            return Ok(());
        };
        if garbage.is_empty() {
            return Ok(());
        }
        let Some(e_tag) = e_tag.as_ref() else {
            return Err(Error::GarbageCollection(
                "loaded garbage without e_tag".to_string(),
            ));
        };
        self.batch_manager
            .reset_garbage(&self.options.throttle_manifest, e_tag)
            .await
    }

    /// Perform phase 1 of garbage collection.
    ///
    /// Pre-condition:  manifest/MANIFEST exists.
    ///
    /// Post-condition:
    /// - gc/GARBAGE exists as a non-empty file.
    /// - snapshots created by gc/GARBAGE get created.
    ///
    /// Returns true if there is garbage to collect.
    #[tracing::instrument(skip(self, options))]
    pub(crate) async fn garbage_collect_phase1_compute_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<bool, Error> {
        Ok(self
            .prepare_garbage(options, keep_at_least)
            .await?
            .is_some())
    }

    async fn checked_manifest(&self) -> Result<Manifest, Error> {
        let (manifest, _) = self
            .manifest_manager
            .manifest_load()
            .await?
            .ok_or(Error::UninitializedLog)?;
        manifest.scrub()?;
        Ok(manifest)
    }

    // Only the published lower bound proves a slot can never be recovered.
    // The setsum covers records but not initial_seq_no. Cross-check it with
    // the first retained fragment, following the left edge of the tree.
    async fn first_retained_seq_no(&self) -> Result<FragmentSeqNo, Error> {
        let manifest = self.checked_manifest().await?;
        let limit = manifest.initial_seq_no.unwrap_or(FragmentSeqNo::BEGIN);
        if limit <= FragmentSeqNo::BEGIN {
            return Ok(FragmentSeqNo::BEGIN);
        }
        let offset = manifest.initial_offset.ok_or_else(|| {
            Error::CorruptManifest("missing initial offset for retired fragments".into())
        })?;
        let mut pointer = manifest.snapshots.first().cloned();
        let mut first = manifest.fragments.first().cloned();
        while let Some(ptr) = pointer {
            let snapshot = self
                .manifest_manager
                .snapshot_load(&ptr)
                .await?
                .ok_or_else(|| Error::CorruptManifest("missing first retained snapshot".into()))?;
            snapshot.validate_for(&ptr)?;
            pointer = snapshot.snapshots.first().cloned();
            first = snapshot.fragments.first().cloned();
        }
        // If GC collected everything, the bound is the next recoverable slot.
        if first.is_some_and(|frag| frag.seq_no != limit || frag.start != offset) {
            return Err(Error::CorruptManifest(
                "retention boundary disagrees with first fragment".into(),
            ));
        }
        Ok(limit)
    }

    async fn cleanup_retired_fragment(&self, seq: FragmentSeqNo) -> Result<(), Error> {
        if seq >= FragmentSeqNo::BEGIN && seq < self.first_retained_seq_no().await? {
            let path = crate::prefixed_fragment_path(self.batch_manager.prefix(), seq);
            self.batch_manager
                .storage()
                .delete_many(&[path])
                .await
                .map_err(Arc::new)?;
        }
        Ok(())
    }

    pub(crate) async fn cleanup_retired_fragments(&self) -> Result<usize, Error> {
        let limit = self.first_retained_seq_no().await?;
        if limit == FragmentSeqNo::BEGIN {
            return Ok(0);
        }
        let storage = self.batch_manager.storage();
        let prefix = self.batch_manager.prefix();
        let mut keys = storage
            .list_retired_candidates(prefix, limit)
            .await
            .map_err(Arc::new)?;
        let mut batch = Vec::with_capacity(DELETE_BATCH_SIZE);
        let mut count = 0;
        while let Some(key) = keys.try_next().await.map_err(Arc::new)? {
            let Some(seq) = crate::parse_fragment_path(&key) else {
                continue;
            };
            // Parsing checks the basename only. Exclude nested logs, wrong
            // buckets and any other noncanonical spelling.
            if !(FragmentSeqNo::BEGIN..limit).contains(&seq)
                || key != crate::prefixed_fragment_path(prefix, seq)
            {
                continue;
            }
            batch.push(key);
            count += 1;
            if batch.len() == DELETE_BATCH_SIZE {
                storage.delete_many(&batch).await.map_err(Arc::new)?;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            storage.delete_many(&batch).await.map_err(Arc::new)?;
        }
        Ok(count)
    }

    async fn garbage_already_applied(&self, garbage: &Garbage) -> Result<bool, Error> {
        let manifest = self.checked_manifest().await?;
        Ok(manifest.garbage_applied(garbage))
    }

    /// Return the actual retention boundary of the plan we agreed to publish.
    #[tracing::instrument(level = "debug", skip_all)]
    async fn prepare_garbage(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<Option<LogPosition>, Error> {
        let cutoff = self.garbage_collection_cutoff().await?;
        let cutoff = if let Some(keep_at_least) = keep_at_least {
            keep_at_least.min(cutoff)
        } else {
            cutoff
        };
        let mut attempts = 0;
        loop {
            attempts += 1;
            if attempts > 3 {
                return Err(Error::LogContentionFailure);
            }
            let e_tag =
                match Garbage::load(&self.options.throttle_manifest, &self.batch_manager).await? {
                    None => None,
                    Some((garbage, tag)) if garbage.is_empty() => tag,
                    Some((garbage, tag)) => {
                        // A previous plan may predate a stricter cursor or keep_at_least.
                        // Finish its deletes only if its manifest update already committed.
                        let reusable = if garbage.first_to_keep > cutoff {
                            self.garbage_already_applied(&garbage).await?
                        } else {
                            self.manifest_manager
                                .garbage_applies_cleanly(&garbage)
                                .await?
                        };
                        if reusable {
                            tracing::debug!(name: "gc_reuse", "resuming saved GC plan");
                            return Ok(Some(garbage.first_to_keep));
                        }
                        let tag = tag.ok_or_else(|| {
                            Error::GarbageCollection("non-empty garbage without ETag".into())
                        })?;
                        tracing::info!(name: "gc_replan", "recomputing stale GC plan");
                        self.batch_manager
                            .reset_garbage(&self.options.throttle_manifest, &tag)
                            .await?;
                        continue;
                    }
                };
            let garbage = self
                .manifest_manager
                .compute_garbage(options, cutoff)
                .await?;
            let Some(garbage) = garbage else {
                return Ok(None);
            };
            match garbage
                .install(
                    &self.manifest_manager,
                    &self.batch_manager,
                    &self.options.throttle_manifest,
                    e_tag.as_ref(),
                )
                .await
            {
                Ok(_) => return Ok(Some(garbage.first_to_keep)),
                Err(Error::LogContentionFailure)
                | Err(Error::LogContentionRetry)
                | Err(Error::LogContentionDurable) => {}
                Err(err) => {
                    tracing::error!(error =% err, "could not install garbage");
                    return Err(err);
                }
            };
        }
    }

    async fn pending_garbage(&self) -> Result<Option<(Garbage, ETag)>, Error> {
        let Some((garbage, tag)) =
            Garbage::load(&self.options.throttle_manifest, &self.batch_manager).await?
        else {
            return Ok(None);
        };
        if garbage.is_empty() {
            return Ok(None);
        }
        let tag =
            tag.ok_or_else(|| Error::GarbageCollection("loaded garbage without e_tag".into()))?;
        Ok(Some((garbage, tag)))
    }

    /// Perform phase 2 of garbage collection.
    ///
    /// Pre-conditions:
    /// - manifest/MANIFEST exists.
    /// - gc/GARBAGE exists.
    ///
    /// Post-condition:
    /// - contents of gc/GARBAGE are removed from manifest/MANIFEST.
    #[tracing::instrument(skip(self, _options))]
    async fn garbage_collect_phase2_update_manifest(
        &self,
        _options: &GarbageCollectionOptions,
        prepared_bound: Option<LogPosition>,
    ) -> Result<Option<(Garbage, ETag)>, Error> {
        let Some((garbage, tag)) = self.pending_garbage().await? else {
            return Ok(None);
        };
        // Another collector may have replaced our plan between phases.
        if prepared_bound.is_some_and(|bound| garbage.first_to_keep > bound) {
            return Err(Error::GarbageCollectionPrecondition(
                garbage.fragments_to_drop_limit.into(),
            ));
        }
        self.manifest_manager
            .apply_garbage(garbage.clone())
            .await
            .inspect_err(|err| {
                if let Error::GarbageCollectionPrecondition(reason) = err {
                    tracing::debug!(?reason, "garbage collection plan no longer applies");
                }
            })?;
        Ok(Some((garbage, tag)))
    }

    /// Perform phase 3 of garbage collection.
    ///
    /// Pre-conditions:
    /// - manifest/MANIFEST exists
    /// - gc/GARBAGE exists
    /// - manifest/MANIFEST does not reference any part of gc/GARBAGE
    ///
    /// Post-condition:
    /// - Retired files are deleted. The saved plan is cleared only if
    ///   its ETag still matches.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn garbage_collect_phase3_delete_garbage(
        &self,
        options: &GarbageCollectionOptions,
        applied: Option<(Garbage, ETag)>,
    ) -> Result<(), Error> {
        let exp_backoff: ExponentialBackoff = options.throttle.into();
        let start = Instant::now();
        let (garbage, e_tag, manifest) = if let Some((garbage, tag)) = applied {
            // Phase 2 acknowledged this exact plan. A published retention
            // boundary never retreats, so the stable view can prove the
            // deletion safe even if another writer has since advanced it.
            let manifest = self.manifest_and_witness().await?.manifest;
            manifest.scrub()?;
            (garbage, tag, manifest)
        } else {
            // On restart a successor may have staged an unpublished plan.
            // Check the persisted bounds for the exact deletion list we read.
            let Some((garbage, tag)) = self.pending_garbage().await? else {
                return Ok(());
            };
            (garbage, tag, self.checked_manifest().await?)
        };
        if !manifest.garbage_applied(&garbage) {
            return Err(Error::GarbageCollectionPrecondition(
                garbage.fragments_to_drop_limit.into(),
            ));
        }
        let storage = self.batch_manager.storage();
        let delete_batch = |batch: Vec<String>| {
            let exp_backoff = exp_backoff.clone();
            let storage = storage.clone();
            async move {
                loop {
                    match storage.delete_many(&batch).await {
                        Ok(()) => {
                            crate::metrics::progress("gc", batch.len());
                            break;
                        }
                        Err(err) => {
                            tracing::error!("could not cleanup garbage: {err:?}");
                            if start.elapsed() > Duration::from_secs(600) {
                                tracing::error!(
                                    "could not cleanup garbage within 10 minutes, returning"
                                );
                                return Err(Error::StorageError(Arc::new(err)));
                            }
                            let mut backoff = exp_backoff.next();
                            if backoff > Duration::from_secs(600) {
                                backoff = Duration::from_secs(600);
                            }
                            tokio::time::sleep(backoff).await;
                        }
                    }
                }
                Ok(())
            }
        };
        let prefix = self.batch_manager.prefix();
        // A failed or cancelled batch leaves the plan for recovery.
        // Never reset it until every batch has acknowledged deletion.
        futures::stream::iter(garbage.prefixed_paths_to_delete(prefix))
            .chunks(DELETE_BATCH_SIZE)
            .map(Ok)
            .try_for_each(delete_batch)
            .instrument(tracing::debug_span!("gc_delete_objects"))
            .await?;
        self.batch_manager
            .reset_garbage(&self.options.throttle_manifest, &e_tag)
            .instrument(tracing::debug_span!("gc_reset"))
            .await?;
        Ok(())
    }

    #[tracing::instrument(skip(self))]
    pub(crate) async fn garbage_collect(
        &self,
        options: &GarbageCollectionOptions,
        keep_at_least: Option<LogPosition>,
    ) -> Result<(), Error> {
        let Some(bound) = self.prepare_garbage(options, keep_at_least).await? else {
            return Ok(());
        };
        if let Some(plan) = self
            .garbage_collect_phase2_update_manifest(options, Some(bound))
            .await?
        {
            self.garbage_collect_phase3_delete_garbage(options, Some(plan))
                .await?;
        }
        Ok(())
    }

    // NOTE(rescrv): Garbage collection cutoff is responsible for determining the crucial amount of
    // how much to garbage collect.  If there are no cursors, it must bail with an error.
    async fn garbage_collection_cutoff(&self) -> Result<LogPosition, Error> {
        let storage = Arc::new(self.batch_manager.storage().clone());
        let prefix = self.batch_manager.prefix().to_owned();
        let cursors = CursorStore::new(
            CursorStoreOptions::default(),
            storage,
            prefix,
            "garbage_collection_cutoff".to_string(),
        );
        // This will be None if there are no cursors, upholding the function invariant.
        let mut collect_up_to = None;
        for cursor_name in cursors.list().await? {
            let witness = cursors.load(&cursor_name).await?;
            let Some(cursor) = witness.map(|w| w.cursor) else {
                return Err(Error::LogContentionFailure);
            };
            if cursor.position <= collect_up_to.unwrap_or(cursor.position) {
                collect_up_to = Some(cursor.position);
            }
        }
        // Also consider the intrinsic cursor stored in the manifest backend.
        if let Some(intrinsic) = self.manifest_manager.load_intrinsic_cursor().await? {
            if intrinsic <= collect_up_to.unwrap_or(intrinsic) {
                collect_up_to = Some(intrinsic);
            }
        }
        let Some(collect_up_to) = collect_up_to else {
            return Err(Error::NoSuchCursor(
                "there is no cursor for this log".to_string(),
            ));
        };
        Ok(collect_up_to)
    }
}

impl<P: FragmentPointer, FP: FragmentPublisher<FragmentPointer = P>, MP: ManifestPublisher<P>> Drop
    for OnceLogWriter<P, FP, MP>
{
    fn drop(&mut self) {
        self.shutdown();
        self.closed.notify_one();
    }
}

/// Returns the current epoch time in microseconds.
pub fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_micros() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Setsum, Snapshot, SnapshotPointer};
    use std::collections::VecDeque;

    struct TestFragmentFactory;

    struct TestFragmentPublisher;

    struct TestFragmentConsumer;

    struct TestFragmentUploader;

    #[async_trait::async_trait]
    impl crate::FragmentUploader<(FragmentSeqNo, LogPosition)> for TestFragmentUploader {
        async fn upload_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _messages: Vec<Vec<u8>>,
            _fragment_attributes: Option<Attributes>,
            _epoch_micros: u64,
        ) -> Result<crate::interfaces::UploadResult, Error> {
            unreachable!("upload_fragment is not used in this test")
        }

        fn storage(&self) -> &crate::storage::Storage {
            unreachable!("storage is not used in this test")
        }

        fn prefix(&self) -> &str {
            unreachable!("prefix is not used in this test")
        }
    }

    #[async_trait::async_trait]
    impl crate::FragmentManagerFactory for TestFragmentFactory {
        type FragmentPointer = (FragmentSeqNo, LogPosition);
        type Publisher = TestFragmentPublisher;
        type Consumer = TestFragmentConsumer;
        type Uploader = TestFragmentUploader;

        async fn make_publisher(&self) -> Result<Self::Publisher, Error> {
            Ok(TestFragmentPublisher)
        }

        async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
            Ok(TestFragmentConsumer)
        }

        async fn make_fragment_uploader(&self) -> Result<Self::Uploader, Error> {
            Ok(TestFragmentUploader)
        }

        fn write_options(&self) -> LogWriterOptions {
            LogWriterOptions::default()
        }
    }

    #[async_trait::async_trait]
    impl crate::FragmentPublisher for TestFragmentPublisher {
        type FragmentPointer = (FragmentSeqNo, LogPosition);

        async fn acquire_fragment_pin(
            &self,
            _reserved_bytes: usize,
        ) -> Result<crate::FragmentPin, Error> {
            unreachable!("acquire_fragment_pin is not used in this test")
        }

        async fn push_work(&self, _work: crate::AppendWork, _pin: Option<crate::FragmentPin>) {
            unreachable!("push_work is not used in this test")
        }

        async fn take_work(
            &self,
            _manifest_manager: &(dyn crate::ManifestPublisher<Self::FragmentPointer> + Sync),
        ) -> Result<
            Option<(
                Self::FragmentPointer,
                Option<LogPosition>,
                Vec<crate::AppendWork>,
            )>,
            Error,
        > {
            unreachable!("take_work is not used in this test")
        }

        async fn finish_write(&self) {
            unreachable!("finish_write is not used in this test")
        }

        async fn wait_for_writable(&self) {
            unreachable!("wait_for_writable is not used in this test")
        }

        fn until_next_time(&self) -> Duration {
            unreachable!("until_next_time is not used in this test")
        }

        async fn upload_fragment(
            &self,
            _pointer: &Self::FragmentPointer,
            _messages: Vec<Vec<u8>>,
            _fragment_attributes: Option<Attributes>,
            _epoch_micros: u64,
        ) -> Result<crate::interfaces::UploadResult, Error> {
            unreachable!("upload_fragment is not used in this test")
        }

        async fn read_json_file(
            &self,
            _path: &str,
        ) -> Result<(Arc<Vec<u8>>, Option<crate::storage::ETag>), Error> {
            unreachable!("read_json_file is not used in this test")
        }

        fn storage(&self) -> &crate::storage::Storage {
            unreachable!("storage is not used in this test")
        }

        fn prefix(&self) -> &str {
            unreachable!("prefix is not used in this test")
        }

        fn shutdown_prepare(&self) {}

        fn shutdown_finish(&self) {}

        async fn write_garbage(
            &self,
            _options: &crate::ThrottleOptions,
            _existing: Option<&crate::storage::ETag>,
            _garbage: &Garbage,
        ) -> Result<Option<crate::storage::ETag>, Error> {
            unreachable!("write_garbage is not used in this test")
        }

        async fn reset_garbage(
            &self,
            _options: &crate::ThrottleOptions,
            _e_tag: &crate::storage::ETag,
        ) -> Result<(), Error> {
            unreachable!("reset_garbage is not used in this test")
        }
    }

    #[async_trait::async_trait]
    impl crate::FragmentConsumer for TestFragmentConsumer {
        async fn read_bytes(&self, _path: &str) -> Result<Arc<Vec<u8>>, Error> {
            unreachable!("read_bytes is not used in this test")
        }

        async fn parse_records(
            &self,
            _bytes: &[u8],
            _starting_log_position: LogPosition,
        ) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
            unreachable!("parse_records is not used in this test")
        }

        async fn parse_records_fast(
            &self,
            _bytes: &[u8],
            _starting_log_position: LogPosition,
        ) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
            unreachable!("parse_records_fast is not used in this test")
        }

        async fn read_fragment(
            &self,
            _path: &str,
            _fragment_first_log_position: LogPosition,
        ) -> Result<Option<Fragment>, Error> {
            unreachable!("read_fragment is not used in this test")
        }
    }

    struct TestManifestFactory {
        recover_results: Arc<Mutex<VecDeque<Result<(), Error>>>>,
        init_calls: Arc<Mutex<usize>>,
    }

    impl TestManifestFactory {
        fn new(recover_results: Vec<Result<(), Error>>) -> Self {
            Self {
                recover_results: Arc::new(Mutex::new(recover_results.into())),
                init_calls: Arc::new(Mutex::new(0)),
            }
        }
    }

    struct TestManifestPublisher {
        recover_results: Arc<Mutex<VecDeque<Result<(), Error>>>>,
    }

    struct TestManifestConsumer;

    #[async_trait::async_trait]
    impl crate::ManifestManagerFactory for TestManifestFactory {
        type FragmentPointer = (FragmentSeqNo, LogPosition);
        type Publisher = TestManifestPublisher;
        type Consumer = TestManifestConsumer;

        async fn init_manifest(&self, _manifest: &Manifest) -> Result<(), Error> {
            *self.init_calls.lock().unwrap() += 1;
            Ok(())
        }

        async fn open_publisher(&self) -> Result<Self::Publisher, Error> {
            Ok(TestManifestPublisher {
                recover_results: Arc::clone(&self.recover_results),
            })
        }

        async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
            Ok(TestManifestConsumer)
        }
    }

    #[async_trait::async_trait]
    impl crate::ManifestPublisher<(FragmentSeqNo, LogPosition)> for TestManifestPublisher {
        async fn recover(&mut self) -> Result<(), Error> {
            self.recover_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(()))
        }

        async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
            unreachable!("manifest_and_witness is not used in this test")
        }

        fn assign_timestamp(&self, _record_count: usize) -> Option<(FragmentSeqNo, LogPosition)> {
            unreachable!("assign_timestamp is not used in this test")
        }

        async fn publish_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _path: &str,
            _messages_len: u64,
            _num_bytes: u64,
            _setsum: Setsum,
            _required_fragment_start: Option<LogPosition>,
        ) -> Result<LogPosition, Error> {
            unreachable!("publish_fragment is not used in this test")
        }

        async fn garbage_applies_cleanly(&self, _garbage: &Garbage) -> Result<bool, Error> {
            unreachable!("garbage_applies_cleanly is not used in this test")
        }

        async fn apply_garbage(&self, _garbage: Garbage) -> Result<(), Error> {
            unreachable!("apply_garbage is not used in this test")
        }

        async fn compute_garbage(
            &self,
            _options: &GarbageCollectionOptions,
            _first_to_keep: LogPosition,
        ) -> Result<Option<Garbage>, Error> {
            unreachable!("compute_garbage is not used in this test")
        }

        async fn snapshot_load(
            &self,
            _pointer: &SnapshotPointer,
        ) -> Result<Option<Snapshot>, Error> {
            unreachable!("snapshot_load is not used in this test")
        }

        async fn snapshot_install(&self, _snapshot: &Snapshot) -> Result<SnapshotPointer, Error> {
            unreachable!("snapshot_install is not used in this test")
        }

        async fn manifest_head(&self, _witness: &crate::ManifestWitness) -> Result<bool, Error> {
            unreachable!("manifest_head is not used in this test")
        }

        async fn manifest_load(&self) -> Result<Option<(Manifest, crate::ManifestWitness)>, Error> {
            unreachable!("manifest_load is not used in this test")
        }

        fn shutdown(&self) {}

        async fn destroy(&self) -> Result<(), Error> {
            unreachable!("destroy is not used in this test")
        }

        async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
            unreachable!("load_intrinsic_cursor is not used in this test")
        }
    }

    #[async_trait::async_trait]
    impl crate::ManifestConsumer<(FragmentSeqNo, LogPosition)> for TestManifestConsumer {
        async fn snapshot_load(
            &self,
            _pointer: &SnapshotPointer,
        ) -> Result<Option<Snapshot>, Error> {
            unreachable!("snapshot_load is not used in this test")
        }

        async fn manifest_head(&self, _witness: &crate::ManifestWitness) -> Result<bool, Error> {
            unreachable!("manifest_head is not used in this test")
        }

        async fn manifest_load(&self) -> Result<Option<(Manifest, crate::ManifestWitness)>, Error> {
            unreachable!("manifest_load is not used in this test")
        }

        async fn update_intrinsic_cursor(
            &self,
            _position: LogPosition,
            _epoch_us: u64,
            _writer: &str,
            _allow_rollback: bool,
        ) -> Result<Option<crate::CursorWitness>, Error> {
            unreachable!("update_intrinsic_cursor is not used in this test")
        }

        async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
            unreachable!("load_intrinsic_cursor is not used in this test")
        }
    }

    #[tokio::test]
    async fn open_or_initialize_returns_last_retryable_error() {
        let manifest_factory = TestManifestFactory::new(vec![
            Err(Error::UninitializedLog),
            Err(Error::UninitializedLog),
            Err(Error::UninitializedLog),
        ]);

        let err = LogWriter::open_or_initialize(
            LogWriterOptions::default(),
            "test-writer",
            TestFragmentFactory,
            manifest_factory,
            None,
        )
        .await
        .expect_err("open_or_initialize should return the last retryable error");

        assert!(
            matches!(err, Error::UninitializedLog),
            "expected UninitializedLog, got {err:?}"
        );
    }
}
