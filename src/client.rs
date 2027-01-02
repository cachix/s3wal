use std::sync::Arc;

use object_store::ObjectStore;

use crate::low_level::{create_s3_factories, LogReader, LogWriterOptions, S3LogWriter, Storage};
use crate::{
    CursorStore, Error, LogPosition, PreparedGarbage, Profile, ReceiptCompactionOptions,
    RecordStream, StorageFormat,
};

/// Open or create a log with the default profile and a generated writer ID.
/// Use [builder] to customize the writer or require an existing log.
pub async fn open(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Writer, Error> {
    builder(store, prefix).open().await
}

/// Open an existing log for replay. This only reads the manifest. It never
/// initializes a log or recovers unpublished uploads.
pub async fn open_reader(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Reader, Error> {
    crate::storage::validate_prefix(prefix)?;
    let reader = LogReader::open_classic(
        Default::default(),
        Arc::new(Storage::new(store)),
        prefix.to_owned(),
    )
    .await?;
    reader.manifest().await?.ok_or(Error::UninitializedLog)?;
    Ok(Reader(reader))
}

/// Configure a writer for a single log prefix.
pub fn builder(store: Arc<dyn ObjectStore>, prefix: &str) -> Builder {
    Builder {
        store,
        prefix: prefix.to_owned(),
        writer_id: None,
        profile: Profile::default(),
    }
}

/// Writer configuration. Cloning the builder shares the object store.
/// Each open generates a new ID unless [Self::writer_id] was set.
#[derive(Clone, Debug)]
#[must_use]
pub struct Builder {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    writer_id: Option<String>,
    profile: Profile,
}

impl Builder {
    /// Label writes and cursor updates. Use append keys for deduplication.
    pub fn writer_id(mut self, id: impl Into<String>) -> Self {
        self.writer_id = Some(id.into());
        self
    }

    /// Choose how this writer batches requests. Defaults to [Profile::Latency].
    pub fn profile(mut self, profile: Profile) -> Self {
        self.profile = profile;
        self
    }

    /// Open the log or initialize it if missing.
    pub async fn open(self) -> Result<Writer, Error> {
        self.open_writer(true).await
    }

    /// Recover and open an existing log. A missing log returns
    /// [Error::UninitializedLog]. For read-only access use [open_reader].
    pub async fn open_existing(self) -> Result<Writer, Error> {
        self.open_writer(false).await
    }

    async fn open_writer(self, create: bool) -> Result<Writer, Error> {
        crate::storage::validate_prefix(&self.prefix)?;
        let id = self
            .writer_id
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let options = LogWriterOptions::from(self.profile);
        let (fragments, manifests) = create_s3_factories(
            options.clone(),
            Default::default(),
            Arc::new(Storage::new(self.store)),
            self.prefix,
            id.clone(),
            Arc::new(()),
            Arc::new(()),
        );
        let writer = if create {
            S3LogWriter::open_or_initialize(options, &id, fragments, manifests, None).await?
        } else {
            S3LogWriter::open(options, &id, fragments, manifests, None).await?
        };
        Ok(Writer(writer))
    }
}

/// Published log state from a single manifest read.
/// The retained range is `oldest_position..next_position`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LogInfo {
    /// First retained position, equal to the end when the log is empty.
    pub oldest_position: LogPosition,
    /// Exclusive end of the published log.
    pub next_position: LogPosition,
    /// Format governing keyed retries during collection.
    pub storage_format: StorageFormat,
}

/// Read-only access to published records. Clones share a snapshot cache.
#[derive(Clone, Debug)]
pub struct Reader(LogReader);

impl Reader {
    /// Read both positions and the storage format from the same manifest.
    /// The snapshot does not pin records against garbage collection.
    pub async fn info(&self) -> Result<LogInfo, Error> {
        let manifest = self.0.manifest().await?.ok_or(Error::UninitializedLog)?;
        Ok(LogInfo {
            oldest_position: manifest.oldest_position(),
            next_position: manifest.next_position(),
            storage_format: manifest.storage_format(),
        })
    }

    /// The first position still available, or the end of an empty log.
    pub async fn oldest_position(&self) -> Result<LogPosition, Error> {
        self.0.oldest_position().await
    }

    /// The exclusive end of the currently published log.
    pub async fn next_position(&self) -> Result<LogPosition, Error> {
        self.0.next_position().await
    }

    /// Read the manifest to identify this log's retention semantics.
    pub async fn storage_format(&self) -> Result<StorageFormat, Error> {
        Ok(self
            .0
            .manifest()
            .await?
            .ok_or(Error::UninitializedLog)?
            .storage_format())
    }

    /// Replay from an inclusive position through the end seen on first poll.
    pub fn replay_from(&self, from: LogPosition) -> RecordStream {
        self.0.replay_from(from)
    }

    /// Resume at an inclusive checkpoint and follow new publications.
    pub fn tail_from(&self, from: LogPosition) -> RecordStream {
        self.0.tail_from(from)
    }

    /// Capture the current end and follow only later publications.
    pub async fn tail(&self) -> Result<RecordStream, Error> {
        self.0.tail().await
    }

    /// Continue with the underlying reader for scans, scrubbing or manifest access.
    pub fn into_low_level(self) -> LogReader {
        self.0
    }
}

/// A writer for one log. Share it through [Arc] to batch concurrent requests.
#[derive(Debug)]
pub struct Writer(S3LogWriter);

impl Writer {
    /// Read the same log without reopening it or making a storage request.
    pub fn reader(&self) -> Reader {
        Reader(self.0.stream_reader())
    }

    /// Access this log's named cursors. The store can outlive the writer.
    pub fn cursors(&self) -> CursorStore {
        self.0.cursors()
    }

    /// Append one record. Check [Error::retry_advice] before resubmitting.
    pub async fn append(&self, data: Vec<u8>) -> Result<LogPosition, Error> {
        self.0.append(data).await
    }

    /// Atomically append a nonempty batch. Returns the first position.
    pub async fn append_many(&self, records: Vec<Vec<u8>>) -> Result<LogPosition, Error> {
        self.0.append_many(records).await
    }

    /// Append once per key. Retry with the original key and bytes.
    pub async fn append_once(&self, key: &str, data: Vec<u8>) -> Result<LogPosition, Error> {
        self.0.append_once(key, data).await
    }

    /// Atomically append a nonempty batch under one key. Retry the whole
    /// batch in the original order. Returns the first position.
    pub async fn append_many_once(
        &self,
        key: &str,
        records: Vec<Vec<u8>>,
    ) -> Result<LogPosition, Error> {
        self.0.append_many_once(key, records).await
    }

    /// Append independently keyed records. Positions follow input order.
    /// On partial failure retry with the same keys and bytes.
    pub async fn append_keyed<K: AsRef<str>>(
        &self,
        entries: Vec<(K, Vec<u8>)>,
    ) -> Result<Vec<LogPosition>, Error> {
        self.0.append_keyed(entries).await
    }

    /// Replay from an inclusive position through the end seen on first poll.
    pub fn replay_from(&self, from: LogPosition) -> RecordStream {
        self.0.replay_from(from)
    }

    /// Resume at an inclusive checkpoint and follow new publications.
    pub fn tail_from(&self, from: LogPosition) -> RecordStream {
        self.0.tail_from(from)
    }

    /// Capture the current end and follow only later publications.
    pub async fn tail(&self) -> Result<RecordStream, Error> {
        self.0.tail().await
    }

    /// Retire complete fragments before the earliest cursor. Repeat after interruption.
    /// Returns [Error::NoSuchCursor] if no consumer has registered a checkpoint.
    pub async fn garbage_collect(&self) -> Result<(), Error> {
        self.0.garbage_collect(&Default::default(), None).await
    }

    /// Prepare a collection when readers need a grace period between publication
    /// and deletion. An optional bound protects records at and after that position.
    /// Otherwise use [Self::garbage_collect].
    pub async fn prepare_collection(
        &self,
        keep_at_least: Option<LogPosition>,
    ) -> Result<Option<PreparedGarbage>, Error> {
        self.0
            .garbage_collect_phase1_compute_garbage(&Default::default(), keep_at_least)
            .await
    }

    /// Recheck cursors and publish this plan before starting the grace period.
    pub async fn publish_collection(&self, plan: &PreparedGarbage) -> Result<(), Error> {
        self.0
            .garbage_collect_phase2_update_manifest(&Default::default(), plan)
            .await
    }

    /// Delete only the published plan for which the caller waited.
    pub async fn finish_collection(&self, plan: &PreparedGarbage) -> Result<(), Error> {
        self.0
            .garbage_collect_phase3_delete_garbage(&Default::default(), plan)
            .await
    }

    /// Sweep stale uploads below the persisted retention boundary.
    pub async fn cleanup_retired_fragments(&self) -> Result<usize, Error> {
        self.0.cleanup_retired_fragments().await
    }

    /// Archive completed keys. Returns the number of receipts submitted for retirement.
    pub async fn compact_receipts(&self) -> Result<usize, Error> {
        self.0.compact_receipts().await
    }

    /// Archive completed keys with a limit on concurrent page operations.
    pub async fn compact_receipts_with_options(
        &self,
        options: ReceiptCompactionOptions,
    ) -> Result<usize, Error> {
        self.0.compact_receipts_with_options(options).await
    }

    /// Reclaim abandoned receipt pages.
    pub async fn cleanup_receipt_archive(&self) -> Result<usize, Error> {
        self.0.cleanup_receipt_archive().await
    }

    /// Wait for earlier appends and detached uploads. Check each append's result separately.
    pub async fn flush(&self) -> Result<(), Error> {
        self.0.flush().await
    }

    /// Drain pending work and stop all shared references to this writer.
    pub async fn shutdown(&self) -> Result<(), Error> {
        self.0.shutdown().await
    }

    /// Drain admitted work as in [Self::shutdown], then consume the writer.
    /// Reconcile cancelled appends separately to determine their outcomes.
    pub async fn close(self) -> Result<(), Error> {
        self.0.close().await
    }

    /// Continue with the same writer for fragment pins and custom admission.
    pub fn into_low_level(self) -> S3LogWriter {
        self.0
    }
}
