use std::sync::Arc;

use crate::storage::{ETag, Storage, StorageError};
use setsum::Setsum;
use tracing::Level;

use crate::interfaces::{FragmentManagerFactory, FragmentPublisher, ManifestManagerFactory};
use crate::{
    fragment_path, parse_fragment_path, Error, Fragment, FragmentSeqNo, LogPosition,
    LogReaderOptions, LogWriterOptions, Manifest, ManifestAndWitness, ManifestRefresh, MarkDirty,
    Snapshot, SnapshotCache, SnapshotPointer, ThrottleOptions,
};

pub mod fragment_puller;
pub mod fragment_uploader;
pub mod manifest_manager;
pub mod manifest_reader;

pub use super::batch_manager::{upload_fragment, BatchManager};
pub use fragment_puller::S3FragmentPuller;
pub use fragment_uploader::S3FragmentUploader;
pub use manifest_manager::ManifestManager;
pub use manifest_reader::ManifestReader;

/// Creates S3 fragment and manifest manager factories.
///
/// This helper encapsulates the common factory setup logic, reducing boilerplate
/// when opening logs.
pub fn create_s3_factories(
    write: LogWriterOptions,
    read: LogReaderOptions,
    storage: Arc<Storage>,
    prefix: String,
    writer: String,
    mark_dirty: Arc<dyn MarkDirty>,
    snapshot_cache: Arc<dyn SnapshotCache>,
) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
    let fragment_manager_factory = S3FragmentManagerFactory {
        write: write.clone(),
        read: read.clone(),
        storage: Storage::clone(&*storage),
        prefix: prefix.clone(),
        mark_dirty: Arc::clone(&mark_dirty),
    };
    let manifest_manager_factory = S3ManifestManagerFactory {
        write,
        read,
        storage,
        prefix,
        writer,
        mark_dirty,
        snapshot_cache,
    };
    (fragment_manager_factory, manifest_manager_factory)
}

pub struct S3FragmentManagerFactory {
    pub write: LogWriterOptions,
    pub read: LogReaderOptions,
    pub storage: Storage,
    pub prefix: String,
    pub mark_dirty: Arc<dyn MarkDirty>,
}

impl S3FragmentManagerFactory {
    fn build_fragment_uploader(&self) -> S3FragmentUploader {
        S3FragmentUploader::new(
            self.storage.clone(),
            self.prefix.clone(),
            Arc::clone(&self.mark_dirty),
        )
    }

    pub(crate) fn build_fragment_puller(&self) -> S3FragmentPuller {
        S3FragmentPuller::new(
            self.read.clone(),
            Arc::new(self.storage.clone()),
            self.prefix.clone(),
        )
    }
}

#[async_trait::async_trait]
impl FragmentManagerFactory for S3FragmentManagerFactory {
    type FragmentPointer = (FragmentSeqNo, LogPosition);
    type Publisher = BatchManager<Self::FragmentPointer, S3FragmentUploader>;
    type Consumer = S3FragmentPuller;
    type Uploader = S3FragmentUploader;

    async fn make_publisher(&self) -> Result<Self::Publisher, Error> {
        crate::storage::validate_prefix(&self.prefix)?;
        let fragment_uploader = self.build_fragment_uploader();
        BatchManager::new(self.write.clone(), fragment_uploader)
            .ok_or_else(|| Error::internal(file!(), line!()))
    }

    async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
        crate::storage::validate_prefix(&self.prefix)?;
        Ok(self.build_fragment_puller())
    }

    async fn make_fragment_uploader(&self) -> Result<Self::Uploader, Error> {
        crate::storage::validate_prefix(&self.prefix)?;
        Ok(self.build_fragment_uploader())
    }

    fn write_options(&self) -> LogWriterOptions {
        self.write.clone()
    }
}

#[derive(Clone)]
pub struct S3ManifestManagerFactory {
    pub write: LogWriterOptions,
    pub read: LogReaderOptions,
    pub storage: Arc<Storage>,
    pub prefix: String,
    pub writer: String,
    pub mark_dirty: Arc<dyn MarkDirty>,
    pub snapshot_cache: Arc<dyn SnapshotCache>,
}

impl S3ManifestManagerFactory {
    pub(crate) fn build_manifest_reader(&self) -> ManifestReader {
        ManifestReader::new(
            self.read.clone(),
            Arc::clone(&self.storage),
            self.prefix.clone(),
            Arc::clone(&self.snapshot_cache),
        )
    }
}

#[async_trait::async_trait]
impl ManifestManagerFactory for S3ManifestManagerFactory {
    type FragmentPointer = (FragmentSeqNo, LogPosition);
    type Publisher = ManifestManager;
    type Consumer = ManifestReader;

    fn manifest_target(&self) -> (&Storage, &str) {
        (&self.storage, &self.prefix)
    }

    fn snapshot_options(&self) -> crate::SnapshotOptions {
        self.write.snapshot_manifest
    }

    async fn init_manifest(&self, manifest: &Manifest) -> Result<(), Error> {
        ManifestManager::initialize_from_manifest(
            &self.write,
            &self.storage,
            &self.prefix,
            manifest.clone(),
        )
        .await
    }

    async fn open_publisher(&self) -> Result<Self::Publisher, Error> {
        let mut manager = ManifestManager::new(
            self.write.throttle_manifest,
            self.write.snapshot_manifest,
            Arc::clone(&self.storage),
            self.prefix.clone(),
            self.writer.clone(),
            Arc::clone(&self.mark_dirty),
            Arc::clone(&self.snapshot_cache),
        )
        .await?;
        manager.refresh_before_recovery = self.write.refresh_before_recovery;
        Ok(manager)
    }

    async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
        crate::storage::validate_prefix(&self.prefix)?;
        Ok(self.build_manifest_reader())
    }
}

async fn snapshot_load(
    throttle: ThrottleOptions,
    storage: &Storage,
    prefix: &str,
    snapshot_cache: &dyn SnapshotCache,
    pointer: &SnapshotPointer,
) -> Result<Option<Snapshot>, Error> {
    let cached = match snapshot_cache.get(pointer).await {
        Ok(value) => value,
        Err(err) => {
            tracing::event!(Level::ERROR, name = "cache error", error =? err);
            None
        }
    };
    crate::metrics::event(if cached.is_some() {
        "snapshot_hit"
    } else {
        "snapshot_miss"
    });
    let snapshot = match cached {
        Some(snapshot) => Some(snapshot),
        None => uncached_snapshot_load(throttle, storage, prefix, pointer).await?,
    };
    if let Some(snapshot) = &snapshot {
        snapshot.validate_for(pointer)?;
        validate_paths(&snapshot.snapshots, &snapshot.fragments)?;
    }
    Ok(snapshot)
}

async fn uncached_snapshot_load(
    throttle: ThrottleOptions,
    storage: &Storage,
    prefix: &str,
    pointer: &SnapshotPointer,
) -> Result<Option<Snapshot>, Error> {
    let exp_backoff = crate::ExponentialBackoff::from(throttle);
    let mut retries = 0;
    let path = format!("{}/{}", prefix, pointer.path_to_snapshot);
    loop {
        tracing::trace!(name: "snapshot_get", "reading snapshot");
        match storage.get_with_e_tag(&path).await.map_err(Arc::new) {
            Ok((ref snapshot, _)) => {
                let snapshot: Snapshot = serde_json::from_slice(snapshot).map_err(|e| {
                    Error::CorruptManifest(format!("could not decode JSON snapshot: {e:?}"))
                })?;
                return Ok(Some(snapshot));
            }
            Err(err) => match &*err {
                StorageError::NotFound { path: _, source: _ } => return Ok(None),
                _ => {
                    if !exp_backoff.wait_for_read_retry(&mut retries).await {
                        return Err(Error::StorageError(err));
                    }
                }
            },
        }
    }
}

// Keep the version on the root object so an incompatible writer cannot
// silently publish a mixture of fragment formats under the same prefix.
#[derive(serde::Serialize, serde::Deserialize)]
enum StoredManifest<T> {
    #[serde(rename = "s3wal-v2")]
    V2(T),
    #[serde(rename = "s3wal-initializing")]
    Initializing(String),
}

async fn create_manifest_object(
    storage: &Storage,
    path: &str,
    payload: Vec<u8>,
) -> Result<Option<ETag>, Error> {
    match storage
        .put_bytes(path, payload, object_store::PutMode::Create.into())
        .await
    {
        Ok(tag) => Ok(tag),
        Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => {
            Err(Error::AlreadyInitialized)
        }
        Err(err) => Err(Arc::new(err).into()),
    }
}

/// Claim the same key as normal initialization. Never remove the marker on
/// failure: a delayed fragment PUT could otherwise seed another log.
pub(crate) struct ManifestReservation<'a> {
    storage: &'a Storage,
    path: String,
    tag: ETag,
}

impl<'a> ManifestReservation<'a> {
    pub(crate) async fn reserve(
        target: &'a impl ManifestManagerFactory,
        fragments: &impl FragmentPublisher,
    ) -> Result<Self, Error> {
        let (storage, prefix) = target.manifest_target();
        super::validate_log_target((storage, prefix), fragments)?;
        let path = crate::manifest::manifest_path(prefix);
        let marker = StoredManifest::<&Manifest>::Initializing(uuid::Uuid::new_v4().to_string());
        let payload = serde_json::to_vec(&marker).map_err(|_| Error::internal(file!(), line!()))?;
        let tag = create_manifest_object(storage, &path, payload)
            .await?
            .ok_or(Error::InitializationIncomplete)?;
        Ok(Self { storage, path, tag })
    }

    // A reserved log cannot recover orphan uploads. Only the importer can
    // replace the marker, and it has not attempted that update yet.
    pub(crate) fn upload_error(error: Error) -> Error {
        match error {
            Error::PublicationPending(_) | Error::LogContentionDurable => {
                Error::InitializationIncomplete
            }
            other => other,
        }
    }

    pub(crate) async fn publish(self, manifest: &Manifest) -> Result<(), Error> {
        self.storage
            .put_bytes(
                &self.path,
                encode_manifest(manifest)?,
                self.tag.update().into(),
            )
            .await
            .map_err(Arc::new)?;
        Ok(())
    }
}

// Paths and sequence numbers are not covered by the logical record checksum.
// Only follow the names the v2 writer would generate under this log prefix.
pub(crate) fn validate_paths(
    pointers: &[SnapshotPointer],
    fragments: &[Fragment],
) -> Result<(), Error> {
    for pointer in pointers {
        if pointer.path_to_snapshot != crate::unprefixed_snapshot_path(pointer.setsum) {
            return Err(Error::CorruptManifest("noncanonical snapshot path".into()));
        }
    }
    for fragment in fragments {
        if fragment.path != crate::unprefixed_fragment_path(fragment.seq_no) {
            return Err(Error::CorruptManifest(format!(
                "wrong path for fragment {}",
                fragment.seq_no
            )));
        }
    }
    Ok(())
}

fn validate_manifest(manifest: &Manifest) -> Result<(), Error> {
    if manifest
        .gc_plan_digest
        .as_deref()
        .is_some_and(|s| !crate::writer::valid_hash(s))
    {
        return Err(Error::CorruptManifest("invalid GC plan digest".into()));
    }
    if manifest
        .receipt_archive
        .as_deref()
        .is_some_and(|s| !crate::writer::valid_hash(s))
    {
        return Err(Error::CorruptManifest(
            "invalid receipt archive digest".into(),
        ));
    }
    manifest
        .scrub()
        .map_err(|e| Error::CorruptManifest(e.to_string()))?;
    validate_paths(&manifest.snapshots, &manifest.fragments)
}

pub(crate) fn encode_manifest(manifest: &Manifest) -> Result<Vec<u8>, Error> {
    validate_manifest(manifest)?;
    serde_json::to_vec(&StoredManifest::V2(manifest))
        .map_err(|e| Error::CorruptManifest(format!("could not encode JSON manifest: {e}")))
}

/// Decode a versioned manifest object as stored in the bucket.
pub fn decode_manifest(bytes: &[u8]) -> Result<Manifest, Error> {
    let stored = serde_json::from_slice(bytes).map_err(|e| {
        Error::CorruptManifest(format!("invalid or unsupported s3wal manifest: {e}"))
    })?;
    let StoredManifest::V2(manifest) = stored else {
        return Err(Error::InitializationIncomplete);
    };
    validate_manifest(&manifest)?;
    Ok(manifest)
}

/// Load the latest manifest from object storage.
pub async fn manifest_load(
    options: &ThrottleOptions,
    storage: &Storage,
    prefix: &str,
) -> Result<Option<(Manifest, ETag)>, Error> {
    crate::storage::validate_prefix(prefix)?;
    let exp_backoff = crate::ExponentialBackoff::from(*options);
    let mut retries = 0;
    let path = crate::manifest::manifest_path(prefix);
    loop {
        match storage.get_with_e_tag(&path).await.map_err(Arc::new) {
            Ok((ref manifest, e_tag)) => {
                let Some(e_tag) = e_tag else {
                    return Err(Error::CorruptManifest(format!(
                        "no ETag for manifest at {}",
                        path
                    )));
                };
                let manifest = decode_manifest(manifest)?;
                return Ok(Some((manifest, e_tag)));
            }
            Err(err) => match &*err {
                StorageError::NotFound { path: _, source: _ } => return Ok(None),
                _ => {
                    if !exp_backoff.wait_for_read_retry(&mut retries).await {
                        return Err(Error::StorageError(err));
                    }
                }
            },
        }
    }
}

/// Refresh a cached manifest with one conditional object-storage request.
pub async fn manifest_refresh(
    options: &ThrottleOptions,
    storage: &Storage,
    prefix: &str,
    e_tag: &ETag,
) -> Result<ManifestRefresh, Error> {
    crate::storage::validate_prefix(prefix)?;
    let exp_backoff = crate::ExponentialBackoff::from(*options);
    let mut retries = 0;
    let path = crate::manifest::manifest_path(prefix);
    loop {
        match storage
            .get_if_modified(&path, e_tag)
            .await
            .map_err(Arc::new)
        {
            Ok(None) => return Ok(ManifestRefresh::Unchanged),
            Ok(Some((manifest, new_e_tag))) => {
                let Some(new_e_tag) = new_e_tag else {
                    return Err(Error::CorruptManifest(format!(
                        "no ETag for manifest at {}",
                        path
                    )));
                };
                let manifest = decode_manifest(&manifest)?;
                return Ok(ManifestRefresh::Changed(Box::new(ManifestAndWitness {
                    manifest,
                    witness: new_e_tag,
                })));
            }
            Err(err) => match &*err {
                StorageError::NotFound { .. } => return Ok(ManifestRefresh::Missing),
                _ => {
                    if !exp_backoff.wait_for_read_retry(&mut retries).await {
                        return Err(Error::StorageError(err));
                    }
                }
            },
        }
    }
}

/// Fetch an encoded fragment.
pub async fn read_bytes(
    storage: &Storage,
    prefix: &str,
    path: &str,
) -> Result<Option<Arc<Vec<u8>>>, Error> {
    let path = fragment_path(prefix, path);
    match storage.get(&path).await.map_err(Arc::new) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) => {
            if matches!(&*err, StorageError::NotFound { .. }) {
                Ok(None)
            } else {
                Err(err.into())
            }
        }
    }
}

/// Validate and decode a stored fragment.
pub async fn parse_records(
    bytes: &[u8],
    starting_log_position: Option<LogPosition>,
) -> Result<(Setsum, Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
    let decoded = crate::fragment::decode(bytes, starting_log_position, true)?;
    Ok((
        decoded.setsum,
        decoded.records,
        bytes.len() as u64,
        decoded.timestamp,
    ))
}

/// Validate and decode a stored fragment without computing its logical setsum.
pub async fn parse_records_fast(
    bytes: &[u8],
    starting_log_position: Option<LogPosition>,
) -> Result<(Vec<(LogPosition, Vec<u8>)>, u64, u64), Error> {
    let decoded = crate::fragment::decode(bytes, starting_log_position, false)?;
    Ok((decoded.records, bytes.len() as u64, decoded.timestamp))
}

pub async fn read_fragment(
    storage: &Storage,
    prefix: &str,
    path: &str,
    starting_log_position: Option<LogPosition>,
) -> Result<Option<Fragment>, Error> {
    let seq_no = parse_fragment_path(path)
        .ok_or_else(|| Error::MissingFragmentSequenceNumber(path.to_string()))?;
    let Some(bytes) = read_bytes(storage, prefix, path).await? else {
        return Ok(None);
    };
    let (setsum, data, num_bytes, _) = parse_records(&bytes, starting_log_position).await?;
    let start = data[0].0;
    let limit = start + data.len();
    Ok(Some(Fragment {
        path: path.to_string(),
        seq_no,
        start,
        limit,
        num_bytes,
        setsum,
    }))
}

#[test]
fn writer_preserves_the_frozen_v2_manifest_fields() {
    let bytes = include_bytes!("../../../tests/fixtures/v2/manifest/MANIFEST");
    let manifest = decode_manifest(bytes).unwrap();
    let encoded = encode_manifest(&manifest).unwrap();
    let json = |bytes: &[u8]| serde_json::from_slice::<serde_json::Value>(bytes).unwrap();
    assert_eq!(json(&encoded), json(bytes));
}

#[test]
fn compaction_keeps_the_same_manifest_format() {
    let mut manifest = Manifest::new_empty("test");
    manifest.receipt_archive = Some("ab".repeat(32));
    let encoded = encode_manifest(&manifest).unwrap();
    let root: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(root["s3wal-v2"]["receipt_archive"], "ab".repeat(32));
    assert_eq!(decode_manifest(&encoded).unwrap(), manifest);
}
