use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::storage::{ETag, PutMode, PutOptions, Storage, StorageError};

use crate::{CursorStoreOptions, Error, LogPosition};

/// The well-known cursor name used for compaction offsets.
pub static INTRINSIC_CURSOR: CursorName = CursorName(Cow::Borrowed("compaction"));

/////////////////////////////////////////// CursorName ////////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, serde::Deserialize, serde::Serialize)]
#[serde(try_from = "String")]
pub struct CursorName(Cow<'static, str>);

impl TryFrom<String> for CursorName {
    type Error = &'static str;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        if Self::validate(&name) {
            Ok(Self(Cow::Owned(name)))
        } else {
            Err("expected a nonempty cursor name of ASCII letters, digits or underscores")
        }
    }
}

impl CursorName {
    /// Accept nonempty names made up of ASCII letters, digits and underscores.
    pub fn new(name: &str) -> Option<Self> {
        if Self::validate(name) {
            Some(Self(name.to_string().into()))
        } else {
            None
        }
    }

    pub fn is_valid(&self) -> bool {
        Self::validate(&self.0)
    }

    fn validate(name: &str) -> bool {
        !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    }
}

impl std::borrow::Borrow<str> for CursorName {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/////////////////////////////////////////// CursorWitness //////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CursorWitness {
    revision: String,
    cursor: Cursor,
}

impl CursorWitness {
    /// The checkpoint stored at this revision.
    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }
}

////////////////////////////////////////////// Cursor //////////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Cursor {
    pub position: LogPosition,
    pub epoch_us: u64,
    pub writer: String,
}

impl Cursor {
    /// Mark the first position this consumer still needs, using the current time.
    /// The cursor store fills in the writer ID on registration or update.
    pub fn at(position: LogPosition) -> Self {
        Self {
            position,
            epoch_us: crate::writer::now_micros(),
            writer: String::new(),
        }
    }
}

impl Default for Cursor {
    fn default() -> Self {
        Self {
            position: LogPosition::from_offset(1),
            epoch_us: 1,
            writer: "default-cursor".to_string(),
        }
    }
}

//////////////////////////////////////////// CursorStore ///////////////////////////////////////////

pub(crate) const REGISTRY_PATH: &str = "cursor/REGISTRY";

#[derive(Default, serde::Deserialize, serde::Serialize)]
struct Registry {
    cursors: BTreeMap<CursorName, CursorWitness>,
    reservation: Option<Reservation>,
    // Removing a cursor must not restore a previous content-based ETag.
    // Otherwise a delayed retry of its registration could recreate it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_removal: Option<String>,
}

// A collector can only publish against this exact manifest ETag. Any
// subsequent manifest write invalidates an abandoned reservation.
#[derive(serde::Deserialize, serde::Serialize)]
struct Reservation {
    manifest: ETag,
    first_to_keep: LogPosition,
}

impl Registry {
    fn cutoff(&self) -> Option<LogPosition> {
        self.cursors.values().map(|w| w.cursor.position).min()
    }
}

/// A conditional registry shared by all readers and the S3 collector.
/// Witnesses track individual readers across unrelated registry writes.
pub struct CursorStore {
    storage: Arc<Storage>,
    prefix: String,
    writer: String,
    semaphore: tokio::sync::Semaphore,
}

impl CursorStore {
    pub fn new(
        options: CursorStoreOptions,
        storage: Arc<Storage>,
        prefix: String,
        writer: String,
    ) -> Self {
        let permits = options
            .concurrency
            .get()
            .min(tokio::sync::Semaphore::MAX_PERMITS);
        let semaphore = tokio::sync::Semaphore::new(permits);
        Self {
            storage,
            prefix,
            writer,
            semaphore,
        }
    }

    fn path(&self) -> String {
        format!("{}/{REGISTRY_PATH}", self.prefix)
    }

    async fn read(&self) -> Result<(Registry, Option<ETag>), Error> {
        let (bytes, tag) = match self.storage.get_with_e_tag(&self.path()).await {
            Ok(data) => data,
            Err(StorageError::NotFound { .. }) => return Ok((Registry::default(), None)),
            Err(e) => return Err(Arc::new(e).into()),
        };
        let tag = tag.ok_or_else(|| Error::CorruptCursor("missing registry ETag".into()))?;
        let registry = serde_json::from_slice(&bytes)
            .map_err(|e| Error::CorruptCursor(format!("invalid cursor registry: {e}")))?;
        Ok((registry, Some(tag)))
    }

    // Only a conditional conflict is safe to retry. Re-read all cursors
    // and the reservation together before rebuilding the update.
    async fn write(&self, registry: &Registry, tag: Option<&ETag>) -> Result<bool, Error> {
        let data = serde_json::to_vec(registry)
            .map_err(|e| Error::CorruptCursor(format!("cannot encode cursor registry: {e}")))?;
        let mode = tag.map_or(PutMode::Create, ETag::update);
        match self
            .storage
            .put_bytes(&self.path(), data, PutOptions::from(mode))
            .await
        {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Err(Error::CorruptCursor("missing registry ETag".into())),
            Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => {
                Ok(false)
            }
            Err(e) => Err(Arc::new(e).into()),
        }
    }

    pub async fn load(&self, name: &CursorName) -> Result<Option<CursorWitness>, Error> {
        let _permit = self.semaphore.acquire().await.unwrap();
        Ok(self.read().await?.0.cursors.remove(name.0.as_ref()))
    }

    /// Register a reader. A conflicting GC reservation returns [`Error::Backoff`].
    /// Positions already retired return [`Error::GarbageCollected`].
    pub async fn init(&self, name: &CursorName, cursor: Cursor) -> Result<CursorWitness, Error> {
        self.put(name, cursor, None).await
    }

    /// Replace the witnessed revision. Moving backward has the same
    /// retention checks as [`Self::init`].
    pub async fn save(
        &self,
        name: &CursorName,
        cursor: &Cursor,
        witness: &CursorWitness,
    ) -> Result<CursorWitness, Error> {
        self.put(name, cursor.clone(), Some(witness)).await
    }

    /// Deregister a stopped reader, releasing its retention requirement.
    /// A missing cursor or a different revision fails with a storage
    /// precondition error. Removing the last cursor disables new collection
    /// until a reader registers again. An existing GC reservation still applies.
    pub async fn remove(&self, name: &CursorName, witness: &CursorWitness) -> Result<(), Error> {
        self.update(name, Some(witness), None).await
    }

    async fn put(
        &self,
        name: &CursorName,
        mut cursor: Cursor,
        expected: Option<&CursorWitness>,
    ) -> Result<CursorWitness, Error> {
        cursor.writer = self.writer.clone();
        let next = CursorWitness {
            revision: uuid::Uuid::new_v4().to_string(),
            cursor,
        };
        self.update(name, expected, Some(&next)).await?;
        Ok(next)
    }

    async fn update(
        &self,
        name: &CursorName,
        expected: Option<&CursorWitness>,
        next: Option<&CursorWitness>,
    ) -> Result<(), Error> {
        let _permit = self.semaphore.acquire().await.unwrap();
        for _ in 0..8 {
            let (mut registry, tag) = self.read().await?;
            let current = registry.cursors.get(name);
            if current.map(|w| &w.revision) != expected.map(|w| &w.revision) {
                let path = self.path();
                let error = if expected.is_some() {
                    StorageError::Precondition {
                        path,
                        source: "cursor witness changed".into(),
                    }
                } else {
                    StorageError::AlreadyExists {
                        path,
                        source: "cursor already exists".into(),
                    }
                };
                return Err(Arc::new(error).into());
            }
            if let Some(next) = next {
                let position = next.cursor.position;
                if current.is_none_or(|old| position < old.cursor.position) {
                    self.check_retention(&registry, position).await?;
                }
                registry.cursors.insert(name.clone(), next.clone());
            } else {
                registry.cursors.remove(name);
                registry.last_removal = Some(uuid::Uuid::new_v4().to_string());
            }
            if self.write(&registry, tag.as_ref()).await? {
                return Ok(());
            }
        }
        Err(Error::Backoff)
    }

    // New readers and rollbacks must respect committed and in-flight retirements.
    async fn check_retention(
        &self,
        registry: &Registry,
        position: LogPosition,
    ) -> Result<(), Error> {
        if let Some((manifest, witness)) =
            crate::interfaces::s3::manifest_load(&Default::default(), &self.storage, &self.prefix)
                .await?
        {
            if position < manifest.oldest_position() {
                return Err(Error::GarbageCollected);
            }
            if registry
                .reservation
                .as_ref()
                .is_some_and(|r| r.manifest == witness && position < r.first_to_keep)
            {
                return Err(Error::Backoff);
            }
        }
        Ok(())
    }

    /// List owned cursor names in lexicographic order.
    pub async fn list(&self) -> Result<Vec<CursorName>, Error> {
        let _permit = self.semaphore.acquire().await.unwrap();
        Ok(self.read().await?.0.cursors.into_keys().collect())
    }

    pub(crate) async fn cutoff(&self) -> Result<Option<LogPosition>, Error> {
        Ok(self.read().await?.0.cutoff())
    }

    pub(crate) async fn reserved_manifest(&self) -> Result<Option<ETag>, Error> {
        Ok(self.read().await?.0.reservation.map(|r| r.manifest))
    }

    pub(crate) async fn reserve(
        &self,
        mut manifest: ETag,
        first_to_keep: LogPosition,
        rebase: impl FnOnce(crate::ManifestAndWitness) -> Result<(), Error>,
    ) -> Result<(), Error> {
        use crate::manifest::ManifestRefresh;
        let (mut registry, tag) = self.read().await?;
        if registry
            .cutoff()
            .is_none_or(|cutoff| cutoff < first_to_keep)
        {
            return Err(Error::LogContentionFailure);
        }
        if let Some(previous) = &registry.reservation {
            // Check the manifest *after* reading the registry. A stale
            // collector must never displace a newer reservation. A
            // conditional GET can also supply the current tail in one trip.
            if previous.manifest != manifest {
                match crate::interfaces::s3::manifest_refresh(
                    &Default::default(),
                    &self.storage,
                    &self.prefix,
                    &manifest,
                )
                .await?
                {
                    ManifestRefresh::Changed(view) if view.witness != manifest => {
                        manifest = view.witness.clone();
                        rebase(*view)?;
                    }
                    ManifestRefresh::Missing => return Err(Error::LogContentionFailure),
                    _ => {}
                }
            }
            // A delayed PUT for the same base can still win, including
            // when the refreshed witness matches the prior reservation.
            if previous.manifest == manifest && previous.first_to_keep >= first_to_keep {
                return Ok(());
            }
        }
        registry.reservation = Some(Reservation {
            manifest,
            first_to_keep,
        });
        if !self.write(&registry, tag.as_ref()).await? {
            return Err(Error::LogContentionFailure);
        }
        Ok(())
    }
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intrinsic_cursor_is_valid() {
        assert!(INTRINSIC_CURSOR.is_valid());
    }

    #[test]
    fn cursor_new() {
        assert!(CursorName::new("valid_cursor").is_some());
        assert!(CursorName::new("__valid_cursor__").is_some());
        assert!(CursorName::new("__valid_cursor9__").is_some());
        assert!(CursorName::new("some-cursor").is_none());
        assert!(CursorName::new("").is_none());
    }

    #[test]
    fn cursor_names_validate_during_deserialization() {
        for name in [
            "orders_reader9",
            "compaction",
            "",
            "orders-reader",
            "a/b",
            "é",
        ] {
            let encoded = serde_json::to_string(name).unwrap();
            let decoded = serde_json::from_str::<CursorName>(&encoded);
            assert_eq!(decoded.ok(), CursorName::new(name), "{name:?}");
        }
        let name = CursorName::new("orders_reader9").unwrap();
        assert_eq!(serde_json::to_string(&name).unwrap(), r#""orders_reader9""#);
    }

    #[test]
    fn cursor_concurrency_rejects_zero() {
        assert!(serde_json::from_str::<CursorStoreOptions>(r#"{"concurrency":0}"#).is_err());
        let defaults: CursorStoreOptions = serde_json::from_str("{}").unwrap();
        assert_eq!(defaults, CursorStoreOptions::default());
        assert_eq!(
            serde_json::to_string(&defaults).unwrap(),
            r#"{"concurrency":10}"#
        );
    }

    #[test]
    fn cursor_concurrency_fits_the_semaphore() {
        for limit in [1, usize::MAX] {
            let options =
                serde_json::from_value(serde_json::json!({"concurrency": limit})).unwrap();
            let store = CursorStore::new(
                options,
                Arc::new(Storage::in_memory()),
                "log".into(),
                "reader".into(),
            );
            assert_eq!(
                store.semaphore.available_permits(),
                limit.min(tokio::sync::Semaphore::MAX_PERMITS)
            );
        }
    }

    #[tokio::test]
    async fn test_save_and_load() {
        let storage = Arc::new(crate::storage::Storage::in_memory());
        let store = CursorStore::new(
            CursorStoreOptions::default(),
            Arc::clone(&storage),
            "prefix-for-save-and-load".to_string(),
            "test-writer".to_string(),
        );
        store
            .init(
                &CursorName::new("test_cursor").unwrap(),
                Cursor {
                    position: LogPosition::from_offset(42),
                    epoch_us: 12345u64,
                    writer: "test-writer".to_string(),
                },
            )
            .await
            .unwrap();
        let witness = store
            .load(&CursorName::new("test_cursor").unwrap())
            .await
            .unwrap()
            .unwrap();
        store
            .save(
                &CursorName::new("test_cursor").unwrap(),
                &Cursor {
                    position: LogPosition::from_offset(99),
                    epoch_us: 54321u64,
                    writer: "writer-test".to_string(),
                },
                &witness,
            )
            .await
            .unwrap();
        let witness = store
            .load(&CursorName::new("test_cursor").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(LogPosition::from_offset(99), witness.cursor.position);
        assert_eq!(54321u64, witness.cursor.epoch_us);
        assert_eq!("test-writer", witness.cursor.writer);
    }
}
