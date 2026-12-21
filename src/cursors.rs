use std::borrow::Cow;
use std::sync::Arc;

use crate::storage::{ETag, PutMode, PutOptions, Storage, StorageError};

use crate::{CursorStoreOptions, Error, LogPosition};

// SAFETY(rescrv): "compaction" is a valid cursor name (non-empty, alphanumeric).
/// The well-known cursor name used for compaction offsets.
pub static INTRINSIC_CURSOR: CursorName =
    unsafe { CursorName::from_string_unchecked("compaction") };

//////////////////////////////////////////// CursorName ////////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(try_from = "String")]
pub struct CursorName<'a>(Cow<'a, str>);

impl TryFrom<String> for CursorName<'_> {
    type Error = &'static str;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        if Self::validate(&name) {
            Ok(Self(Cow::Owned(name)))
        } else {
            Err("expected a nonempty cursor name of ASCII letters, digits or underscores")
        }
    }
}

impl CursorName<'_> {
    /// # Safety
    ///
    /// The caller must ensure that the name is a valid cursor name.  This means a non-empty
    /// alphanumeric string with underscores.
    pub const unsafe fn from_string_unchecked(name: &'_ str) -> CursorName<'_> {
        CursorName(Cow::Borrowed(name))
    }

    pub fn new(name: &str) -> Option<Self> {
        if Self::validate(name) {
            Some(Self(name.to_string().into()))
        } else {
            None
        }
    }

    pub fn path(&self) -> String {
        format!("cursor/{}.json", self.0)
    }

    pub fn from_path(path: &str) -> Option<Self> {
        let cursor_name = path.strip_prefix("cursor/")?.strip_suffix(".json")?;
        CursorName::new(cursor_name)
    }

    pub fn is_valid(&self) -> bool {
        Self::validate(&self.0)
    }

    fn validate(name: &str) -> bool {
        !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    }
}

/////////////////////////////////////////// CursorWitness //////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct CursorWitness {
    e_tag: ETag,
    pub cursor: Cursor,
}

impl CursorWitness {
    /// This method constructs a witness that will likely fail, but that contains a new cursor.
    /// Useful in tests and not much else.
    pub fn default_etag_with_cursor(cursor: Cursor) -> Self {
        Self {
            e_tag: ETag("NO MATCH".to_string()),
            cursor,
        }
    }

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

    pub async fn load(&self, name: &CursorName<'_>) -> Result<Option<CursorWitness>, Error> {
        // SAFETY(rescrv):  Semaphore poisoning.
        let _permit = self.semaphore.acquire().await.unwrap();
        let path = format!("{}/{}", self.prefix, name.path());
        let (data, e_tag) = match self.storage.get_with_e_tag(&path).await.map_err(Arc::new) {
            Ok((data, e_tag)) => (data, e_tag),
            Err(err) => match &*err {
                StorageError::NotFound { path: _, source: _ } => return Ok(None),
                _ => return Err(err.into()),
            },
        };
        let Some(e_tag) = e_tag else {
            return Err(Error::CorruptCursor(format!(
                "Missing ETag for cursor {}",
                name.0
            )));
        };
        let cursor: Cursor = serde_json::from_slice(&data).map_err(|e| {
            Error::CorruptCursor(format!("Failed to deserialize cursor {}: {}", name.0, e))
        })?;
        Ok(Some(CursorWitness { e_tag, cursor }))
    }

    pub async fn init(
        &self,
        name: &CursorName<'_>,
        cursor: Cursor,
    ) -> Result<CursorWitness, Error> {
        // Semaphore taken by put.
        self.put(name, cursor, PutOptions::from(PutMode::Create))
            .await
    }

    pub async fn save(
        &self,
        name: &CursorName<'_>,
        cursor: &Cursor,
        witness: &CursorWitness,
    ) -> Result<CursorWitness, Error> {
        // Semaphore taken by put.
        self.put(
            name,
            cursor.clone(),
            PutOptions::from(witness.e_tag.update()),
        )
        .await
    }

    async fn put(
        &self,
        name: &CursorName<'_>,
        mut cursor: Cursor,
        options: PutOptions,
    ) -> Result<CursorWitness, Error> {
        // SAFETY(rescrv):  Semaphore poisoning.
        let _permit = self.semaphore.acquire().await.unwrap();
        cursor.writer = self.writer.clone();
        let path = format!("{}/{}", self.prefix, name.path());
        let data = serde_json::to_vec(&cursor).map_err(|err| {
            Error::CorruptCursor(format!("Failed to serialize cursor {}: {}", name.0, err))
        })?;
        let e_tag = self
            .storage
            .put_bytes(&path, data, options)
            .await
            .map_err(Arc::new)?;
        let Some(e_tag) = e_tag else {
            return Err(Error::CorruptCursor(format!(
                "Missing ETag for cursor {}",
                name.0
            )));
        };
        Ok(CursorWitness { e_tag, cursor })
    }

    pub async fn list(&self) -> Result<Vec<CursorName<'_>>, Error> {
        let curdir = format!("{}/cursor/", self.prefix);
        let paths = self.storage.list_prefix(&curdir).await.map_err(Arc::new)?;
        let mut cursors = vec![];
        for path in paths {
            if let Some(mut cursor) = path.strip_prefix(&self.prefix) {
                cursor = cursor.trim_start_matches('/');
                if let Some(cursor_name) = CursorName::from_path(cursor) {
                    cursors.push(cursor_name)
                } else {
                    return Err(Error::CorruptCursor(format!(
                        "do not understand cursor at {path}"
                    )));
                }
            }
        }
        Ok(cursors)
    }
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intrinsic_cursor_is_valid() {
        assert!(INTRINSIC_CURSOR.is_valid());
        assert_eq!(INTRINSIC_CURSOR.path(), "cursor/compaction.json");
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

    #[test]
    fn cursor_path_round_trip() {
        let name = super::CursorName::new("test_cursor").unwrap();
        let path = name.path();
        let parsed_name = super::CursorName::from_path(&path).unwrap();
        assert_eq!(name.0, parsed_name.0);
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
