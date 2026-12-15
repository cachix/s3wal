use std::sync::Arc;

use s3wal::{
    open_or_initialize, AppendOutcome, Cursor, CursorName, CursorStore, Error, Limits, LogPosition,
    ManifestRefresh, StorageError,
};

use crate::support;

#[tokio::test]
async fn reopen_advances_the_cached_manifest_and_preserves_records() {
    let store = support::store();
    let first = open_or_initialize(store.clone(), "orders", "first")
        .await
        .unwrap();
    let pos = first.append(b"one".to_vec()).await.unwrap();
    let reader = first.reader(Default::default()).await.unwrap();
    let cached = reader.manifest_and_witness().await.unwrap().unwrap();
    first.close().await.unwrap();
    assert_eq!(
        reader.refresh_manifest(&cached).await.unwrap(),
        ManifestRefresh::Unchanged
    );

    let second = open_or_initialize(store, "orders", "second").await.unwrap();
    let outcome = second
        .append_with_options_outcome(b"two".to_vec(), None)
        .await
        .unwrap();
    assert_eq!(outcome, AppendOutcome::Committed(pos + 1u64));
    second.close().await.unwrap();
    let ManifestRefresh::Changed(updated) = reader.refresh_manifest(&cached).await.unwrap() else {
        panic!("the second writer must publish a new manifest");
    };
    assert_eq!(
        reader.refresh_manifest(&updated).await.unwrap(),
        ManifestRefresh::Unchanged
    );
    let mut records = Vec::new();
    for fragment in reader.scan(pos, Limits::UNLIMITED).await.unwrap() {
        records.extend(reader.read_parquet(&fragment).await.unwrap().1);
    }
    assert_eq!(
        records,
        [(pos, b"one".to_vec()), (pos + 1u64, b"two".to_vec())]
    );
}

#[tokio::test]
async fn stale_cursor_cannot_overwrite_a_newer_position() {
    let cursors = CursorStore::new(
        Default::default(),
        Arc::new(support::storage()),
        "orders".into(),
        "consumer".into(),
    );
    let name = CursorName::new("index").unwrap();
    let initial = cursors.init(&name, Cursor::default()).await.unwrap();
    let next = Cursor {
        position: LogPosition::from_offset(2),
        ..Default::default()
    };
    let saved = cursors.save(&name, &next, &initial).await.unwrap();
    let error = cursors
        .save(&name, &Cursor::default(), &initial)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::StorageError(e) if matches!(&*e, StorageError::Precondition { .. }))
    );
    assert_eq!(cursors.load(&name).await.unwrap().unwrap(), saved);
}
