use std::sync::Arc;

use crate::handles::open_or_initialize;
use s3wal::low_level::{AppendOutcome, Limits, ManifestRefresh, StorageError};
use s3wal::{Cursor, CursorName, CursorStore, Error, LogPosition};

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
        records.extend(reader.read_records(&fragment).await.unwrap().1);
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

#[test]
fn idle_writer_closes_on_single_thread_runtime() {
    // A Tokio timer cannot detect a blocked runtime thread.
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let store = Arc::new(s3wal::object_store::memory::InMemory::new());
                let writer = open_or_initialize(store, "idle", "writer").await.unwrap();
                tokio::task::yield_now().await;
                writer.close().await.unwrap();
            });
        tx.send(()).unwrap();
    });
    rx.recv_timeout(std::time::Duration::from_secs(5))
        .expect("close blocked the runtime");
    worker.join().unwrap();
}

#[tokio::test]
async fn rejects_noncanonical_log_prefixes_before_writing() {
    use futures::TryStreamExt;
    use s3wal::object_store::{memory::InMemory, ObjectStore};
    let store = Arc::new(InMemory::new());
    for prefix in [
        "", "/", "/orders", "orders/", "a//b", "a/../b", "./orders", "a/./b", "orders\n",
    ] {
        assert!(
            matches!(open_or_initialize(store.clone(),prefix,"bad").await,Err(Error::InvalidPrefix(p)) if p == prefix),
            "{prefix:?}"
        );
    }
    assert!(store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .is_empty());
    let writer = open_or_initialize(store, "tenant/orders", "writer")
        .await
        .unwrap();
    writer.append(vec![42]).await.unwrap();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn unsupported_manifest_is_left_untouched() {
    use s3wal::object_store::{memory::InMemory, path::Path, ObjectStoreExt};
    let store = Arc::new(InMemory::new());
    let path = Path::from("orders/manifest/MANIFEST");
    let manifest = s3wal::low_level::Manifest::new_empty("another-format");
    for bytes in [
        serde_json::to_vec(&manifest).unwrap(),
        serde_json::to_vec(&serde_json::json!({"s3wal-v1": manifest})).unwrap(),
    ] {
        store.put(&path, bytes.clone().into()).await.unwrap();
        assert!(matches!(
            open_or_initialize(store.clone(), "orders", "writer").await,
            Err(Error::CorruptManifest(_))
        ));
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            bytes
        );
    }
}
