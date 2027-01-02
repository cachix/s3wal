use std::sync::Arc;

use crate::handles::{open, open_reader};
use futures::TryStreamExt;
use s3wal::low_level::{
    create_s3_factories, FragmentManagerFactory, LogWriter, S3FragmentManagerFactory,
    S3ManifestManagerFactory, Storage,
};
use s3wal::{
    object_store::{memory::InMemory, ObjectStore},
    Error, LogPosition,
};

fn destination(
    store: Arc<dyn ObjectStore>,
) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
    create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(Storage::new(store)),
        "target".into(),
        "import".into(),
        Arc::new(()),
        Arc::new(()),
    )
}

async fn bootstrap(store: Arc<dyn ObjectStore>, offset: u64) -> Result<(), Error> {
    let (fragments, manifest) = destination(store);
    LogWriter::bootstrap(
        &Default::default(),
        "import",
        (),
        fragments,
        manifest,
        LogPosition::from_offset(offset),
        vec![vec![99]],
        None,
    )
    .await
}

#[tokio::test]
async fn rejected_copy_cannot_extend_an_existing_log_on_reopen() {
    let store = Arc::new(InMemory::new());
    let source = open(store.clone(), "source").await.unwrap();
    source.append(vec![42]).await.unwrap();
    source.append(vec![99]).await.unwrap();
    source.close().await.unwrap();
    let target = open(store.clone(), "target").await.unwrap();
    target.append(vec![1]).await.unwrap();
    target.close().await.unwrap();

    let reader = open_reader(store.clone(), "source").await.unwrap();
    let (fragments, manifest) = destination(store.clone());
    let publisher = fragments.make_publisher().await.unwrap();
    let next = LogPosition::from_offset(2);
    let result = s3wal::low_level::copy(&reader, next, &publisher, manifest, None).await;
    assert!(matches!(result, Err(Error::AlreadyInitialized)));
    let reopened = open(store, "target").await.unwrap();
    assert!(reopened
        .replay_from(next)
        .try_next()
        .await
        .unwrap()
        .is_none());
    assert_eq!(reopened.append(vec![2]).await.unwrap(), next);
}

#[tokio::test]
async fn rejected_bootstrap_cannot_seed_or_block_an_empty_log() {
    for offset in [1, 42] {
        let store = Arc::new(InMemory::new());
        open(store.clone(), "target")
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        assert!(matches!(
            bootstrap(store.clone(), offset).await,
            Err(Error::AlreadyInitialized)
        ));
        let reopened = open(store, "target").await.unwrap();
        assert_eq!(
            reopened.append(vec![1]).await.unwrap(),
            LogPosition::from_offset(1)
        );
    }
}

async fn paused_bootstrap() -> (
    Arc<super::FaultStore>,
    tokio::task::JoinHandle<Result<(), Error>>,
) {
    let store = Arc::new(super::FaultStore {
        fault: super::Fault::DelayFragmentAck,
        ..Default::default()
    });
    let task = tokio::spawn(bootstrap(store.clone(), 42));
    tokio::time::timeout(std::time::Duration::from_secs(5), store.stored.notified())
        .await
        .expect("bootstrap did not upload a fragment");
    (store, task)
}

pub(super) async fn assert_reserved(store: Arc<dyn ObjectStore>) {
    assert!(matches!(
        open_reader(store.clone(), "target").await,
        Err(Error::InitializationIncomplete)
    ));
    assert!(matches!(
        open(store.clone(), "target").await,
        Err(Error::InitializationIncomplete)
    ));
    assert!(matches!(
        bootstrap(store, 1).await,
        Err(Error::AlreadyInitialized)
    ));
}

#[tokio::test]
async fn bootstrap_excludes_recovery_until_publication() {
    let (store, task) = paused_bootstrap().await;
    assert_reserved(store.clone()).await;
    store.resume.notify_one();
    task.await.unwrap().unwrap();

    let log = open(store, "target").await.unwrap();
    let start = LogPosition::from_offset(42);
    let record = log.replay_from(start).try_next().await.unwrap().unwrap();
    assert_eq!(record.position, start);
    assert_eq!(record.data, [99]);
    assert_eq!(log.append(vec![100]).await.unwrap(), record.checkpoint());
}

#[tokio::test]
async fn interrupted_bootstrap_keeps_partial_data_invisible() {
    let (store, task) = paused_bootstrap().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_reserved(store).await;
}

#[tokio::test]
async fn bootstrap_cannot_replace_a_different_reservation() {
    let (store, task) = paused_bootstrap().await;
    let storage = Storage::new(store.clone());
    let path = "target/manifest/MANIFEST";
    let replacement = b"S3WI\x05another-reserver";
    storage
        .put_bytes(path, replacement.to_vec(), Default::default())
        .await
        .unwrap();
    store.resume.notify_one();
    assert!(matches!(task.await.unwrap(), Err(Error::StorageError(_))));
    assert_eq!(storage.get(path).await.unwrap().as_slice(), replacement);
}

#[tokio::test]
async fn copy_checks_both_destinations_before_reserving_or_uploading() {
    let store = Arc::new(InMemory::new());
    let source = open(store.clone(), "source").await.unwrap();
    let start = source.append(vec![1]).await.unwrap();
    let reader = open_reader(store.clone(), "source").await.unwrap();
    let (fragments, mut manifest) = destination(store.clone());
    let publisher = fragments.make_publisher().await.unwrap();
    manifest.prefix = "wrong".into();
    let other = Arc::new(InMemory::new());
    for target in [manifest, destination(other.clone()).1] {
        assert!(matches!(
            s3wal::low_level::copy(&reader, start, &publisher, target, None).await,
            Err(Error::MismatchedLogTarget)
        ));
    }
    assert!(matches!(
        open_reader(store.clone(), "wrong").await,
        Err(Error::UninitializedLog)
    ));
    assert!(matches!(
        open_reader(other, "target").await,
        Err(Error::UninitializedLog)
    ));
    let log = open(store, "target").await.unwrap();
    assert_eq!(log.append(vec![2]).await.unwrap(), start);
}

#[tokio::test]
async fn copying_a_keyed_fragment_starts_a_fresh_key_namespace() {
    let store = Arc::new(InMemory::new());
    let source = open(store.clone(), "source").await.unwrap();
    let start = source.append_once("a", vec![7]).await.unwrap();
    let reader = open_reader(store.clone(), "source").await.unwrap();
    let (fragments, manifest) = destination(store.clone());
    let publisher = fragments.make_publisher().await.unwrap();
    s3wal::low_level::copy(&reader, start, &publisher, manifest, None)
        .await
        .unwrap();
    let target = open(store.clone(), "target").await.unwrap();
    let reader = open_reader(store, "target").await.unwrap();
    reader
        .scrub(s3wal::low_level::Limits::UNLIMITED)
        .await
        .unwrap();
    reader
        .update_intrinsic_cursor(start + 1usize, 1, "gc", false)
        .await
        .unwrap();
    target
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert_eq!(
        target.append_once("a", vec![8]).await.unwrap(),
        start + 1usize
    );
}
