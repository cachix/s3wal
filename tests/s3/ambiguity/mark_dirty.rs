use std::sync::Arc;

use crate::handles::{open, open_reader};
use futures::TryStreamExt;
use s3wal::low_level::{
    create_s3_factories, AppendOutcome, FragmentManagerFactory, FragmentSeqNo, FragmentUploader,
    LogWriter, MarkDirty, S3FragmentManagerFactory, S3ManifestManagerFactory, Storage,
};
use s3wal::{object_store::ObjectStore, Error, LogPosition, RetryAdvice};

struct Hook(Error);

#[async_trait::async_trait]
impl MarkDirty for Hook {
    async fn mark_dirty(&self, _: LogPosition, _: usize) -> Result<(), Error> {
        Err(self.0.clone())
    }
}

fn factories(
    store: &Arc<dyn ObjectStore>,
    hook: Hook,
) -> (S3FragmentManagerFactory, S3ManifestManagerFactory) {
    create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(Storage::new(store.clone())),
        "target".into(),
        "writer".into(),
        Arc::new(hook),
        Arc::new(()),
    )
}

// A writer could recover an unpublished fragment and hide a false Durable result.
async fn assert_published(store: Arc<dyn ObjectStore>, expected: &[u8]) {
    let reader = open_reader(store, "target").await.unwrap();
    let records = reader
        .replay_from(LogPosition::from_offset(1))
        .map_ok(|record| record.data)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        records,
        expected.iter().map(|&b| vec![b]).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn orphan_hook_cannot_confirm_the_next_append() {
    for keyed in [false, true] {
        let store = crate::support::store();
        let (f, m) = factories(&store, Hook(Error::LogContentionDurable));
        let log = LogWriter::open_or_initialize(Default::default(), "writer", f, m, None)
            .await
            .unwrap();
        // Another writer won the first slot and stopped before publication.
        s3wal::low_level::upload_fragment(
            &Storage::new(store.clone()),
            "target",
            FragmentSeqNo::BEGIN,
            LogPosition::from_offset(1),
            vec![vec![31]],
            None,
            s3wal::testing::now_micros(),
        )
        .await
        .unwrap();
        let next = LogPosition::from_offset(2);
        if keyed {
            assert_eq!(log.append_once("k", vec![42]).await.unwrap(), next);
        } else {
            assert_eq!(
                log.append_with_options_outcome(vec![42], None)
                    .await
                    .unwrap(),
                AppendOutcome::Committed(next)
            );
        }
        assert_published(store, &[31, 42]).await;
    }
}

#[tokio::test]
async fn durable_hook_still_requires_keyed_publication() {
    let store = crate::support::store();
    let (f, m) = factories(&store, Hook(Error::LogContentionDurable));
    let log = LogWriter::open_or_initialize(Default::default(), "writer", f, m, None)
        .await
        .unwrap();
    let first = LogPosition::from_offset(1);
    assert_eq!(log.append_once("a", vec![1]).await.unwrap(), first);
    assert_published(store.clone(), &[1]).await;
    assert_eq!(
        log.append_many_once("b", vec![vec![2], vec![3]])
            .await
            .unwrap(),
        first + 1u64
    );
    assert_published(store.clone(), &[1, 2, 3]).await;
    let entries = vec![("c", vec![4]), ("d", vec![5])];
    for _ in 0..2 {
        assert_eq!(
            log.append_keyed(entries.clone()).await.unwrap(),
            [first + 3u64, first + 4u64]
        );
        assert_published(store.clone(), &[1, 2, 3, 4, 5]).await;
    }
}

#[tokio::test]
async fn failed_hook_after_upload_requires_reconciliation() {
    let store = crate::support::store();
    open(store.clone(), "target")
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let (f, _) = factories(&store, Hook(Error::Backoff));
    let uploader = f.make_fragment_uploader().await.unwrap();
    let error = uploader
        .upload_fragment(
            &(FragmentSeqNo::BEGIN, LogPosition::from_offset(1)),
            vec![vec![42]],
            None,
            s3wal::testing::now_micros(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.retry_advice(), RetryAdvice::Reconcile);
    let Error::PublicationPending(uploaded) = error else {
        panic!("missing upload metadata: {error:?}");
    };
    assert_published(store.clone(), &[]).await;
    open(store.clone(), "target")
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let reader = open_reader(store.clone(), "target").await.unwrap();
    let fragments = reader
        .scan(
            LogPosition::from_offset(1),
            s3wal::low_level::Limits::UNLIMITED,
        )
        .await
        .unwrap();
    assert_eq!(
        fragments.as_slice(),
        std::slice::from_ref(uploaded.as_ref())
    );
    assert_published(store, &[42]).await;
}

#[tokio::test]
async fn failed_upload_hook_leaves_copy_incomplete() {
    let store = crate::support::store();
    let source = open(store.clone(), "source").await.unwrap();
    let start = source.append(vec![42]).await.unwrap();
    let reader = open_reader(store.clone(), "source").await.unwrap();
    let (f, m) = factories(&store, Hook(Error::Backoff));
    let publisher = f.make_publisher().await.unwrap();
    let result = s3wal::low_level::copy(&reader, start, &publisher, m, None).await;
    assert!(
        matches!(result, Err(Error::InitializationIncomplete)),
        "{result:?}"
    );
    super::initialization::assert_reserved(store).await;
}

#[tokio::test]
async fn failed_upload_hook_leaves_bootstrap_incomplete() {
    let store = crate::support::store();
    let (f, m) = factories(&store, Hook(Error::Backoff));
    let result = LogWriter::bootstrap(
        &Default::default(),
        "writer",
        (),
        f,
        m,
        LogPosition::from_offset(1),
        vec![vec![42]],
        None,
    )
    .await;
    assert!(
        matches!(result, Err(Error::InitializationIncomplete)),
        "{result:?}"
    );
    super::initialization::assert_reserved(store).await;
}

#[tokio::test]
async fn durable_final_hook_completes_bootstrap() {
    let store = crate::support::store();
    let (f, m) = factories(&store, Hook(Error::LogContentionDurable));
    LogWriter::bootstrap(
        &Default::default(),
        "writer",
        Hook(Error::LogContentionDurable),
        f,
        m,
        LogPosition::from_offset(1),
        vec![vec![42]],
        None,
    )
    .await
    .unwrap();
    assert_published(store, &[42]).await;
}
