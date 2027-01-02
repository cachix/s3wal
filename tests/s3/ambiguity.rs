mod initialization;
mod mark_dirty;

use crate::handles::open_or_initialize;
use futures::{stream::BoxStream, TryStreamExt};
use s3wal::low_level::{AppendContention, AppendOptions, AppendOutcome, Limits};
use s3wal::object_store::{memory::InMemory, path::Path, *};
use s3wal::LogPosition;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

#[derive(Debug, Default, PartialEq, Clone, Copy)]
enum Fault {
    #[default]
    FragmentTimeout,
    TimeoutBeforeStore,
    LateArrival,
    TwoTimeouts,
    FragmentConflict,
    ReadbackUnavailable,
    ManifestTimeout,
    GroupTimeout,
    SnapshotUnavailable,
    DelayFragmentAck,
    DelayFragmentTimeout,
    DelayFragmentConflict,
    DeleteUnavailable,
    SecondDeleteUnavailable,
    BlockSecondBatch,
    BlockRetirement,
    SecondRetirementUnavailable,
    FlatListingOnly,
}

#[derive(Debug, Default)]
struct FaultStore {
    inner: Arc<InMemory>,
    triggered: AtomicBool,
    delete_calls: AtomicUsize,
    page_writes: AtomicUsize,
    attempts: std::sync::Mutex<Vec<(Path, PutPayload)>>,
    fault: Fault,
    fail_readback: AtomicBool,
    fail_manifest_reads: AtomicUsize,
    stored: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}
impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "fault-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(&self, k: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        if k.as_ref().contains("/idempotency/claims/") {
            let call = self.page_writes.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fault == Fault::BlockRetirement {
                self.stored.notify_one();
                return std::future::pending().await;
            }
            if self.fault == Fault::SecondRetirementUnavailable && call == 2 {
                return Err(Error::Generic {
                    store: "receipt retirement offline",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
                });
            }
        }
        if matches!(
            self.fault,
            Fault::DeleteUnavailable
                | Fault::SecondDeleteUnavailable
                | Fault::BlockSecondBatch
                | Fault::BlockRetirement
                | Fault::SecondRetirementUnavailable
                | Fault::FlatListingOnly
        ) {
            return self.inner.put_opts(k, p, o).await;
        }
        if self.fault == Fault::SnapshotUnavailable {
            if k.as_ref().contains("/snapshot/") {
                self.triggered.store(true, Ordering::SeqCst);
                return Err(Error::Generic {
                    store: "snapshot offline",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
                });
            }
            return self.inner.put_opts(k, p, o).await;
        }
        let target = if self.fault == Fault::GroupTimeout {
            k.as_ref().contains("/idempotency/groups/")
        } else if self.fault == Fault::ManifestTimeout {
            k.as_ref().ends_with("/MANIFEST") && matches!(o.mode, PutMode::Update(_))
        } else {
            k.as_ref().ends_with(".s3wal")
        };
        if target
            && matches!(
                self.fault,
                Fault::TimeoutBeforeStore | Fault::LateArrival | Fault::TwoTimeouts
            )
        {
            assert!(matches!(o.mode, PutMode::Create));
            let (attempt, first) = {
                let mut attempts = self.attempts.lock().unwrap();
                attempts.push((k.clone(), p.clone()));
                (attempts.len(), attempts[0].clone())
            };
            self.triggered.store(true, Ordering::SeqCst);
            if attempt == 1 || (attempt == 2 && self.fault == Fault::TwoTimeouts) {
                return Err(Error::Generic {
                    store: "timeout before storage",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
                });
            }
            if attempt == 2 {
                assert_eq!(&first.0, k);
                assert!(
                    first.1.iter().eq(p.iter()),
                    "retry changed upload ID or body"
                );
                if self.fault == Fault::LateArrival {
                    // The initial request arrives just before the second
                    // conditional PUT. Only one of the two can succeed.
                    self.inner.put_opts(&first.0, first.1, o.clone()).await?;
                }
            }
            return self.inner.put_opts(k, p, o).await;
        }
        let r = self.inner.put_opts(k, p, o).await;
        if r.is_ok() && target && !self.triggered.swap(true, Ordering::SeqCst) {
            if self.fault == Fault::ReadbackUnavailable {
                self.fail_readback.store(true, Ordering::SeqCst);
            }
            if matches!(
                self.fault,
                Fault::DelayFragmentAck
                    | Fault::DelayFragmentTimeout
                    | Fault::DelayFragmentConflict
            ) {
                self.stored.notify_one();
                self.resume.notified().await;
                if self.fault == Fault::DelayFragmentAck {
                    return r;
                }
            }
            if matches!(
                self.fault,
                Fault::FragmentConflict | Fault::DelayFragmentConflict
            ) {
                // A retry inside the object store reports a conditional failure.
                return Err(Error::AlreadyExists {
                    path: k.to_string(),
                    source: std::io::Error::from(std::io::ErrorKind::AlreadyExists).into(),
                });
            }
            return Err(Error::Generic {
                store: "example",
                source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
            });
        }
        r
    }
    async fn put_multipart_opts(
        &self,
        k: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(k, o).await
    }
    async fn get_opts(&self, k: &Path, o: GetOptions) -> Result<GetResult> {
        if k.as_ref().ends_with("/MANIFEST")
            && self
                .fail_manifest_reads
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(Error::Generic {
                store: "manifest offline",
                source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
            });
        }
        if k.as_ref().ends_with(".s3wal") && self.fail_readback.swap(false, Ordering::SeqCst) {
            return Err(Error::Generic {
                store: "example",
                source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
            });
        }
        self.inner.get_opts(k, o).await
    }
    fn delete_stream(
        &self,
        x: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let call = self.delete_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fault == Fault::BlockSecondBatch && call == 2 {
            self.stored.notify_one();
            return Box::pin(futures::stream::pending());
        }
        if (self.fault == Fault::DeleteUnavailable && self.triggered.load(Ordering::SeqCst))
            || (self.fault == Fault::SecondDeleteUnavailable && call == 2)
        {
            return Box::pin(futures::stream::once(async {
                Err(Error::Generic {
                    store: "delete unavailable",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
                })
            }));
        }
        self.inner.delete_stream(x)
    }
    fn list(&self, k: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(k)
    }
    async fn list_with_delimiter(&self, k: Option<&Path>) -> Result<ListResult> {
        if self.fault == Fault::FlatListingOnly {
            return Err(Error::NotSupported {
                source: "no delimiter support".into(),
            });
        }
        self.inner.list_with_delimiter(k).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

#[tokio::test]
async fn manifest_reads_and_refreshes_retry_at_most_three_times() {
    let store = Arc::new(FaultStore::default());
    let log = crate::handles::open(store.clone(), "test").await.unwrap();
    let reader = log.reader(Default::default()).await.unwrap();
    store.fail_manifest_reads.store(3, Ordering::SeqCst);
    let view = reader.manifest_and_witness().await.unwrap().unwrap();
    store.fail_manifest_reads.store(3, Ordering::SeqCst);
    assert!(matches!(
        reader.refresh_manifest(&view).await.unwrap(),
        s3wal::low_level::ManifestRefresh::Unchanged
    ));
    store.fail_manifest_reads.store(5, Ordering::SeqCst);
    assert!(matches!(
        reader.manifest().await,
        Err(s3wal::Error::StorageError(_))
    ));
    assert_eq!(store.fail_manifest_reads.load(Ordering::SeqCst), 1);
}

async fn check_append(conditional: bool, fault: Fault) {
    let store = Arc::new(FaultStore {
        fault,
        ..Default::default()
    });
    let writer = open_or_initialize(store.clone(), "test", "writer")
        .await
        .unwrap();
    let first = LogPosition::from_offset(1);
    let options = conditional.then(|| AppendOptions::default().with_required_fragment_start(first));
    let outcome = writer
        .append_with_options_outcome(b"only-once".to_vec(), options)
        .await
        .unwrap();
    assert!(store.triggered.load(Ordering::SeqCst));
    if matches!(fault, Fault::TimeoutBeforeStore | Fault::LateArrival) {
        assert_eq!(store.attempts.lock().unwrap().len(), 2);
    }
    let expected = if fault == Fault::ManifestTimeout {
        AppendOutcome::Contended(AppendContention::Durable)
    } else if fault == Fault::ReadbackUnavailable {
        AppendOutcome::Contended(AppendContention::Indeterminate)
    } else {
        AppendOutcome::Committed(first)
    };
    assert_eq!(outcome, expected);
    writer.close().await.unwrap();

    let reopened = open_or_initialize(store, "test", "reader").await.unwrap();
    let reader = reopened.reader(Default::default()).await.unwrap();
    let mut rows = vec![];
    for fragment in reader.scan(first, Limits::UNLIMITED).await.unwrap() {
        rows.extend(reader.read_records(&fragment).await.unwrap().1);
    }
    assert_eq!(rows, [(first, b"only-once".to_vec())]);
}

#[tokio::test]
async fn reconciles_lost_ack_and_hidden_sdk_retry() {
    for conditional in [false, true] {
        for fault in [Fault::FragmentTimeout, Fault::FragmentConflict] {
            check_append(conditional, fault).await;
        }
    }
}

#[tokio::test]
async fn unavailable_readback_is_indeterminate_and_never_blindly_retried() {
    for conditional in [false, true] {
        check_append(conditional, Fault::ReadbackUnavailable).await;
    }
}

#[tokio::test]
async fn missing_after_timeout_retries_the_same_create_once() {
    for conditional in [false, true] {
        for fault in [Fault::TimeoutBeforeStore, Fault::LateArrival] {
            check_append(conditional, fault).await;
        }
    }
}

#[tokio::test]
async fn repeated_timeouts_and_missing_reads_remain_indeterminate() {
    // A missing GET cannot exclude a delayed PUT. The caller must reconcile
    // using an operation ID, even though this particular PUT never arrives.
    let store = Arc::new(FaultStore {
        fault: Fault::TwoTimeouts,
        ..Default::default()
    });
    let writer = open_or_initialize(store.clone(), "test", "writer")
        .await
        .unwrap();
    let result = writer
        .append_with_options_outcome(vec![1], None)
        .await
        .unwrap();
    assert_eq!(
        result,
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    assert_eq!(store.attempts.lock().unwrap().len(), 2);
    writer.close().await.unwrap();

    let reopened = open_or_initialize(store, "test", "audit").await.unwrap();
    let reader = reopened.reader(Default::default()).await.unwrap();
    let first = LogPosition::from_offset(1);
    assert!(reader
        .scan(first, Limits::UNLIMITED)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(reopened.append(vec![2]).await.unwrap(), first);
}

#[tokio::test]
async fn lost_manifest_ack_reports_durable_and_does_not_duplicate() {
    check_append(false, Fault::ManifestTimeout).await;
    check_append(true, Fault::ManifestTimeout).await;
}

#[tokio::test]
async fn retryable_hook_failure_after_upload_cannot_replay_the_append() {
    struct FailOnce(AtomicBool);
    #[async_trait::async_trait]
    impl s3wal::low_level::MarkDirty for FailOnce {
        async fn mark_dirty(
            &self,
            _: LogPosition,
            _: usize,
        ) -> std::result::Result<(), s3wal::Error> {
            if self.0.swap(false, Ordering::SeqCst) {
                return Err(s3wal::Error::LogContentionRetry);
            }
            Ok(())
        }
    }

    let store = Arc::new(InMemory::new());
    let (fragments, manifests) = s3wal::low_level::create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(s3wal::low_level::Storage::new(store.clone())),
        "test".into(),
        "writer".into(),
        Arc::new(FailOnce(AtomicBool::new(true))),
        Arc::new(()),
    );
    let log = s3wal::low_level::LogWriter::open_or_initialize(
        Default::default(),
        "writer",
        fragments,
        manifests,
        None,
    )
    .await
    .unwrap();
    let result = log
        .append_with_options_outcome(vec![1], None)
        .await
        .unwrap();
    assert_eq!(result, AppendOutcome::Contended(AppendContention::Durable));
    log.close().await.unwrap();
    let reopened = open_or_initialize(store, "test", "reader").await.unwrap();
    assert_eq!(
        reopened.append(vec![2]).await.unwrap(),
        LogPosition::from_offset(2)
    );
}

#[tokio::test]
async fn cancelled_stale_append_cannot_leave_a_hole() {
    let store = Arc::new(InMemory::new());
    // Throughput yields after enqueue, so cancellation leaves the stale
    // request for the flusher. A pin now rejects conflicting starts up front.
    let writer = crate::handles::open_with_profile(
        store.clone(),
        "test",
        "writer",
        s3wal::Profile::Throughput,
    )
    .await
    .unwrap();
    let stale = AppendOptions::default().with_required_fragment_start(LogPosition::from_offset(42));
    let mut pending = Box::pin(writer.append_with_options(vec![42], Some(stale)));
    assert!(futures::poll!(&mut pending).is_pending());
    drop(pending);
    // Wait until the cancelled request has left the queue. An oversized
    // reservation is only granted when the generation is empty.
    let ready = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        writer.acquire_fragment_pin(usize::MAX),
    )
    .await
    .expect("pin waiter consumed the flusher wake-up")
    .unwrap();
    drop(ready);
    let next = tokio::time::timeout(std::time::Duration::from_secs(2), writer.append(vec![1]))
        .await
        .expect("append stalled behind a missing fragment")
        .unwrap();
    assert_eq!(next, LogPosition::from_offset(1));
    writer.close().await.unwrap();
    let reopened = open_or_initialize(store, "test", "reader").await.unwrap();
    assert_eq!(
        reopened.append(vec![2]).await.unwrap(),
        LogPosition::from_offset(2)
    );
}

#[tokio::test]
async fn full_log_replies_instead_of_waiting_for_more_work() {
    use s3wal::low_level::{Manifest, ManifestManagerFactory};
    let (fragments, manifests) = s3wal::low_level::create_s3_factories(
        Default::default(),
        Default::default(),
        Arc::new(s3wal::low_level::Storage::in_memory()),
        "test".into(),
        "writer".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let mut manifest = Manifest::new_empty("writer");
    manifest.initial_offset = Some(LogPosition::from_offset(u64::MAX - 1));
    manifests.init_manifest(&manifest).await.unwrap();
    let writer =
        s3wal::low_level::LogWriter::open(Default::default(), "writer", fragments, manifests, None)
            .await
            .unwrap();
    let overflow = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        writer.append_many(vec![vec![1], vec![2]]),
    )
    .await
    .expect("oversized batch did not receive a result");
    assert!(matches!(overflow, Err(s3wal::Error::LogFull)));
    assert_eq!(
        writer.append(vec![1]).await.unwrap(),
        LogPosition::from_offset(u64::MAX - 1)
    );
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), writer.append(vec![1]))
        .await
        .expect("exhausted log did not complete the append");
    assert!(matches!(result, Err(s3wal::Error::LogFull)));
}

#[tokio::test]
async fn failed_snapshot_after_upload_cannot_invite_a_duplicate() {
    let store = Arc::new(FaultStore {
        fault: Fault::SnapshotUnavailable,
        ..Default::default()
    });
    let options = s3wal::low_level::LogWriterOptions::default().test_snapshots(
        s3wal::low_level::SnapshotOptions {
            fragment_rollover_threshold: 1,
            ..Default::default()
        },
    );
    let (fragments, manifests) = s3wal::low_level::create_s3_factories(
        options.clone(),
        Default::default(),
        Arc::new(s3wal::low_level::Storage::new(store.clone())),
        "test".into(),
        "writer".into(),
        Arc::new(()),
        Arc::new(()),
    );
    let writer = s3wal::low_level::LogWriter::open_or_initialize(
        options, "writer", fragments, manifests, None,
    )
    .await
    .unwrap();
    writer.append(vec![1]).await.unwrap();
    let outcome = writer
        .append_with_options_outcome(vec![2], None)
        .await
        .unwrap();
    assert!(store.triggered.load(Ordering::SeqCst));
    assert_eq!(
        outcome,
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    writer.close().await.unwrap();
    let reopened = open_or_initialize(store, "test", "reader").await.unwrap();
    assert_eq!(
        reopened.append(vec![3]).await.unwrap(),
        LogPosition::from_offset(3)
    );
}

#[tokio::test]
async fn conflicting_readback_after_collection_cannot_invite_a_duplicate() {
    for fault in [Fault::DelayFragmentTimeout, Fault::DelayFragmentConflict] {
        for conditional in [false, true] {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                retired_conflict(fault, conditional),
            )
            .await
            .expect("writers stalled");
        }
    }
}

async fn retired_conflict(fault: Fault, conditional: bool) {
    let disk = Arc::new(InMemory::new());
    let client = |fault| {
        Arc::new(FaultStore {
            inner: disk.clone(),
            fault,
            ..Default::default()
        })
    };
    let a = client(fault);
    let b = client(Fault::DelayFragmentAck);
    let first = open_or_initialize(a.clone(), "log", "first").await.unwrap();
    let stale = open_or_initialize(b.clone(), "log", "stale").await.unwrap();
    let start = LogPosition::from_offset(1);
    let options = conditional.then(|| AppendOptions::default().with_required_fragment_start(start));
    let (done, finished) = tokio::sync::oneshot::channel();
    let append = async {
        let outcome = first.append_with_options_outcome(vec![11], options).await;
        done.send(()).unwrap();
        outcome.unwrap()
    };
    let race = async {
        // Publish, consume and retire the first upload before its reply arrives.
        a.stored.notified().await;
        let recover = open_or_initialize(disk.clone(), "log", "recover")
            .await
            .unwrap();
        let reader = recover.reader(Default::default()).await.unwrap();
        let original = reader.replay_from(start).try_next().await.unwrap().unwrap();
        assert_eq!(original.data, [11]);
        let next = original.checkpoint();
        reader
            .update_intrinsic_cursor(next, 1, "consumer", false)
            .await
            .unwrap();
        recover
            .garbage_collect(&Default::default(), None)
            .await
            .unwrap();
        assert_eq!(reader.oldest_position().await.unwrap(), next);

        // A stale writer can now recreate the deleted key. Hold it there
        // until the first writer has compared its upload with these bytes.
        let release = async {
            b.stored.notified().await;
            a.resume.notify_one();
            finished.await.unwrap();
            b.resume.notify_one();
        };
        let (stale_result, ()) =
            tokio::join!(stale.append_with_options_outcome(vec![22], None), release);
        (stale_result.unwrap(), reader, next)
    };
    let (outcome, (stale_result, reader, next)) = tokio::join!(append, race);
    let ambiguous = AppendOutcome::Contended(AppendContention::Indeterminate);
    assert_eq!(outcome, ambiguous);
    assert_eq!(stale_result, ambiguous);
    assert!(reader.replay_from(next).try_next().await.unwrap().is_none());
    assert_eq!(first.append(vec![33]).await.unwrap(), next);
}

#[tokio::test]
async fn another_writer_can_recover_before_the_original_put_returns() {
    let store = Arc::new(FaultStore {
        fault: Fault::DelayFragmentAck,
        ..Default::default()
    });
    let first = open_or_initialize(store.clone(), "test", "first")
        .await
        .unwrap();
    let append = first.append_with_options_outcome(vec![1], None);
    let recover = async {
        store.stored.notified().await;
        let second = open_or_initialize(store.clone(), "test", "second")
            .await
            .unwrap();
        assert_eq!(
            second.append(vec![2]).await.unwrap(),
            LogPosition::from_offset(2)
        );
        store.resume.notify_one();
    };
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(append, recover)
    })
    .await
    .expect("writers stalled");
    assert_eq!(
        outcome.unwrap(),
        AppendOutcome::Contended(AppendContention::Durable)
    );
    assert_eq!(
        first.append(vec![3]).await.unwrap(),
        LogPosition::from_offset(3)
    );
    let reader = first.reader(Default::default()).await.unwrap();
    let mut rows = vec![];
    for fragment in reader
        .scan(LogPosition::from_offset(1), Limits::UNLIMITED)
        .await
        .unwrap()
    {
        rows.extend(reader.read_records(&fragment).await.unwrap().1);
    }
    assert_eq!(
        rows,
        [1, 2, 3].map(|i| (LogPosition::from_offset(i), vec![i as u8]))
    );
}

#[tokio::test]
async fn published_upload_does_not_depend_on_recovering_the_next_orphan() {
    let store = Arc::new(FaultStore {
        fault: Fault::DelayFragmentAck,
        ..Default::default()
    });
    let first = open_or_initialize(store.clone(), "test", "first")
        .await
        .unwrap();
    let append = first.append_with_options_outcome(vec![1], None);
    let race = async {
        store.stored.notified().await;
        // A second writer publishes the first writer's fragment, then
        // crashes with its own fragment stored but not yet published.
        let second = open_or_initialize(store.clone(), "test", "second")
            .await
            .unwrap();
        second.close().await.unwrap();
        s3wal::low_level::upload_fragment(
            &s3wal::low_level::Storage::new(store.clone()),
            "test",
            s3wal::low_level::FragmentSeqNo::from_u64(2),
            LogPosition::from_offset(2),
            vec![vec![2]],
            None,
            s3wal::testing::now_micros(),
        )
        .await
        .unwrap();
        store.fail_readback.store(true, Ordering::SeqCst);
        store.resume.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(append, race)
    })
    .await
    .expect("writers stalled");
    assert_eq!(
        result.unwrap(),
        AppendOutcome::Contended(AppendContention::Durable)
    );
    assert!(
        store.fail_readback.swap(false, Ordering::SeqCst),
        "unexpected fragment probe"
    );

    let witnessed = first.manifest_and_witness().await.unwrap();
    assert_eq!(
        witnessed.manifest.next_position(),
        LogPosition::from_offset(2)
    );

    // Acknowledging the previous upload must not allow the next append
    // to skip recovery, even when it uses the same writer handle.
    assert_eq!(
        first.append(vec![3]).await.unwrap(),
        LogPosition::from_offset(3)
    );
    let reader = first.reader(Default::default()).await.unwrap();
    let mut rows = vec![];
    for fragment in reader
        .scan(LogPosition::from_offset(1), Limits::UNLIMITED)
        .await
        .unwrap()
    {
        rows.extend(reader.read_records(&fragment).await.unwrap().1);
    }
    assert_eq!(
        rows,
        [1, 2, 3].map(|i| (LogPosition::from_offset(i), vec![i as u8]))
    );
}

#[tokio::test]
async fn another_fragment_at_the_same_position_is_not_proof_of_publication() {
    let store = Arc::new(FaultStore {
        fault: Fault::DelayFragmentAck,
        ..Default::default()
    });
    let first = open_or_initialize(store.clone(), "test", "first")
        .await
        .unwrap();
    let append = first.append_with_options_outcome(vec![1], None);
    let race = async {
        store.stored.notified().await;
        // Simulate a store violating immutability. Keep the same offset,
        // sequence and encoded size, but publish different contents.
        let key = s3wal::low_level::prefixed_fragment_path(
            "test",
            s3wal::low_level::FragmentSeqNo::BEGIN,
        );
        s3wal::low_level::Storage::new(store.clone())
            .delete(&key)
            .await
            .unwrap();
        let other = open_or_initialize(store.clone(), "test", "other")
            .await
            .unwrap();
        assert_eq!(
            other.append(vec![2]).await.unwrap(),
            LogPosition::from_offset(1)
        );
        store.resume.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(append, race)
    })
    .await
    .expect("writers stalled");
    assert_eq!(
        result.unwrap(),
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
}

#[tokio::test]
async fn delayed_upload_must_match_the_fragment_in_a_snapshot() {
    use crate::gc_recovery::{open, PREFIX};
    for replace in [false, true] {
        let store = Arc::new(FaultStore {
            fault: Fault::DelayFragmentAck,
            ..Default::default()
        });
        let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
        let first = open(&storage, "first").await;
        let append = first.append_with_options_outcome(vec![1], None);
        let race = async {
            store.stored.notified().await;
            if replace {
                // Simulate loss of the first upload before the peer opens.
                let key = s3wal::low_level::prefixed_fragment_path(
                    PREFIX,
                    s3wal::low_level::FragmentSeqNo::BEGIN,
                );
                storage.delete(&key).await.unwrap();
            }
            let peer = open(&storage, "peer").await;
            if replace {
                peer.append(vec![9]).await.unwrap();
            }
            for value in 2..=6 {
                peer.append(vec![value]).await.unwrap();
            }
            let root = peer.manifest_and_witness().await.unwrap().manifest;
            assert_eq!(root.snapshots[0].start, LogPosition::from_offset(1));
            store.resume.notify_one();
        };
        let (result, ()) = tokio::join!(append, race);
        let expected = if replace {
            AppendContention::Indeterminate
        } else {
            AppendContention::Durable
        };
        assert_eq!(result.unwrap(), AppendOutcome::Contended(expected));
    }
}

#[tokio::test]
async fn failed_retired_delete_preserves_outcome_and_next_recoverable_slot() {
    let store = Arc::new(FaultStore {
        fault: Fault::DeleteUnavailable,
        ..Default::default()
    });
    let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
    let stale = open_or_initialize(store.clone(), "test", "stale")
        .await
        .unwrap();
    let writer = open_or_initialize(store.clone(), "test", "writer")
        .await
        .unwrap();
    writer
        .append_many(vec![vec![1], vec![2], vec![3]])
        .await
        .unwrap();
    let next = LogPosition::from_offset(4);
    let cursors = s3wal::CursorStore::new(
        Default::default(),
        storage.clone(),
        "test".into(),
        "reader".into(),
    );
    cursors
        .init(
            &s3wal::CursorName::new("reader").unwrap(),
            s3wal::Cursor {
                position: next,
                epoch_us: 1,
                writer: "reader".into(),
            },
        )
        .await
        .unwrap();
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();

    store.triggered.store(true, Ordering::SeqCst);
    assert_eq!(
        stale
            .append_with_options_outcome(vec![99], None)
            .await
            .unwrap(),
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    assert!(matches!(
        writer.cleanup_retired_fragments().await,
        Err(s3wal::Error::StorageError(_))
    ));
    // The log is empty. The next valid fragment is #2, even though its
    // first record is #4. A sweep must leave this unpublished PUT alone.
    s3wal::low_level::upload_fragment(
        &storage,
        "test",
        s3wal::low_level::FragmentSeqNo::from_u64(2),
        next,
        vec![vec![4]],
        None,
        1,
    )
    .await
    .unwrap();
    store.triggered.store(false, Ordering::SeqCst);
    assert_eq!(writer.cleanup_retired_fragments().await.unwrap(), 1);
    let recovered = open_or_initialize(store, "test", "recover").await.unwrap();
    assert_eq!(
        recovered.append(vec![5]).await.unwrap(),
        LogPosition::from_offset(5)
    );
}

#[tokio::test]
async fn receipt_retirement_bounds_active_updates_and_leaves_the_writer_available() {
    use std::num::NonZeroUsize;
    let store = Arc::new(FaultStore {
        fault: Fault::BlockRetirement,
        ..Default::default()
    });
    let records: Vec<_> = (0..5).map(|i| (format!("key-{i}"), vec![i])).collect();
    let seed = crate::handles::open(store.inner.clone(), "test")
        .await
        .unwrap();
    let positions = seed.append_keyed(records.clone()).await.unwrap();
    seed.close().await.unwrap();
    let writer = crate::handles::open(store.clone(), "test").await.unwrap();
    let two = NonZeroUsize::new(2).unwrap();
    let options = s3wal::ReceiptCompactionOptions::default().with_page_concurrency(two);
    {
        // All five pages are ready. Neither active update can finish.
        let job = tokio::task::unconstrained(writer.compact_receipts_with_options(options));
        tokio::pin!(job);
        tokio::select! {
            done = &mut job => panic!("unexpected completion: {done:?}"),
            _ = store.stored.notified() => {}
        }
        assert_eq!(store.page_writes.load(Ordering::SeqCst), 2);
        let reader = crate::handles::open_reader(store.inner.clone(), "test")
            .await
            .unwrap();
        assert!(reader
            .manifest()
            .await
            .unwrap()
            .unwrap()
            .receipt_archive
            .is_some());
        assert_eq!(writer.append(vec![9]).await.unwrap().offset(), 6);
    }
    // Dropping the compaction releases its admission before the flush.
    writer.flush().await.unwrap();
    writer.close().await.unwrap();
    let storage = s3wal::low_level::Storage::new(store.inner.clone());
    assert_eq!(
        s3wal::low_level::compact_receipts_with_options(&storage, "test", options)
            .await
            .unwrap(),
        5
    );
    let reopened = crate::handles::open(store.inner.clone(), "test")
        .await
        .unwrap();
    assert_eq!(reopened.append_keyed(records).await.unwrap(), positions);
}

#[tokio::test]
async fn receipt_retirement_resumes_after_partial_failure() {
    use std::num::NonZeroUsize;
    let store = Arc::new(FaultStore {
        fault: Fault::SecondRetirementUnavailable,
        ..Default::default()
    });
    let records: Vec<_> = (0..5).map(|i| (format!("key-{i}"), vec![i])).collect();
    let seed = crate::handles::open(store.inner.clone(), "test")
        .await
        .unwrap();
    let positions = seed.append_keyed(records.clone()).await.unwrap();
    seed.close().await.unwrap();
    let storage = s3wal::low_level::Storage::new(store.clone());
    let options =
        s3wal::ReceiptCompactionOptions::default().with_page_concurrency(NonZeroUsize::MIN);
    assert!(matches!(
        s3wal::low_level::compact_receipts_with_options(&storage, "test", options).await,
        Err(s3wal::Error::StorageError(_))
    ));
    assert_eq!(store.page_writes.load(Ordering::SeqCst), 2);
    assert_eq!(crate::receipts::live_receipts(&storage, "test").await, 4);
    let writer = crate::handles::open(store.clone(), "test").await.unwrap();
    assert_eq!(
        writer.append_keyed(records.clone()).await.unwrap(),
        positions
    );
    assert_eq!(
        writer.compact_receipts_with_options(options).await.unwrap(),
        4
    );
    assert_eq!(writer.compact_receipts().await.unwrap(), 0);
    assert_eq!(writer.append_keyed(records).await.unwrap(), positions);
    assert!(matches!(
        writer.append_once("key-0", vec![99]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
}

#[tokio::test]
async fn sweep_falls_back_when_delimiter_listing_is_unsupported() {
    let store = Arc::new(FaultStore {
        fault: Fault::FlatListingOnly,
        ..Default::default()
    });
    super::gc_recovery::check_sparse_sweep(s3wal::low_level::Storage::new(store)).await;
}

#[tokio::test]
async fn sweep_resumes_after_a_full_thousand_key_batch() {
    let store = Arc::new(FaultStore {
        fault: Fault::SecondDeleteUnavailable,
        ..Default::default()
    });
    let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
    let writer = super::gc_recovery::seed(&storage, 1_002).await;
    let gc = s3wal::low_level::GarbageCollectionOptions::default();
    let prepared = writer
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .expect("expected a collection plan");
    writer
        .garbage_collect_phase2_update_manifest(&gc, &prepared)
        .await
        .unwrap();

    // The GC plan has retired 1,001 keys. Fail just after deleting 1,000.
    assert!(matches!(
        writer.cleanup_retired_fragments().await,
        Err(s3wal::Error::StorageError(_))
    ));
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    assert_eq!(writer.cleanup_retired_fragments().await.unwrap(), 1);
    assert_eq!(writer.cleanup_retired_fragments().await.unwrap(), 0);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 3);

    // The original GC plan includes the 1,001 fragments and their snapshots.
    // Two batches suffice even though the sweep already removed the fragments.
    writer
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 3 + 2);
    let reader = writer.reader(Default::default()).await.unwrap();
    reader.scrub(Limits::UNLIMITED).await.unwrap();
    assert_eq!(
        reader.oldest_position().await.unwrap(),
        LogPosition::from_offset(1_002)
    );
}

#[tokio::test]
async fn recovery_survives_a_failed_probe_then_a_lost_manifest_ack() {
    let store = Arc::new(FaultStore {
        fault: Fault::ManifestTimeout,
        ..Default::default()
    });
    let log = open_or_initialize(store.clone(), "test", "seed")
        .await
        .unwrap();
    log.close().await.unwrap();
    let first = LogPosition::from_offset(1);
    let storage = s3wal::low_level::Storage::new(store.clone());
    s3wal::low_level::upload_fragment(
        &storage,
        "test",
        s3wal::low_level::FragmentSeqNo::from_u64(1),
        first,
        vec![vec![1], vec![2]],
        None,
        s3wal::testing::now_micros(),
    )
    .await
    .unwrap();

    // A failed probe must not be interpreted as an empty slot.
    let before = storage
        .get_with_e_tag("test/manifest/MANIFEST")
        .await
        .unwrap();
    store.fail_readback.store(true, Ordering::SeqCst);
    assert!(matches!(
        open_or_initialize(store.clone(), "test", "first restart").await,
        Err(s3wal::Error::StorageError(_))
    ));
    assert_eq!(
        storage
            .get_with_e_tag("test/manifest/MANIFEST")
            .await
            .unwrap(),
        before
    );
    assert!(!store.triggered.load(Ordering::SeqCst));

    // The second restart publishes the orphan, but the response is lost.
    let recovered = open_or_initialize(store.clone(), "test", "second restart")
        .await
        .unwrap();
    assert!(store.triggered.load(Ordering::SeqCst));
    assert_eq!(recovered.append(vec![3]).await.unwrap(), first + 2usize);
    recovered.close().await.unwrap();

    let audit = open_or_initialize(store, "test", "audit").await.unwrap();
    crate::common::assert_numbered_replay(&audit, 3).await;
    audit.close().await.unwrap();
}

#[tokio::test]
async fn cancelling_after_one_delete_batch_preserves_the_plan() {
    use super::gc_recovery::{open, replay, seed, PREFIX};
    let store = Arc::new(FaultStore {
        fault: Fault::BlockSecondBatch,
        ..Default::default()
    });
    let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
    let writer = seed(&storage, 1_002).await;
    let gc = s3wal::low_level::GarbageCollectionOptions::default();
    // Cancel after one successful batch, while the second is in flight.
    tokio::select! {
        result = writer.garbage_collect(&gc, None) => panic!("unexpected completion: {result:?}"),
        _ = store.stored.notified() => {}
        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("second batch never started"),
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    let resumed = open(&storage, "resumed").await;
    let prepared = resumed
        .garbage_collect_phase1_compute_garbage(&gc, None)
        .await
        .unwrap()
        .unwrap();
    resumed
        .garbage_collect_phase3_delete_garbage(&gc, &prepared)
        .await
        .unwrap();
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        storage
            .list_prefix(&format!("{PREFIX}/log"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(replay(&storage, 1_002).await, [1_002u64 as u8]);
}

#[tokio::test]
async fn multi_writer_resolves_its_own_hidden_fragment_retry() {
    let store = Arc::new(FaultStore {
        fault: Fault::FragmentConflict,
        ..Default::default()
    });
    let writer = crate::handles::open_with_profile(
        store.clone(),
        "test",
        "writer",
        s3wal::Profile::MultiWriter,
    )
    .await
    .unwrap();
    let records = || vec![vec![1], vec![2]];
    let first = writer.append_many_once("batch", records()).await.unwrap();
    assert!(store.triggered.load(Ordering::SeqCst));
    assert_eq!(first, LogPosition::from_offset(1));
    writer.close().await.unwrap();
    let audit = open_or_initialize(store, "test", "audit").await.unwrap();
    assert_eq!(
        audit.append_many_once("batch", records()).await.unwrap(),
        first
    );
    assert_eq!(audit.append(vec![3]).await.unwrap(), first + 2usize);
}

#[tokio::test]
async fn destroy_can_resume_after_a_full_batch_of_deletes() {
    use s3wal::low_level::ManifestManagerFactory;

    let store = Arc::new(FaultStore {
        fault: Fault::SecondDeleteUnavailable,
        ..Default::default()
    });
    let storage = Arc::new(s3wal::low_level::Storage::new(store.clone()));
    let log = crate::handles::open(store, "resume").await.unwrap();
    log.close().await.unwrap();
    let (_, manifests) = s3wal::low_level::create_s3_factories(
        Default::default(),
        Default::default(),
        storage.clone(),
        "resume".into(),
        "test".into(),
        Arc::new(()),
        Arc::new(()),
    );
    for n in 1..=1_001 {
        let path = s3wal::low_level::prefixed_fragment_path(
            "resume",
            s3wal::low_level::FragmentSeqNo::from_u64(n),
        );
        storage
            .put_bytes(&path, vec![1], Default::default())
            .await
            .unwrap();
    }
    let publisher = manifests.open_publisher().await.unwrap();
    assert!(matches!(
        s3wal::low_level::destroy(&publisher).await,
        Err(s3wal::Error::StorageError(_))
    ));
    assert_eq!(storage.list_prefix("resume/log").await.unwrap().len(), 1);
    let reopened = manifests.open_publisher().await.unwrap();
    s3wal::low_level::destroy(&reopened).await.unwrap();
    assert!(storage.list_prefix("resume").await.unwrap().is_empty());
}

#[tokio::test]
async fn group_receipt_is_read_back_after_a_lost_acknowledgement() {
    let store = Arc::new(FaultStore {
        fault: Fault::GroupTimeout,
        ..Default::default()
    });
    let writer = open_or_initialize(store.clone(), "test", "writer")
        .await
        .unwrap();
    let batch = (0..128).map(|i| (i.to_string(), vec![23])).collect();
    let at = writer.append_keyed(batch).await.unwrap();
    assert!(store.triggered.load(Ordering::SeqCst));
    let peer = open_or_initialize(store, "test", "peer").await.unwrap();
    assert_eq!(peer.append_once("127", vec![23]).await.unwrap(), at[127]);
}
