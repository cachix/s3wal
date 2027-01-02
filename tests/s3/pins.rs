use std::sync::Arc;

use crate::handles::open_with_profile;
use futures::poll;
use s3wal::low_level::AppendOptions;
use s3wal::{Error, LogPosition, Profile};

const PROFILES: [Profile; 3] = [Profile::Latency, Profile::Throughput, Profile::MultiWriter];

fn requiring(start: LogPosition) -> Option<AppendOptions> {
    Some(AppendOptions::default().with_required_fragment_start(start))
}

#[tokio::test]
async fn keyed_publication_cannot_move_a_pinned_append() {
    for profile in PROFILES {
        let log = open_with_profile(super::support::store(), "log", "writer", profile)
            .await
            .unwrap();
        let reader = log.reader(Default::default()).await.unwrap();
        let pin = log.acquire_fragment_pin(1).await.unwrap();
        let start = reader.next_position().await.unwrap();
        assert_eq!(log.append_once("key", vec![1]).await.unwrap(), start);
        // A new pin cannot join a group bound to the old start.
        assert!(matches!(
            log.acquire_fragment_pin(1).await,
            Err(Error::Backoff)
        ));
        let result = log
            .append_many_with_options(vec![vec![2]], None, Some(pin))
            .await;
        assert!(
            matches!(result, Err(Error::LogContentionRetry)),
            "{profile:?} {result:?}"
        );
        assert_eq!(reader.next_position().await.unwrap(), start + 1u64);
        let fresh = log.acquire_fragment_pin(1).await.unwrap();
        assert_eq!(
            log.append_many_with_options(vec![vec![3]], None, Some(fresh))
                .await
                .unwrap(),
            start + 1u64
        );
    }
}

#[tokio::test]
async fn collection_cannot_move_a_pinned_append() {
    for profile in PROFILES {
        let store = super::support::store();
        let log = open_with_profile(store.clone(), "log", "collector", profile)
            .await
            .unwrap();
        let reader = log.reader(Default::default()).await.unwrap();
        let pin = log.acquire_fragment_pin(1).await.unwrap();
        let peer = crate::handles::open(store, "log").await.unwrap();
        let end = peer.append(vec![1]).await.unwrap() + 1u64;
        reader
            .update_intrinsic_cursor(end, 1, "reader", false)
            .await
            .unwrap()
            .unwrap();
        log.garbage_collect(&Default::default(), None)
            .await
            .unwrap();
        assert_eq!(reader.oldest_position().await.unwrap(), end);
        let result = log
            .append_many_with_options(vec![vec![2]], None, Some(pin))
            .await;
        assert!(
            matches!(result, Err(Error::LogContentionRetry)),
            "{profile:?} {result:?}"
        );
        assert_eq!(reader.next_position().await.unwrap(), end);
    }
}

#[tokio::test]
async fn incompatible_request_cannot_split_a_pinned_generation() {
    for profile in PROFILES {
        let log = open_with_profile(super::support::store(), "log", "writer", profile)
            .await
            .unwrap();
        let a = log.acquire_fragment_pin(1).await.unwrap();
        let b = log.acquire_fragment_pin(1).await.unwrap();
        let start = LogPosition::from_offset(1);
        let mut first =
            Box::pin(log.append_many_with_options(vec![vec![1]], requiring(start), Some(a)));
        assert!(poll!(&mut first).is_pending());
        let (middle, last) = tokio::join!(
            biased;
            log.append_with_options(vec![2], requiring(start + 1u64)),
            log.append_many_with_options(vec![vec![3]], None, Some(b)),
        );
        assert!(
            matches!(middle, Err(Error::Backoff)),
            "{profile:?} {middle:?}"
        );
        assert_eq!(first.await.unwrap(), start);
        assert_eq!(last.unwrap(), start + 1u64);
        let view = log.manifest_and_witness().await.unwrap();
        assert_eq!(view.manifest.fragments.len(), 1);
    }
}

#[tokio::test]
async fn admission_rejection_preserves_queued_work_and_other_pins() {
    for profile in PROFILES {
        let log = open_with_profile(super::support::store(), "log", "writer", profile)
            .await
            .unwrap();
        let a = log.acquire_fragment_pin(1).await.unwrap();
        let b = log.acquire_fragment_pin(1).await.unwrap();
        let c = log.acquire_fragment_pin(1).await.unwrap();
        let mut first = Box::pin(log.append_many_with_options(vec![vec![1]], None, Some(a)));
        assert!(poll!(&mut first).is_pending());
        assert!(matches!(
            log.append_many(vec![]).await,
            Err(Error::EmptyBatch)
        ));
        let reject = AppendOptions::default().with_admission_predicate(Arc::new(|_| false));
        let result = log
            .append_many_with_options(vec![vec![2]], Some(reject), Some(b))
            .await;
        assert!(matches!(result, Err(Error::AdmissionRejected)));
        let small = log.acquire_fragment_pin(0).await.unwrap();
        let too_large = log
            .append_many_with_options(vec![vec![4]], None, Some(small))
            .await;
        assert!(matches!(too_large, Err(Error::LogContentionRetry)));
        let last = log
            .append_many_with_options(vec![vec![3]], None, Some(c))
            .await;
        let start = LogPosition::from_offset(1);
        assert_eq!(first.await.unwrap(), start);
        assert_eq!(last.unwrap(), start + 1u64);
        let view = log.manifest_and_witness().await.unwrap();
        assert_eq!(view.manifest.fragments.len(), 1);
    }
}

#[tokio::test]
async fn retired_pin_cannot_disrupt_a_recovered_writer() {
    for profile in PROFILES {
        let store = super::support::store();
        let peer = open_with_profile(store.clone(), "log", "peer", profile)
            .await
            .unwrap();
        peer.append(vec![1]).await.unwrap();
        let log = open_with_profile(store, "log", "collector", profile)
            .await
            .unwrap();
        let reader = log.reader(Default::default()).await.unwrap();
        let retired = log.acquire_fragment_pin(1).await.unwrap();

        // A tail extension alone lets GC rebase. Have the peer cancel the
        // plan with a stricter bound so publication retires the writer.
        let cutoff = reader.next_position().await.unwrap();
        reader
            .update_intrinsic_cursor(cutoff, 1, "reader", false)
            .await
            .unwrap()
            .unwrap();
        let gc = Default::default();
        let prepared = log
            .garbage_collect_phase1_compute_garbage(&gc, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer.append(vec![2]).await.unwrap(), cutoff);
        assert!(peer
            .garbage_collect_phase1_compute_garbage(&gc, Some(LogPosition::from_offset(1)))
            .await
            .unwrap()
            .is_none());
        assert!(matches!(
            log.garbage_collect_phase2_update_manifest(&gc, &prepared)
                .await,
            Err(Error::GarbageCollectionPrecondition(_))
        ));

        let fresh = log.acquire_fragment_pin(1).await.unwrap();
        let held = log.acquire_fragment_pin(1).await.unwrap();
        let mut queued = Box::pin(log.append_many_with_options(vec![vec![3]], None, Some(fresh)));
        assert!(poll!(&mut queued).is_pending());
        let stale = log
            .append_many_with_options(vec![vec![99]], None, Some(retired))
            .await;
        assert!(matches!(stale, Err(Error::LogContentionRetry)));
        let last = log
            .append_many_with_options(vec![vec![4]], None, Some(held))
            .await;
        assert_eq!(queued.await.unwrap(), cutoff + 1u64);
        assert_eq!(last.unwrap(), cutoff + 2u64);
        assert_eq!(reader.next_position().await.unwrap(), cutoff + 3u64);
    }
}

#[tokio::test]
async fn missing_gc_cursor_leaves_a_pin_usable() {
    let log = crate::handles::open(super::support::store(), "log")
        .await
        .unwrap();
    let pin = log.acquire_fragment_pin(1).await.unwrap();
    assert!(matches!(
        log.garbage_collect(&Default::default(), None).await,
        Err(Error::NoSuchCursor(_))
    ));
    assert_eq!(
        log.append_many_with_options(vec![vec![1]], None, Some(pin))
            .await
            .unwrap(),
        LogPosition::from_offset(1)
    );
}
