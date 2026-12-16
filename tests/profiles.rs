use std::sync::Arc;
use std::time::Duration;

use futures::future::try_join_all;
use s3wal::{
    object_store::memory::InMemory, open_or_initialize, open_with_profile, AppendContention,
    AppendOptions, AppendOutcome, Limits, LogPosition, Profile,
};

#[tokio::test]
async fn profiles_share_positions_and_conditional_append_semantics() {
    let store = Arc::new(InMemory::new());
    let first = LogPosition::from_offset(1);
    let mut expected = Vec::new();
    for (index, profile) in [Profile::Latency, Profile::Throughput, Profile::MultiWriter]
        .into_iter()
        .enumerate()
    {
        let log = open_with_profile(store.clone(), "orders", "writer", profile)
            .await
            .unwrap();
        let position = first + index;
        let required = |start| Some(AppendOptions::default().with_required_fragment_start(start));
        let rejected = log
            .append_with_options_outcome(vec![99], required(position + 1u64))
            .await
            .unwrap();
        assert_eq!(
            rejected,
            AppendOutcome::Contended(AppendContention::Retryable)
        );
        let data = vec![index as u8];
        let committed = log
            .append_with_options_outcome(data.clone(), required(position))
            .await
            .unwrap();
        assert_eq!(committed, AppendOutcome::Committed(position));
        expected.push((position, data));
        log.close().await.unwrap();
    }
    let log = open_or_initialize(store, "orders", "audit").await.unwrap();
    let reader = log.reader(Default::default()).await.unwrap();
    let mut replay = Vec::new();
    for fragment in reader.scan(first, Limits::UNLIMITED).await.unwrap() {
        replay.extend(reader.read_records(&fragment).await.unwrap().1);
    }
    assert_eq!(replay, expected);
    log.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn throughput_batches_ready_appends_on_an_idle_writer() {
    let log = open_with_profile(
        Arc::new(InMemory::new()),
        "orders",
        "writer",
        Profile::Throughput,
    )
    .await
    .unwrap();
    // Poll all producers together, before the background flusher can run.
    let mut positions = try_join_all((0..16).map(|id| log.append(vec![id])))
        .await
        .unwrap();
    positions.sort_unstable();
    let first = LogPosition::from_offset(1);
    assert_eq!(
        positions,
        (0..16usize).map(|i| first + i).collect::<Vec<_>>()
    );
    let reader = log.reader(Default::default()).await.unwrap();
    let fragments = reader.scan(first, Limits::UNLIMITED).await.unwrap();
    assert_eq!(fragments.len(), 1);
    assert_eq!(
        reader.read_records(&fragments[0]).await.unwrap().1.len(),
        16
    );
    log.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_during_coalescing_still_wakes_the_flusher() {
    let log = open_with_profile(
        Arc::new(InMemory::new()),
        "orders",
        "writer",
        Profile::Throughput,
    )
    .await
    .unwrap();
    let reader = log.reader(Default::default()).await.unwrap();
    let mut submitted = Box::pin(log.append(vec![7]));
    assert!(futures::poll!(&mut submitted).is_pending());
    drop(submitted);

    // No second producer or pin release to wake a stalled flusher.
    tokio::time::timeout(Duration::from_secs(2), async {
        while reader.next_write_timestamp().await.unwrap() == LogPosition::from_offset(1) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled producer stranded its queued append");
    assert_eq!(
        reader.next_write_timestamp().await.unwrap(),
        LogPosition::from_offset(2)
    );
    log.close().await.unwrap();
}
