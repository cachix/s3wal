use crate::{gc_recovery::open_with_profile, meter::metered, requests::Requests, support};
use s3wal::low_level::{Limits, SnapshotOptions, Storage};
use s3wal::{LogPosition, Profile};
use std::sync::{atomic::Ordering::Relaxed, Arc};

const SMALL: SnapshotOptions = SnapshotOptions {
    fragment_rollover_threshold: 4,
    snapshot_rollover_threshold: 4,
};

#[tokio::test]
async fn fresh_batch_manifest_requests() {
    let rtt_ms =
        Requests::configured_rtt_ms(std::env::var_os("S3WAL_TEST_ENDPOINT").is_some()).unwrap();
    // Small batches also check for a peer publication after claiming.
    for (width, expected_gets) in [(16, 2), (128, 1)] {
        let requests = Requests::default();
        let (disk, counts) = metered(support::store_with_connector(requests.clone()));
        let writer = crate::handles::open(disk, "fresh").await.unwrap();
        requests.rtt_ms.store(rtt_ms.into(), Relaxed);
        for batch in 0..2 {
            let first = batch * width;
            let entries = (first..first + width)
                .map(|n| (n.to_string(), vec![23]))
                .collect();
            counts.manifest_gets.store(0, Relaxed);
            counts.manifest_get_us.store(0, Relaxed);
            requests.take();
            let start = std::time::Instant::now();
            let positions = writer.append_keyed(entries).await.unwrap();
            let elapsed = start.elapsed().as_micros();
            let gets = counts.manifest_gets.load(Relaxed);
            let manifest_us = counts.manifest_get_us.load(Relaxed);
            let http = requests.take().iter().sum::<u64>();
            eprintln!("fresh keys={width} batch={batch} manifest_gets={gets} us={elapsed} rtt_ms={rtt_ms} manifest_us={manifest_us} http={http}");
            assert_eq!(positions.len(), width);
            for (i, position) in positions.iter().enumerate() {
                assert_eq!(*position, LogPosition::from_offset((first + i + 1) as u64));
            }
            assert_eq!(gets, expected_gets);
        }
    }
}

#[tokio::test]
async fn multi_writer_uses_its_tail_read_before_claiming_archived_keys() {
    let (disk, counts) = metered(support::store());
    let client =
        |name| crate::handles::open_with_profile(disk.clone(), "retry", name, Profile::MultiWriter);
    let solo = client("solo").await.unwrap();
    let batch = client("batch").await.unwrap();
    let conflict = client("conflict").await.unwrap();
    let writer = client("writer").await.unwrap();
    let entries = vec![("a", vec![1]), ("b", vec![2])];
    let positions = writer.append_keyed(entries.clone()).await.unwrap();
    assert_eq!(writer.compact_receipts().await.unwrap(), 2);
    counts.claim_puts.store(0, Relaxed);
    counts.manifest_gets.store(0, Relaxed);
    assert_eq!(solo.append_once("a", vec![1]).await.unwrap(), positions[0]);
    assert_eq!(batch.append_keyed(entries).await.unwrap(), positions);
    assert!(matches!(
        conflict.append_once("a", vec![9]).await,
        Err(s3wal::Error::IdempotencyConflict)
    ));
    assert_eq!(counts.manifest_gets.load(Relaxed), 3);
    assert_eq!(counts.claim_puts.load(Relaxed), 0);
}

#[tokio::test]
async fn wide_batch_filters_archived_keys_before_assigning_new_positions() {
    let (disk, counts) = metered(support::store());
    let writer = crate::handles::open(disk.clone(), "mixed").await.unwrap();
    let stale = crate::handles::open(disk.clone(), "mixed").await.unwrap();
    let mut entries: Vec<_> = (0..17).map(|i| (i.to_string(), vec![i])).collect();
    let mut positions = writer.append_keyed(entries.clone()).await.unwrap();
    assert_eq!(writer.compact_receipts().await.unwrap(), 17);
    entries.insert(1, ("x".into(), vec![51]));
    entries.insert(4, ("y".into(), vec![52]));
    entries.push(entries[0].clone());
    positions.insert(1, LogPosition::from_offset(18));
    positions.insert(4, LogPosition::from_offset(19));
    positions.push(positions[0]);
    counts.fragment_gets.store(0, Relaxed);
    assert_eq!(stale.append_keyed(entries).await.unwrap(), positions);
    assert_eq!(counts.fragment_gets.load(Relaxed), 0);
    assert_eq!(
        crate::receipts::live_receipts(&Storage::new(disk), "mixed").await,
        2
    );
}

#[tokio::test]
async fn archived_batch_retry_cost_scales_with_claim_pages() {
    use aws_lc_rs::digest::{digest, SHA256};
    for single_page in [false, true] {
        let (disk, counts) = metered(support::store());
        let stale = crate::handles::open(disk.clone(), "retry").await.unwrap();
        let writer = crate::handles::open(disk.clone(), "retry").await.unwrap();
        let entries: Vec<_> = (0..)
            .map(|n| n.to_string())
            .filter(|key| !single_page || digest(&SHA256, key.as_bytes()).as_ref()[0] < 4)
            .take(128)
            .map(|key| (key, vec![23]))
            .collect();
        let positions = writer.append_keyed(entries.clone()).await.unwrap();
        assert_eq!(writer.compact_receipts().await.unwrap(), entries.len());
        let store = Storage::new(disk.clone());
        let pages = store
            .list_prefix("retry/idempotency/claims")
            .await
            .unwrap()
            .len();
        let fresh = crate::handles::open(disk, "retry").await.unwrap();
        for (name, client) in [("stale", stale), ("fresh", fresh)] {
            counts.claim_puts.store(0, Relaxed);
            counts.claim_gets.store(0, Relaxed);
            counts.claim_bytes.store(0, Relaxed);
            counts.manifest_gets.store(0, Relaxed);
            let batch = entries.clone();
            let start = std::time::Instant::now();
            let result = client.append_keyed(batch).await.unwrap();
            let elapsed = start.elapsed().as_micros();
            let puts = counts.claim_puts.load(Relaxed);
            let gets = counts.claim_gets.load(Relaxed);
            let bytes = counts.claim_bytes.load(Relaxed);
            let manifest_gets = counts.manifest_gets.load(Relaxed);
            eprintln!("retry client={name} pages={pages} puts={puts} gets={gets} bytes={bytes} us={elapsed} manifest_gets={manifest_gets}");
            assert_eq!(result, positions);
            assert_eq!((gets, puts, bytes), (0, 0, 0));
            assert_eq!(manifest_gets, usize::from(name == "stale"));
            assert_eq!(crate::receipts::live_receipts(&store, "retry").await, 0);
        }
    }
}

#[tokio::test]
async fn limited_scan_only_reads_the_first_branch() {
    let (disk, counts) = metered(support::store());
    let store = Arc::new(Storage::new(disk));
    let writer = open_with_profile(&store, "producer", Profile::Latency, SMALL).await;
    for i in 0..80 {
        writer.append(vec![i]).await.unwrap();
    }
    let reader = writer.reader(Default::default()).await.unwrap();
    let manifest = reader.manifest().await.unwrap().unwrap();
    let depth = manifest.snapshots[0].depth as usize;
    assert!(depth > 1);
    let at = LogPosition::from_offset(1);
    for (max_files, max_bytes, expected, gets) in [
        (Some(0), None, 0, 0),
        (Some(1), None, 1, depth),
        (None, Some(1), 1, depth),
        (None, Some(0), 1, depth),
        (Some(5), None, 5, depth + 1),
    ] {
        let limits = Limits {
            max_files,
            max_bytes,
            max_records: None,
        };
        counts.snapshot_gets.store(0, Relaxed);
        let mut more = false;
        let files = reader
            .scan_with_cache(&manifest, at, limits, &mut more)
            .await
            .unwrap();
        assert_eq!(files.len(), expected);
        assert!(more);
        assert_eq!(counts.snapshot_gets.load(Relaxed), gets, "{limits:?}");
    }
    counts.snapshot_gets.store(0, Relaxed);
    assert_eq!(reader.scan(at, Limits::UNLIMITED).await.unwrap().len(), 80);
    assert!(counts.snapshot_gets.load(Relaxed) > depth + 1);
    writer.close().await.unwrap();
}

struct Pause(tokio::sync::Semaphore);

#[async_trait::async_trait]
impl s3wal::low_level::MarkDirty for Pause {
    async fn mark_dirty(&self, _: LogPosition, _: usize) -> std::result::Result<(), s3wal::Error> {
        let _permit = self.0.acquire().await.unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn copy_limits_in_flight_data_and_rolls_over_across_pages() {
    use s3wal::low_level::{create_s3_factories, FragmentManagerFactory, LogWriterOptions};
    for (n, size, in_flight) in [
        (273, 1, 8),
        (3, 2 * 1024 * 1024, 1),
        (2, 4 * 1024 * 1024, 1),
    ] {
        let (disk, counts) = metered(Arc::new(object_store::memory::InMemory::new()));
        let store = Arc::new(Storage::new(disk.clone()));
        let writer = open_with_profile(&store, "source", Profile::Latency, SMALL).await;
        for i in 0..n {
            writer.append(vec![i as u8; size]).await.unwrap();
        }
        let reader = writer.reader(Default::default()).await.unwrap();
        let pause = Arc::new(Pause(tokio::sync::Semaphore::new(0)));
        let (ff, mf) = create_s3_factories(
            LogWriterOptions::default().test_snapshots(SMALL),
            Default::default(),
            store,
            "dest".into(),
            "copy".into(),
            pause.clone(),
            Arc::new(()),
        );
        let publisher = ff.make_publisher().await.unwrap();
        counts.fragment_gets.store(0, Relaxed);
        let copy =
            s3wal::low_level::copy(&reader, LogPosition::from_offset(1), &publisher, mf, None);
        // The only pending operation should be the blocked dirty hook,
        // even if Tokio's cooperative budget is exhausted by the scan.
        let copy = tokio::task::unconstrained(copy);
        tokio::pin!(copy);
        assert!(futures::poll!(&mut copy).is_pending());
        assert_eq!(counts.fragment_gets.load(Relaxed), in_flight);
        pause.0.add_permits(1);
        copy.await.unwrap();
        assert_eq!(counts.fragment_gets.load(Relaxed), n);
        let dest = crate::handles::open_reader(disk, "dest").await.unwrap();
        let root = dest.manifest().await.unwrap().unwrap();
        assert!(root.fragments.len() <= SMALL.fragment_rollover_threshold);
        assert_eq!(root.next_position().offset(), n as u64 + 1);
        assert_eq!(
            root.setsum,
            reader.manifest().await.unwrap().unwrap().setsum
        );
        dest.scrub(Limits::UNLIMITED).await.unwrap();
        writer.close().await.unwrap();
    }
}
