use crate::{gc_recovery::open_with_profile, meter::metered, support};
use s3wal::{Limits, LogPosition, Profile, SnapshotOptions, Storage};
use std::sync::{atomic::Ordering::Relaxed, Arc};

const SMALL: SnapshotOptions = SnapshotOptions {
    fragment_rollover_threshold: 4,
    snapshot_rollover_threshold: 4,
};

#[tokio::test]
async fn fresh_batch_manifest_requests() {
    for width in [16, 128] {
        let (disk, counts) = metered(support::store());
        let writer = s3wal::open(disk, "fresh").await.unwrap();
        let entries = (0..width).map(|n| (n.to_string(), vec![23])).collect();
        counts.manifest_gets.store(0, Relaxed);
        let start = std::time::Instant::now();
        let positions = writer.append_keyed(entries).await.unwrap();
        let elapsed = start.elapsed().as_micros();
        let gets = counts.manifest_gets.load(Relaxed);
        eprintln!("fresh keys={width} manifest_gets={gets} us={elapsed}");
        assert_eq!(positions.len(), width);
        assert_eq!(gets, 1);
    }
}

#[tokio::test]
async fn archived_batch_retry_cost_scales_with_claim_pages() {
    use aws_lc_rs::digest::{digest, SHA256};
    for single_page in [false, true] {
        let (disk, counts) = metered(support::store());
        let stale = s3wal::open(disk.clone(), "retry").await.unwrap();
        let writer = s3wal::open(disk.clone(), "retry").await.unwrap();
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
        let fresh = s3wal::open(disk, "retry").await.unwrap();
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
            let budget = if name == "stale" { pages } else { 0 };
            assert!(gets <= budget && puts <= 3 * budget);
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
impl s3wal::MarkDirty for Pause {
    async fn mark_dirty(&self, _: LogPosition, _: usize) -> std::result::Result<(), s3wal::Error> {
        let _permit = self.0.acquire().await.unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn copy_limits_in_flight_data_and_rolls_over_across_pages() {
    use s3wal::{create_s3_factories, FragmentManagerFactory, LogWriterOptions};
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
        let copy = s3wal::copy(&reader, LogPosition::from_offset(1), &publisher, mf, None);
        // The only pending operation should be the blocked dirty hook,
        // even if Tokio's cooperative budget is exhausted by the scan.
        let copy = tokio::task::unconstrained(copy);
        tokio::pin!(copy);
        assert!(futures::poll!(&mut copy).is_pending());
        assert_eq!(counts.fragment_gets.load(Relaxed), in_flight);
        pause.0.add_permits(1);
        copy.await.unwrap();
        assert_eq!(counts.fragment_gets.load(Relaxed), n);
        let dest = s3wal::open_reader(disk, "dest").await.unwrap();
        let root = dest.manifest().await.unwrap().unwrap();
        assert!(root.fragments.len() <= SMALL.fragment_rollover_threshold);
        assert_eq!(root.next_write_timestamp().offset(), n as u64 + 1);
        assert_eq!(
            root.setsum,
            reader.manifest().await.unwrap().unwrap().setsum
        );
        dest.scrub(Limits::UNLIMITED).await.unwrap();
        writer.close().await.unwrap();
    }
}
