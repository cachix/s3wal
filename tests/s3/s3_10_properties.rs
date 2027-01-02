use std::sync::Arc;

use setsum::Setsum;

use proptest::prelude::{ProptestConfig, Strategy};
use rand::RngCore;

use s3wal::low_level::{
    Fragment, FragmentSeqNo, Garbage, Manifest, Snapshot, SnapshotOptions, SnapshotPointer,
};
use s3wal::{Error, LogPosition};

use crate::mocks::MockManifestPublisher;

/// A mutable snapshot cache for testing that supports interior mutability.
pub struct TestingSnapshotCache {
    snapshots: std::sync::Mutex<Vec<Snapshot>>,
}

impl Default for TestingSnapshotCache {
    fn default() -> Self {
        Self {
            snapshots: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl TestingSnapshotCache {
    pub fn with_snapshots(snapshots: Vec<Snapshot>) -> Self {
        Self {
            snapshots: std::sync::Mutex::new(snapshots),
        }
    }

    pub fn add_snapshots(&self, new_snapshots: Vec<Snapshot>) {
        self.snapshots.lock().unwrap().extend(new_snapshots);
    }
}

#[async_trait::async_trait]
impl s3wal::low_level::SnapshotCache for TestingSnapshotCache {
    async fn get(&self, ptr: &SnapshotPointer) -> Result<Option<Snapshot>, Error> {
        Ok(self
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .find(|x| x.setsum == ptr.setsum)
            .cloned())
    }

    async fn put(&self, _: &SnapshotPointer, _: &Snapshot) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct FragmentDelta {
    pub num_bytes: u64,
    pub num_records: u64,
    pub setsum: Setsum,
}

impl FragmentDelta {
    fn arbitrary() -> impl Strategy<Value = Self> {
        (1..8_000_000u64, 1..1000u64).prop_map(|(num_bytes, num_records)| {
            let mut setsum = Setsum::default();
            let mut rng = rand::thread_rng();
            let mut bytes = [0u8; 24];
            rng.fill_bytes(&mut bytes);
            setsum.insert(&bytes);
            FragmentDelta {
                num_bytes,
                num_records,
                setsum,
            }
        })
    }
}

fn deltas_to_fragment_sequence(deltas: &[FragmentDelta]) -> Vec<Fragment> {
    let mut fragments: Vec<Fragment> = vec![];
    for delta in deltas.iter() {
        let fragment = if let Some(recent) = fragments.last() {
            let next_seq_no = recent.seq_no.successor().expect("seq_no overflow in test");
            Fragment {
                path: s3wal::low_level::unprefixed_fragment_path(next_seq_no),
                num_bytes: delta.num_bytes,
                setsum: delta.setsum,
                seq_no: next_seq_no,
                start: recent.limit,
                limit: recent.limit + delta.num_records,
            }
        } else {
            Fragment {
                path: s3wal::low_level::unprefixed_fragment_path(FragmentSeqNo::from_u64(1)),
                num_bytes: delta.num_bytes,
                setsum: delta.setsum,
                seq_no: FragmentSeqNo::from_u64(1),
                start: LogPosition::from_offset(1),
                limit: LogPosition::from_offset(1) + delta.num_records,
            }
        };
        fragments.push(fragment);
    }
    fragments
}

proptest::proptest! {
    #[test]
    fn manifests(deltas in proptest::collection::vec(FragmentDelta::arbitrary(), 1000)) {
        let mut manifest = Manifest::new_empty("test");
        let fragments = deltas_to_fragment_sequence(&deltas);
        for fragment in fragments.into_iter() {
            assert!(manifest.can_apply_fragment(&fragment));
            manifest.apply_fragment(fragment);
        }
    }
}

proptest::proptest! {
    #[test]
    fn test_manifests_with_snapshots(deltas in proptest::collection::vec(FragmentDelta::arbitrary(), 1000), snapshot_rollover_threshold in 2..100usize, fragment_rollover_threshold in 2..100usize) {
        let mut manifest = Manifest::new_empty("test");
        let fragments = deltas_to_fragment_sequence(&deltas);
        for fragment in fragments.into_iter() {
            assert!(manifest.can_apply_fragment(&fragment));
            manifest.apply_fragment(fragment);
            if let Some(snapshot) = manifest.generate_snapshot(SnapshotOptions {
                snapshot_rollover_threshold,
                fragment_rollover_threshold,
            }, "test") {
                assert!(manifest.apply_snapshot(&snapshot).is_ok());
            }
        }
    }
}

proptest::proptest! {
    #![proptest_config(ProptestConfig {
        cases: 5, .. ProptestConfig::default()
    })]

    #[test]
    fn test_manifests_garbage(deltas in proptest::collection::vec(FragmentDelta::arbitrary(), 1..75)) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut manifest = Manifest::new_empty("test");
        println!("deltas = {deltas:#?}");
        let fragments = deltas_to_fragment_sequence(&deltas);
        println!("fragments = {fragments:#?}");
        for fragment in fragments.into_iter() {
            assert!(manifest.can_apply_fragment(&fragment));
            manifest.apply_fragment(fragment);
        }
        eprintln!("starting manifest = {manifest:#?}");
        let start = manifest.oldest_position();
        let limit = manifest.next_position();
        let cache = Arc::new(TestingSnapshotCache::default());
        let mock_publisher = MockManifestPublisher::new();
        let mut count = 0;
        let mut last_limit = 0;
        for offset in start.offset()..=limit.offset() {
            let position = LogPosition::from_offset(offset);
            let Some(garbage) = rt.block_on(Garbage::new(&manifest, &*cache, &mock_publisher, position)).unwrap() else {
                continue;
            };
            let dropped = garbage.setsum_to_discard;
            if garbage.is_empty() {
                continue;
            }
            let Some(new_manifest) = manifest.apply_garbage(garbage.clone()).unwrap() else {
                panic!("garbage fail {garbage:#?}");
            };
            // NOTE(rescrv):  This looks wrong.  It is not.
            //
            // Reasoning:  Garbage collection only advances a prefix of collected.  It doesn't
            // affect the totality of data that has been written, which is what gets captured by
            // manifest.setsum.  The relationship is collected + active = manifest.setsum.
            assert_eq!(manifest.setsum, new_manifest.setsum, "manifest.setsum mismatch");
            assert_eq!(manifest.collected + dropped, new_manifest.collected, "manifest.collected mismatch");
            assert!(new_manifest.scrub().is_ok(), "scrub error");
            count += 1;
            last_limit = offset;
        }
        assert!(count >= 1);
        assert!(LogPosition::from_offset(last_limit) == manifest.next_position());
    }
}

proptest::proptest! {
    #![proptest_config(ProptestConfig {
        cases: 1, .. ProptestConfig::default()
    })]

    #[test]
    fn test_manifests_with_snapshots_garbage(deltas in proptest::collection::vec(FragmentDelta::arbitrary(), 1..100), snapshot_rollover_threshold in 2..3usize, fragment_rollover_threshold in 2..3usize) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut manifest = Manifest::new_empty("test");
        println!("deltas = {deltas:#?}");
        let fragments = deltas_to_fragment_sequence(&deltas);
        println!("fragments = {fragments:#?}");
        let mut snapshots = vec![];
        for fragment in fragments.iter().cloned() {
            assert!(manifest.can_apply_fragment(&fragment));
            manifest.apply_fragment(fragment);
            if let Some(snapshot) = manifest.generate_snapshot(SnapshotOptions {
                snapshot_rollover_threshold,
                fragment_rollover_threshold,
            }, "test") {
                assert!(manifest.apply_snapshot(&snapshot).is_ok());
                snapshots.push(snapshot);
            }
        }
        eprintln!("starting manifest = {manifest:#?}");
        let start = manifest.oldest_position();
        let limit = manifest.next_position();
        let cache = Arc::new(TestingSnapshotCache::with_snapshots(snapshots.clone()));
        let mock_publisher = MockManifestPublisher::new();
        eprintln!("[{:?}, {:?})", start, limit);
        let mut last_initial_seq_no = FragmentSeqNo::from_u64(0);
        for offset in start.offset()..=limit.offset() {
            let position = LogPosition::from_offset(offset);
            let garbage = rt.block_on(Garbage::new(&manifest, &*cache, &mock_publisher, position)).unwrap();
            // The snapshot tree must give exactly the same retention boundary
            // as a flat walk of the original immutable fragments.
            let expected = fragments.iter().rev().find(|f| f.limit <= position).map(|f| f.limit);
            assert_eq!(garbage.as_ref().map(|g| g.first_to_keep), expected);
            let Some(garbage) = garbage else {
                continue;
            };
            let dropped = garbage.setsum_to_discard;
            cache.add_snapshots(garbage.snapshots_to_make.clone());
            if garbage.is_empty() {
                continue;
            }
            let new_manifest = manifest.apply_garbage(garbage.clone()).unwrap().unwrap();
            assert_eq!(manifest.setsum, new_manifest.setsum, "manifest.setsum mismatch");
            assert_eq!(manifest.collected + dropped, new_manifest.collected, "manifest.collected mismatch");
            assert!(new_manifest.scrub().is_ok(), "scrub error");
            assert!(new_manifest.initial_seq_no.is_some() || new_manifest.initial_offset.is_none());
            if new_manifest.initial_seq_no.is_some() {
                assert!(new_manifest.initial_seq_no.unwrap() >= last_initial_seq_no);
                last_initial_seq_no = new_manifest.initial_seq_no.unwrap();
            }
        }
        assert_eq!(
            last_initial_seq_no,
            fragments
                .last()
                .unwrap()
                .seq_no
                .successor()
                .expect("seq_no overflow in test")
        );
    }
}

proptest::proptest! {
    #![proptest_config(ProptestConfig {
        cases: 100, .. ProptestConfig::default()
    })]

    #[test]
    fn test_manifests_with_snapshots_that_collide(deltas in proptest::collection::vec(FragmentDelta::arbitrary(), 16..32), snapshot_rollover_threshold in 2..=2usize, fragment_rollover_threshold in 2..=2usize) {
        // NOTE(rescrv):
        // Consider a snapshot tree that gets pruned to:
        // [MANIFEST] -> [SNAP C] -> [SNAP B] -> [SNAP A] -> [ONE FRAG]
        // All three manifests will have the same setsum.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut manifest = Manifest::new_empty("test");
        println!("deltas = {deltas:#?}");
        let fragments = deltas_to_fragment_sequence(&deltas);
        println!("fragments = {fragments:#?}");
        let mut snapshots = vec![];
        for fragment in fragments.into_iter() {
            assert!(manifest.can_apply_fragment(&fragment));
            manifest.apply_fragment(fragment);
            if let Some(snapshot) = manifest.generate_snapshot(SnapshotOptions {
                snapshot_rollover_threshold,
                fragment_rollover_threshold,
            }, "test") {
                assert!(manifest.apply_snapshot(&snapshot).is_ok());
                snapshots.push(snapshot);
            }
        }
        let cache = Arc::new(TestingSnapshotCache::with_snapshots(snapshots.clone()));
        let mock_publisher = MockManifestPublisher::new();
        // Pick as victim the most recent snapshot and select so that we keep just one snapshot and
        // one frag within that snapshot.
        assert!(!manifest.snapshots.is_empty());
        let victim = &manifest.snapshots[manifest.snapshots.len() - 1];
        eprintln!("victim = {victim:?}");
        eprintln!("position = {:?}", victim.limit - 1);
        let garbage = rt.block_on(Garbage::new(&manifest, &*cache, &mock_publisher, victim.limit - 1)).unwrap();
        if let Some(plan) = garbage {
            let mut keys = std::collections::HashSet::new();
            for snap in &plan.snapshots_to_make {
                assert!(keys.insert(&snap.path));
                assert_ne!(snap.snapshots.len(), 1);
                assert!(plan.snapshots_to_drop.iter().all(|old| old.path_to_snapshot != snap.path));
            }
            manifest.apply_garbage(plan).unwrap().unwrap().scrub().unwrap();
        }
    }
}

#[tokio::test]
async fn split_preserves_an_unchanged_leaf_with_a_deeper_pointer() {
    // Older splits could leave a parent pointer to a shallower object
    // because both had the same setsum and storage key.
    let mut manifest = Manifest::new_empty("test");
    let cache = TestingSnapshotCache::default();
    let deltas = (1..=5)
        .map(|id| {
            let mut setsum = Setsum::default();
            setsum.insert(&[id]);
            FragmentDelta {
                num_bytes: 1,
                num_records: 2,
                setsum,
            }
        })
        .collect::<Vec<_>>();
    for fragment in deltas_to_fragment_sequence(&deltas) {
        manifest.apply_fragment(fragment);
        if let Some(snapshot) =
            manifest.generate_snapshot(crate::gc_recovery::SMALL_SNAPSHOTS, "test")
        {
            manifest.apply_snapshot(&snapshot).unwrap();
            cache.add_snapshots(vec![snapshot]);
        }
    }
    manifest.snapshots[1].depth = 2;
    let kept = &manifest.snapshots[1];
    // The cutoff is inside the first fragment of the second leaf.
    let plan = Garbage::new(
        &manifest,
        &cache,
        &MockManifestPublisher::new(),
        kept.start + 1usize,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(plan.first_to_keep, kept.start);
    assert!(plan.snapshots_to_make.is_empty());
    assert_eq!(plan.snapshots_to_drop, manifest.snapshots[..1]);
    let updated = manifest.apply_garbage(plan.clone()).unwrap().unwrap();
    assert_eq!(updated.snapshots, std::slice::from_ref(kept));
    assert_eq!(updated.apply_garbage(plan).unwrap(), None);
}

#[test]
fn leaf_rollover_keeps_the_direct_tail() {
    let mut manifest = Manifest::new_empty("test");
    let options = SnapshotOptions::default();
    let count = options.fragment_rollover_threshold;
    let delta = FragmentDelta {
        num_bytes: 1,
        num_records: 1,
        ..Default::default()
    };
    let fragments = deltas_to_fragment_sequence(&vec![delta; count + 2]);
    for frag in &fragments[..count] {
        manifest.apply_fragment(frag.clone());
    }
    assert!(manifest.generate_snapshot(options, "test").is_none());
    for frag in &fragments[count..] {
        manifest.apply_fragment(frag.clone());
    }
    let leaf = manifest.generate_snapshot(options, "test").unwrap();
    assert_eq!(leaf.fragments, fragments[..count]);
    manifest.apply_snapshot(&leaf).unwrap();
    assert_eq!(manifest.fragments, fragments[count..]);
    assert_eq!(
        manifest.next_fragment_seq_no(),
        fragments.last().unwrap().seq_no.successor()
    );
}
