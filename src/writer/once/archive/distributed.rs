//! Isolate the same copy-on-write merge used by compact_receipts. Unlike the
//! ordered bulk-load benchmark, each update spans the whole key space.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

#[derive(Default)]
pub(super) struct Reads {
    objects: AtomicUsize,
    bytes: AtomicUsize,
}

impl Reads {
    pub(super) fn take(&self) -> (usize, usize) {
        (self.objects.swap(0, Relaxed), self.bytes.swap(0, Relaxed))
    }

    pub(super) fn record(&self, len: usize) {
        self.objects.fetch_add(1, Relaxed);
        self.bytes.fetch_add(len, Relaxed);
    }
}

pub(super) fn key(i: u64) -> String {
    hash(format!("operation-{i}").as_bytes())
}

pub(super) fn entries(start: u64, count: u64, payload: &str) -> Entries {
    (start..start + count)
        .map(|i| {
            (
                key(i),
                (payload.to_owned(), LogPosition::from_offset(i + 1)),
            )
        })
        .collect()
}

async fn bytes(store: &Storage, paths: &[String]) -> u64 {
    let mut total = 0;
    for path in paths {
        total += store.head(path).await.unwrap().size;
    }
    total
}

#[tokio::test]
#[ignore = "builds a million-key receipt archive on local disk"]
async fn distributed_archive_costs() {
    measure(Layout::Current).await;
}

#[tokio::test]
#[ignore = "control for distributed_archive_costs with the previous packed layout"]
async fn uniform_archive_costs() {
    measure(Layout::Uniform).await;
}

async fn measure(layout: Layout) {
    const N: u64 = 1_000_000;
    let temp = tempfile::tempdir().unwrap();
    let store = Storage::new(Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(temp.path()).unwrap(),
    ));
    let payload = hash(b"payload");
    let proposal = || {
        let mut merge = Merge::new(&store, "log");
        merge.layout = layout;
        merge
    };
    let mut seed = proposal();
    let root = seed.build(None, entries(0, N, &payload)).await.unwrap();
    eprintln!(
        "archive keys={N} objects={} bytes={}",
        seed.created.len(),
        bytes(&store, &seed.created).await
    );

    for n in [1, 16, 1024, 8192] {
        let mut merge = proposal();
        let incoming = entries(N, n, &payload);
        let start = Instant::now();
        let next = merge.build(Some(root.clone()), incoming).await.unwrap();
        let elapsed = start.elapsed();
        eprintln!(
            "archive new={n} replaced={} written={} bytes_replaced={} bytes_written={} reads={} bytes_read={} merge_ms={}",
            merge.obsolete.len(),
            merge.created.len(),
            bytes(&store, &merge.obsolete).await,
            bytes(&store, &merge.created).await,
            merge.tree.reads.objects.load(Relaxed),
            merge.tree.reads.bytes.load(Relaxed),
            elapsed.as_millis()
        );
        // Check historical and new entries in digest order with the bounded reader cache.
        let cache = Archive::default();
        let mut probes: Vec<_> = (0..N)
            .step_by(10000)
            .chain(N..N + n)
            .map(|i| (key(i), i))
            .collect();
        probes.sort_unstable();
        for (k, i) in probes {
            assert_eq!(
                cache
                    .find(&merge.tree, next.clone(), &k, &payload)
                    .await
                    .unwrap(),
                Some(LogPosition::from_offset(i + 1))
            );
        }
        // Every trial starts at the same immutable root.
        remove(&store, &merge.created).await.unwrap();
    }

    // Include the entire merge, even when finishing it takes idle calls.
    // Each policy starts at the same immutable generation.
    let protected: HashSet<_> = seed.created.into_iter().collect();
    let cycle = FOLD_AT / GROUP;
    for (policy, groups) in [
        ("single", cycle),
        ("staged", cycle),
        ("sustained", 2 * cycle),
        ("direct", cycle),
    ] {
        let mut current = root.clone();
        let mut written = 0;
        let mut read = 0;
        let mut puts = 0;
        let mut gets = 0;
        let tree = Tree::new(&store, "log");
        for i in 0..groups + cycle - 1 {
            let from = N + (i * GROUP) as u64;
            let added = if i < groups { GROUP } else { 0 };
            let incoming = entries(from, added as u64, &payload);
            let mut merge = proposal();
            current = match policy {
                "direct" => {
                    let dir = merge.tree.directory(&current).await.unwrap();
                    merge
                        .build_tree(Some((current, dir)), incoming)
                        .await
                        .unwrap()
                }
                "single" if i + 1 == cycle => {
                    let super::Index { base: dir, runs } =
                        merge.tree.index(&current).await.unwrap();
                    merge.fold_all(current, dir, runs, incoming).await.unwrap()
                }
                _ => merge.build(Some(current), incoming).await.unwrap(),
            };
            let size = bytes(&store, &merge.created).await;
            written += size;
            read += merge.tree.reads.bytes.load(Relaxed);
            puts += merge.created.len();
            gets += merge.tree.reads.objects.load(Relaxed);
            // Keep the original root available for the other policy.
            merge.obsolete.retain(|p| !protected.contains(p));
            remove(&store, &merge.obsolete).await.unwrap();
            let index = tree.index(&current).await.unwrap();
            let pending = index.runs.iter().filter(|r| r.pending).count();
            let checked = &merge.checked;
            eprintln!("cycle policy={policy} step={} added={added} pending={pending} written={size} total={written} read={read} puts={puts} gets={gets} reused={} saved={} retained_peak={}",i+1, checked.hits, checked.saved, checked.peak);
            let end = N + (groups.min(i + 1) * GROUP) as u64;
            let cache = Archive::default();
            for index in [0, N - 1, N, end - GROUP as u64, end - 1] {
                assert_eq!(
                    cache
                        .find(&merge.tree, current.clone(), &key(index), &payload)
                        .await
                        .unwrap(),
                    Some(LogPosition::from_offset(index + 1))
                );
            }
            if i + 1 >= groups && index.runs.is_empty() {
                break;
            }
        }
        assert!(tree.index(&current).await.unwrap().runs.is_empty());
    }
}
