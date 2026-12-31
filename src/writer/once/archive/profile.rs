//! Linux, single-thread Tokio and in-memory storage. Count only the
//! allocations requested on the test thread during each merge.
use super::{
    distributed::{entries, key},
    *,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::os::unix::fs::FileExt;

struct Count;

#[global_allocator]
static ALLOC: Count = Count;

thread_local! {
    static STATS: Cell<(u64, u64)> = const { Cell::new((0,0)) };
}

fn charge(bytes: usize) {
    let _ = STATS.try_with(|stats| {
        let (calls, total) = stats.get();
        stats.set((calls + 1, total + bytes as u64));
    });
}

// SAFETY: all requests are forwarded to System with the original
// arguments. Updating a const thread-local Cell does not allocate.
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        charge(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        charge(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        charge(size);
        unsafe { System.realloc(p, layout, size) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) }
    }
}

fn cpu(clock: &std::fs::File) -> u64 {
    let mut buf = [0; 128];
    let len = clock.read_at(&mut buf, 0).unwrap();
    std::str::from_utf8(&buf[..len])
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[tokio::test]
#[ignore = "profiles CPU and allocations over three million-key archive trials"]
async fn receipt_merge_profile() {
    const N: u64 = 1_000_000;
    let store = Storage::in_memory();
    let clock = std::fs::File::open("/proc/thread-self/schedstat").unwrap();
    let payload = hash(b"payload");
    let mut seed = Merge::new(&store, "log");
    let root = seed.build(None, entries(0, N, &payload)).await.unwrap();
    let keep: HashSet<_> = seed.created.into_iter().collect();
    for trial in 0..3 {
        for (case, n, steps) in [
            ("small", 1024, 8),
            ("staged", GROUP, 15),
            ("uncached", 1024, 8),
        ] {
            let mut current = root.clone();
            let mut all = vec![];
            let cache = Archive::default();
            let directories = Archive::default();
            for step in 1..=steps {
                let added = if step <= 8 { n } else { 0 };
                let start = N + ((step - 1) * n) as u64;
                let incoming = entries(start, added as u64, &payload);
                let mut merge = Merge::new(&store, "log");
                if case != "uncached" {
                    merge.cache = Some(&directories);
                }
                let begin = cpu(&clock);
                STATS.set((0, 0));
                current = merge.build(Some(current), incoming).await.unwrap();
                let (allocs, bytes) = STATS.get();
                let ns = cpu(&clock) - begin;
                let (gets, read) = merge.tree.reads.take();
                let size = store
                    .head(&format!("{}{current}", merge.tree.root))
                    .await
                    .unwrap()
                    .size;
                eprintln!("profile trial={trial} case={case} step={step} cpu_ns={ns} allocs={allocs} bytes={bytes} gets={gets} read={read} root={size}");
                let end = N + (step.min(8) * n) as u64;
                for i in [0, N - 1, N, end - 1] {
                    assert_eq!(
                        cache
                            .find(&merge.tree, current.clone(), &key(i), &payload)
                            .await
                            .unwrap(),
                        Some(LogPosition::from_offset(i + 1))
                    );
                }
                merge.obsolete.retain(|p| !keep.contains(p));
                remove(&store, &merge.obsolete).await.unwrap();
                all.extend(merge.created);
            }
            if case == "staged" {
                assert!(Tree::new(&store, "log")
                    .index(&current)
                    .await
                    .unwrap()
                    .runs
                    .is_empty());
            }
            remove(&store, &all).await.unwrap();
        }
    }
}
