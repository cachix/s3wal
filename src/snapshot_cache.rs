use std::sync::Arc;

use crate::{Error, Snapshot, SnapshotPointer};

/// A cache for snapshots.
#[async_trait::async_trait]
pub trait SnapshotCache: Send + Sync + 'static {
    /// Get a snapshot from the cache.
    async fn get(&self, ptr: &SnapshotPointer) -> Result<Option<Snapshot>, Error>;
    /// Put a snapshot into the cache.
    async fn put(&self, ptr: &SnapshotPointer, snapshot: &Snapshot) -> Result<(), Error>;
}

#[async_trait::async_trait]
impl SnapshotCache for () {
    async fn get(&self, _: &SnapshotPointer) -> Result<Option<Snapshot>, Error> {
        Ok(None)
    }

    async fn put(&self, _: &SnapshotPointer, _: &Snapshot) -> Result<(), Error> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl SnapshotCache for Arc<dyn SnapshotCache> {
    async fn get(&self, ptr: &SnapshotPointer) -> Result<Option<Snapshot>, Error> {
        self.as_ref().get(ptr).await
    }

    async fn put(&self, ptr: &SnapshotPointer, snapshot: &Snapshot) -> Result<(), Error> {
        self.as_ref().put(ptr, snapshot).await
    }
}

// Keep immutable metadata only. Fragment contents, manifests and retention
// boundaries are always read from storage. Scope the cache to one log.
#[derive(Default)]
pub(crate) struct RecentSnapshots {
    entries: std::sync::Mutex<std::collections::VecDeque<(SnapshotPointer, Snapshot, usize)>>,
}

#[async_trait::async_trait]
impl SnapshotCache for RecentSnapshots {
    async fn get(&self, ptr: &SnapshotPointer) -> Result<Option<Snapshot>, Error> {
        let mut entries = self.entries.lock().unwrap();
        let Some(i) = entries.iter().position(|(key, _, _)| key == ptr) else {
            return Ok(None);
        };
        let hit = entries.remove(i).unwrap();
        let snapshot = hit.1.clone();
        entries.push_back(hit);
        Ok(Some(snapshot))
    }

    async fn put(&self, ptr: &SnapshotPointer, snapshot: &Snapshot) -> Result<(), Error> {
        const CAPACITY: usize = 4 * 1024 * 1024;
        let size = std::mem::size_of::<(SnapshotPointer, Snapshot, usize)>()
            + ptr.path_to_snapshot.len()
            + snapshot.path.len()
            + snapshot.writer.len()
            + snapshot
                .fragments
                .iter()
                .map(|f| std::mem::size_of_val(f) + f.path.len())
                .sum::<usize>()
            + snapshot
                .snapshots
                .iter()
                .map(|s| std::mem::size_of_val(s) + s.path_to_snapshot.len())
                .sum::<usize>();
        if size > CAPACITY {
            return Ok(());
        }
        let mut entries = self.entries.lock().unwrap();
        if entries.iter().any(|(key, _, _)| key == ptr) {
            return Ok(());
        }
        let mut used = entries.iter().map(|e| e.2).sum::<usize>();
        while entries.len() >= 512 || used + size > CAPACITY {
            used -= entries.pop_front().unwrap().2;
        }
        entries.push_back((ptr.clone(), snapshot.clone(), size));
        Ok(())
    }
}
