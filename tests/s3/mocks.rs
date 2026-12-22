use std::collections::HashMap;
use std::sync::Mutex;

use setsum::Setsum;

use s3wal::ManifestWitness;
use s3wal::{
    Error, FragmentSeqNo, Garbage, GarbageCollectionOptions, LogPosition, Manifest,
    ManifestAndWitness, ManifestPublisher, Snapshot, SnapshotPointer,
};

/// A mock ManifestPublisher that delegates snapshot_load to a SnapshotCache.
/// Used in tests to provide snapshot loading without needing full storage infrastructure.
#[derive(Debug, Default)]
pub struct MockManifestPublisher {
    snapshots: Mutex<HashMap<SnapshotPointer, Snapshot>>,
}

impl MockManifestPublisher {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl ManifestPublisher<(FragmentSeqNo, LogPosition)> for MockManifestPublisher {
    async fn recover(&mut self) -> Result<(), s3wal::Error> {
        Ok(())
    }

    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, s3wal::Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    fn assign_timestamp(&self, _record_count: usize) -> Option<(FragmentSeqNo, LogPosition)> {
        None
    }

    async fn publish_fragment(
        &self,
        _pointer: &(FragmentSeqNo, LogPosition),
        _path: &str,
        _messages_len: u64,
        _num_bytes: u64,
        _setsum: Setsum,
        _required_fragment_start: Option<LogPosition>,
    ) -> Result<LogPosition, s3wal::Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    async fn garbage_applies_cleanly(&self, _garbage: &Garbage) -> Result<bool, s3wal::Error> {
        Ok(false)
    }

    async fn apply_garbage(&self, _garbage: Garbage) -> Result<(), s3wal::Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    async fn compute_garbage(
        &self,
        _options: &GarbageCollectionOptions,
        _first_to_keep: LogPosition,
    ) -> Result<Option<Garbage>, s3wal::Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    async fn snapshot_install(&self, snapshot: &Snapshot) -> Result<SnapshotPointer, s3wal::Error> {
        let pointer = snapshot.to_pointer();
        let mut snapshots = self.snapshots.lock().unwrap();
        snapshots.insert(pointer.clone(), snapshot.clone());
        Ok(pointer)
    }

    async fn snapshot_load(
        &self,
        pointer: &SnapshotPointer,
    ) -> Result<Option<Snapshot>, s3wal::Error> {
        let snapshots = self.snapshots.lock().unwrap();
        Ok(snapshots.get(pointer).cloned())
    }

    fn shutdown(&self) {}

    async fn manifest_head(&self, _: &ManifestWitness) -> Result<bool, Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    async fn manifest_load(&self) -> Result<Option<(Manifest, ManifestWitness)>, Error> {
        Err(s3wal::Error::UninitializedLog)
    }

    fn manifest_target(&self) -> (&s3wal::Storage, &str) {
        unreachable!("this mock has no backing log")
    }

    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
        Ok(None)
    }
}
