//! Shared writer setup for the S3 tests and paired pressure runs.
use crate::pressure_api::{
    create_s3_factories, LogWriter, LogWriterOptions, S3LogWriter, SnapshotOptions, Storage,
};
use s3wal::{Error, Profile};
use std::sync::Arc;

pub(super) const PREFIX: &str = "recovery";

pub(super) const SMALL_SNAPSHOTS: SnapshotOptions = SnapshotOptions {
    snapshot_rollover_threshold: 2,
    fragment_rollover_threshold: 2,
};

pub(super) async fn open_with_profile(
    storage: &Arc<Storage>,
    name: &str,
    profile: Profile,
    snapshots: SnapshotOptions,
) -> S3LogWriter {
    let options = LogWriterOptions::from(profile).test_snapshots(snapshots);
    // Opening can recover an orphan and race yet another publication.
    // Retry only explicit pre-append contention, with a finite budget.
    let mut retries = 0;
    loop {
        let (fragments, manifests) = create_s3_factories(
            options.clone(),
            Default::default(),
            storage.clone(),
            PREFIX.into(),
            name.into(),
            Arc::new(()),
            Arc::new(()),
        );
        match LogWriter::open_or_initialize(options.clone(), name, fragments, manifests, None).await
        {
            Err(Error::LogContentionRetry) if retries < 3 => {
                retries += 1;
                tokio::task::yield_now().await;
            }
            Ok(writer) => return writer,
            Err(error) => panic!("opening {name} failed: {error:?}"),
        }
    }
}
