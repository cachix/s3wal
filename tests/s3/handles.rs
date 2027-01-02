//! Open the low-level handles used by storage and recovery tests.
use object_store::ObjectStore;
use s3wal::low_level::{LogReader, S3LogWriter};
use s3wal::{builder, Error, Profile};
use std::sync::Arc;

pub async fn open(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<S3LogWriter, Error> {
    s3wal::open(store, prefix)
        .await
        .map(s3wal::Writer::into_low_level)
}

pub async fn open_reader(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<LogReader, Error> {
    s3wal::open_reader(store, prefix)
        .await
        .map(s3wal::Reader::into_low_level)
}

pub async fn open_or_initialize(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    writer: &str,
) -> Result<S3LogWriter, Error> {
    open_with_profile(store, prefix, writer, Profile::Latency).await
}

pub async fn open_with_profile(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    writer: &str,
    profile: Profile,
) -> Result<S3LogWriter, Error> {
    builder(store, prefix)
        .writer_id(writer)
        .profile(profile)
        .open()
        .await
        .map(s3wal::Writer::into_low_level)
}
