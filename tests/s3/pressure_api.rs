//! API bindings for the shared pressure workload.
pub(crate) use s3wal::low_level::{
    create_s3_factories, storage, Limits, LogReader, LogWriter, LogWriterOptions, S3LogWriter,
    SnapshotOptions, Storage,
};
use s3wal::{Error, LogPosition};

pub(crate) async fn oldest_position(reader: &LogReader) -> Result<LogPosition, Error> {
    reader.oldest_position().await
}

pub(crate) async fn next_position(reader: &LogReader) -> Result<LogPosition, Error> {
    reader.next_position().await
}
