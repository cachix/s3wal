//! Pull-based replay. Each stream owns its manifest witness and never spawns a task.
use std::borrow::Borrow;
use std::time::Duration;
use std::vec::IntoIter;

use futures::{stream, StreamExt};

use crate::{
    Error, Fragment, Limits, LogPosition, LogReader, ManifestAndWitness, ManifestRefresh,
    S3LogWriter,
};

/// One verified log record. Save `position + 1u64` after processing it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    pub position: LogPosition,
    pub data: Vec<u8>,
}

/// A fallible stream of records in increasing position order.
pub type RecordStream<'a> = stream::BoxStream<'a, Result<Record, Error>>;

const MIN_POLL: Duration = Duration::from_millis(25);
const MAX_POLL: Duration = Duration::from_secs(1);

struct Replay<R> {
    reader: R,
    next: LogPosition,
    follow: bool,
    view: Option<ManifestAndWitness>,
    previous: Option<crate::FragmentSeqNo>,
    fragments: IntoIter<Fragment>,
    records: IntoIter<(LogPosition, Vec<u8>)>,
}

impl<R: Borrow<LogReader> + Send> Replay<R> {
    async fn advance(&mut self) -> Result<Option<Record>, Error> {
        let reader = self.reader.borrow();
        let mut delay = MIN_POLL;
        loop {
            for (position, data) in self.records.by_ref() {
                // A checkpoint can point into the middle of the first batch.
                if position < self.next {
                    continue;
                }
                if position != self.next {
                    return Err(Error::CorruptFragment("non-contiguous replay".into()));
                }
                self.next += 1usize;
                return Ok(Some(Record { position, data }));
            }
            if let Some(fragment) = self.fragments.next() {
                if !(fragment.start <= self.next && self.next < fragment.limit) {
                    return Err(Error::CorruptManifest("gap in replay".into()));
                }
                // Include the boundary between scan windows and tail refreshes.
                if self
                    .previous
                    .is_some_and(|seq| seq.successor() != Some(fragment.seq_no))
                {
                    return Err(Error::CorruptManifest(
                        "fragment sequence gap during replay".into(),
                    ));
                }
                let (_, rows, _, _) = reader.read_records(&fragment).await?;
                self.previous = Some(fragment.seq_no);
                self.records = rows.into_iter();
                continue;
            }

            if self.view.is_none() {
                self.view = Some(
                    reader
                        .manifest_and_witness()
                        .await?
                        .ok_or(Error::UninitializedLog)?,
                );
            }
            let view = self.view.as_ref().unwrap();
            let manifest = &view.manifest;
            if self.next < manifest.oldest_timestamp() {
                return Err(Error::GarbageCollected);
            }
            if self.next < manifest.next_write_timestamp() {
                // Bound snapshot traversal and metadata, even on a long log.
                let limits = Limits {
                    max_records: Some((manifest.next_write_timestamp() - self.next).min(1024)),
                    max_files: Some(128),
                    ..Limits::UNLIMITED
                };
                self.fragments = reader
                    .scan_with_cache(manifest, self.next, limits, &mut false)
                    .await?
                    .into_iter();
                if self.fragments.len() == 0 {
                    return Err(Error::CorruptManifest("missing replay range".into()));
                }
                continue;
            }
            if !self.follow {
                return Ok(None);
            }
            tokio::time::sleep(delay).await;
            match reader.refresh_manifest(view).await? {
                ManifestRefresh::Changed(updated) => self.view = Some(*updated),
                ManifestRefresh::Unchanged => (),
                ManifestRefresh::Missing => return Err(Error::UninitializedLog),
            }
            delay = (delay * 2).min(MAX_POLL);
        }
    }
}

fn records<'a>(
    reader: impl Borrow<LogReader> + Send + 'a,
    next: LogPosition,
    follow: bool,
    view: Option<ManifestAndWitness>,
) -> RecordStream<'a> {
    let replay = Replay {
        reader,
        next,
        follow,
        view,
        previous: None,
        fragments: IntoIter::default(),
        records: IntoIter::default(),
    };
    stream::try_unfold(replay, |mut state| async move {
        Ok(state.advance().await?.map(|record| (record, state)))
    })
    .boxed()
}

impl LogReader {
    /// Replay from an inclusive position through the manifest seen on first poll.
    pub fn replay_from(&self, from: LogPosition) -> RecordStream<'_> {
        records(self, from, false, None)
    }

    /// Replay from an inclusive position, then follow new publications.
    pub fn tail_from(&self, from: LogPosition) -> RecordStream<'_> {
        records(self, from, true, None)
    }

    /// Capture the current end now and follow only subsequent records.
    pub async fn tail(&self) -> Result<RecordStream<'_>, Error> {
        let view = self
            .manifest_and_witness()
            .await?
            .ok_or(Error::UninitializedLog)?;
        Ok(records(
            self,
            view.manifest.next_write_timestamp(),
            true,
            Some(view),
        ))
    }
}

impl S3LogWriter {
    /// Replay from an inclusive position through the manifest seen on first poll.
    /// Fails with [Error::GarbageCollected] if the start has already expired.
    pub fn replay_from(&self, from: LogPosition) -> RecordStream<'static> {
        records(self.stream_reader(), from, false, None)
    }

    /// Resume at an inclusive checkpoint and keep following new publications.
    pub fn tail_from(&self, from: LogPosition) -> RecordStream<'static> {
        records(self.stream_reader(), from, true, None)
    }

    /// Capture the current end now and follow new publications. Drop to stop polling.
    pub async fn tail(&self) -> Result<RecordStream<'static>, Error> {
        let reader = self.stream_reader();
        let view = reader
            .manifest_and_witness()
            .await?
            .ok_or(Error::UninitializedLog)?;
        Ok(records(
            reader,
            view.manifest.next_write_timestamp(),
            true,
            Some(view),
        ))
    }
}
