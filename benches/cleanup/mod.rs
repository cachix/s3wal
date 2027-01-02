//! Measure one sweep at a time, rebuilding retired objects outside each sample.
use std::sync::Arc;
use std::time::Instant;

use futures::{stream, StreamExt, TryStreamExt};
use s3wal::low_level::{
    upload_fragment, Fragment, FragmentSeqNo, Limits, Manifest, ManifestManagerFactory,
    S3LogWriter, Storage,
};
use s3wal::{Cursor, CursorName, CursorStore, Error, LogPosition};

use super::{Suite, PREFIX};

const RETIRED: u64 = 1_000;

async fn upload(storage: &Storage, count: u64) -> Result<Vec<Fragment>, Error> {
    stream::iter(1..=count)
        .map(|n| async move {
            let seq_no = FragmentSeqNo::from_u64(n);
            let start = LogPosition::from_offset(n);
            let (path, setsum, size) = upload_fragment(
                storage,
                PREFIX,
                seq_no,
                start,
                vec![n.to_le_bytes().to_vec()],
                None,
                1,
            )
            .await?;
            Ok(Fragment {
                path,
                seq_no,
                start,
                limit: start + 1u64,
                num_bytes: size as u64,
                setsum,
            })
        })
        .buffered(32)
        .try_collect()
        .await
}

impl Suite {
    pub(super) async fn cleanup(&self, backend: &str, warmup: usize) -> Result<(), Error> {
        println!(
            "backend={backend} samples={} warmup={warmup} unit=sweep",
            self.samples
        );
        print!(
            "{:>10} {:>9} {:>10} {:>10}",
            "live", "retired", "p50 ms", "p95 ms"
        );
        if self.requests.is_some() {
            for label in ["GET", "LIST", "Delete", "Other", "HTTP/op"] {
                print!(" {label:>9}");
            }
        }
        println!();

        for live in [512, 10_000] {
            let storage = self.storage();
            let (fragments, manifests) = self.factories(storage.clone(), "writer");
            // Publish real fragments and snapshots in bulk to avoid rewriting
            // the manifest thousands of times before the first measurement.
            let mut manifest = Manifest::new_empty("bench");
            for fragment in upload(&storage, live + RETIRED).await? {
                manifest.apply_fragment(fragment);
                if let Some(snapshot) =
                    manifest.generate_snapshot(self.options.test_snapshot_options(), "bench")
                {
                    let path = format!("{PREFIX}/{}", snapshot.path);
                    storage
                        .put_bytes(
                            &path,
                            serde_json::to_vec(&snapshot).unwrap(),
                            object_store::PutMode::Create.into(),
                        )
                        .await
                        .map_err(Arc::new)?;
                    manifest.apply_snapshot(&snapshot)?;
                }
            }
            manifests.init_manifest(&manifest).await?;
            let writer =
                S3LogWriter::open(self.options.clone(), "writer", fragments, manifests, None)
                    .await?;
            let first = LogPosition::from_offset(RETIRED + 1);
            let cursors = CursorStore::new(
                Default::default(),
                storage.clone(),
                PREFIX.into(),
                "reader".into(),
            );
            cursors
                .init(
                    &CursorName::new("reader").unwrap(),
                    Cursor {
                        position: first,
                        epoch_us: 1,
                        writer: "reader".into(),
                    },
                )
                .await?;
            writer.garbage_collect(&Default::default(), None).await?;

            let reader = writer
                .reader(Default::default())
                .await
                .expect("open reader");
            let retained = reader.scan(first, Limits::UNLIMITED).await?;
            assert_eq!(retained.len() as u64, live);
            let mut expected = retained
                .iter()
                .map(|f| format!("{PREFIX}/{}", f.path))
                .collect::<Vec<_>>();
            expected.sort_unstable();
            for retired in [0, 1, 100, 101, RETIRED] {
                self.sweep(&writer, &storage, live, retired, warmup).await?;
                let mut keys = storage
                    .list_prefix(&format!("{PREFIX}/log/"))
                    .await
                    .map_err(Arc::new)?;
                keys.sort_unstable();
                assert_eq!(keys, expected);
            }
            writer.close().await?;
        }
        Ok(())
    }

    async fn sweep(
        &self,
        writer: &S3LogWriter,
        storage: &Storage,
        live: u64,
        retired: u64,
        warmup: usize,
    ) -> Result<(), Error> {
        let mut times = Vec::with_capacity(self.samples);
        let mut requests = [0u64; 4];
        for i in 0..warmup + self.samples {
            upload(storage, retired).await?;
            if let Some(counter) = &self.requests {
                counter.take();
            }
            let start = Instant::now();
            let removed = writer.cleanup_retired_fragments().await?;
            let elapsed = start.elapsed();
            assert_eq!(removed as u64, retired);
            if i >= warmup {
                times.push(elapsed);
                if let Some(counter) = &self.requests {
                    for (total, count) in requests.iter_mut().zip(counter.take()) {
                        *total += count;
                    }
                }
            }
        }
        times.sort_unstable();
        let ms = |p: usize| times[(self.samples * p).div_ceil(100) - 1].as_secs_f64() * 1e3;
        print!("{live:>10} {retired:>9} {:>10.2} {:>10.2}", ms(50), ms(95));
        if self.requests.is_some() {
            for count in requests.into_iter().chain([requests.iter().sum()]) {
                print!(" {:>9.2}", count as f64 / self.samples as f64);
            }
        }
        println!();
        Ok(())
    }
}
