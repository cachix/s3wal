//! Deterministic I/O interleavings against the real writer, reader and GC.
//! S3WAL_SEED=42 cargo test --test simulation -- --nocapture
use std::sync::{Arc, Mutex};

use futures::{stream::BoxStream, TryStreamExt};
use object_store::{memory::InMemory, path::Path, *};
use rand::{rngs::StdRng, Rng, SeedableRng};
use s3wal::{open, LogPosition, Record, S3LogWriter};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Write {
    Claim,
    Fragment,
    Manifest,
    Commit,
}

#[derive(Clone, Copy, Debug)]
struct Cut {
    write: Write,
    after: bool,
    timeout: bool,
}

impl Cut {
    fn uploaded(self) -> bool {
        matches!(self.write, Write::Manifest | Write::Commit)
            || (self.write == Write::Fragment && self.after)
    }
}

#[derive(Debug, Default)]
struct Network {
    disk: InMemory,
    cut: Mutex<Option<Cut>>,
    paused: Notify,
    resume: Notify,
}

impl std::fmt::Display for Network {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("simulated network")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Network {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let write = if path.as_ref().contains("/idempotency/") {
            if matches!(opts.mode, PutMode::Create) {
                Write::Claim
            } else {
                Write::Commit
            }
        } else if path.as_ref().ends_with(".s3wal") {
            Write::Fragment
        } else if path.as_ref().ends_with("/MANIFEST") {
            Write::Manifest
        } else {
            return self.disk.put_opts(path, payload, opts).await;
        };
        let cut = {
            let mut scheduled = self.cut.lock().unwrap();
            scheduled.take_if(|cut| cut.write == write)
        };
        let Some(cut) = cut else {
            return self.disk.put_opts(path, payload, opts).await;
        };
        let mut put = self.disk.put_opts(path, payload, opts);
        let stored = if cut.after {
            Some((&mut put).await?)
        } else {
            None
        };
        self.paused.notify_one();
        self.resume.notified().await;
        if cut.timeout {
            return Err(Error::Generic {
                store: "simulated network",
                source: std::io::Error::from(std::io::ErrorKind::TimedOut).into(),
            });
        }
        match stored {
            Some(result) => Ok(result),
            None => put.await,
        }
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.disk.get_opts(path, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.disk.put_multipart_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.disk.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.disk.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.disk.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.disk.copy_opts(from, to, opts).await
    }
}

fn pos(offset: usize) -> LogPosition {
    LogPosition::from_offset(offset as u64)
}

async fn collect(log: &S3LogWriter, from: usize) {
    log.reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(pos(from), from as u64, "model", false)
        .await
        .unwrap();
    log.garbage_collect(&Default::default(), None)
        .await
        .unwrap();
}

async fn simulate(seed: u64) {
    let store = Arc::new(Network::default());
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model = Vec::new();
    let mut first = 1;
    let mut keys = Vec::new();
    // Visit every side of every PUT, varying the other writer and failure mode.
    for step in 0..8 {
        let cut = Cut {
            write: [
                Write::Claim,
                Write::Fragment,
                Write::Manifest,
                Write::Commit,
            ][step / 2],
            after: step % 2 == 1,
            timeout: rng.gen(),
        };
        let crash = rng.gen_bool(0.33);
        let same = rng.gen_bool(0.4);
        let key = format!("k{step}");
        let data = vec![step as u8];
        let peer = if same {
            key.clone()
        } else {
            format!("other{step}")
        };
        let peer_data = if same {
            data.clone()
        } else {
            vec![step as u8 + 100]
        };
        let before = model.len() + 1;
        let expected = pos(before + usize::from(!same && !cut.uploaded()));
        let peer_position = pos(before + usize::from(!same && cut.uploaded()));

        let writer = open(store.clone(), "log").await.unwrap();
        *store.cut.lock().unwrap() = Some(cut);
        let mut delayed = Box::pin(writer.append_once(&key, data.clone()));
        tokio::select! {
            biased;
            result = &mut delayed => panic!("seed={seed} step={step} missed {cut:?}: {result:?}"),
            _ = store.paused.notified() => {}
        }
        // Opening another writer can recover an uploaded but unpublished slot.
        let other = open(store.clone(), "log").await.unwrap();
        let observed = other.append_once(&peer, peer_data.clone()).await.unwrap();
        assert_eq!(observed, peer_position, "seed={seed} step={step} {cut:?}");
        if crash {
            drop(delayed);
        } else {
            store.resume.notify_one();
            match delayed.await {
                Ok(actual) => assert_eq!(actual, expected, "seed={seed} step={step}"),
                Err(s3wal::Error::StorageError(_)) if cut.timeout => {}
                Err(err) => panic!("seed={seed} step={step} {cut:?}: {err:?}"),
            }
        }
        drop(writer);
        drop(other);
        let recovered = open(store.clone(), "log").await.unwrap();
        assert_eq!(
            recovered.append_once(&key, data.clone()).await.unwrap(),
            expected
        );
        if !same {
            model.push(Record {
                position: peer_position,
                data: peer_data,
            });
        }
        model.push(Record {
            position: expected,
            data: data.clone(),
        });
        model.sort_by_key(|r| r.position);
        keys.push((key, data, expected));
        if rng.gen_bool(0.5) && first < model.len() {
            first = rng.gen_range(first + 1..=model.len());
            collect(&recovered, first).await;
        }
        let (key, data, expected) = &keys[rng.gen_range(0..keys.len())];
        assert_eq!(
            recovered.append_once(key, data.clone()).await.unwrap(),
            *expected
        );
        let replay = recovered
            .replay_from(pos(first))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            replay,
            model[first - 1..],
            "seed={seed} step={step} {cut:?}"
        );
    }
}

#[tokio::test]
async fn seeded_recovery() {
    let seeds = match std::env::var("S3WAL_SEED") {
        Ok(value) => vec![value.parse().expect("S3WAL_SEED must be a u64")],
        Err(_) => (0..16).collect(),
    };
    for seed in seeds {
        eprintln!("S3WAL_SEED={seed}");
        simulate(seed).await;
    }
}

#[tokio::test]
async fn unresolved_key_is_never_reissued_after_gc() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Commit,
        after: false,
        timeout: false,
    });
    let mut pending = Box::pin(writer.append_once("lost", vec![42]));
    tokio::select! {
        result = &mut pending => panic!("missed cut: {result:?}"),
        _ = store.paused.notified() => {}
    }
    drop(pending);
    drop(writer);
    let recovered = open(store, "log").await.unwrap();
    recovered.append(vec![2]).await.unwrap();
    collect(&recovered, 2).await;
    assert!(matches!(
        recovered.append_once("lost", vec![42]).await,
        Err(s3wal::Error::IdempotencyExpired)
    ));
    assert_eq!(
        recovered
            .replay_from(pos(2))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn delayed_create_after_collection_cannot_resurrect_a_slot() {
    let store = Arc::new(Network::default());
    let writer = open(store.clone(), "log").await.unwrap();
    *store.cut.lock().unwrap() = Some(Cut {
        write: Write::Fragment,
        after: false,
        timeout: false,
    });
    let mut delayed = Box::pin(writer.append_once("late", vec![42]));
    tokio::select! {
        result = &mut delayed => panic!("missed cut: {result:?}"),
        _ = store.paused.notified() => {}
    }
    let peer = open(store.clone(), "log").await.unwrap();
    peer.append(vec![42]).await.unwrap();
    peer.append(vec![7]).await.unwrap();
    collect(&peer, 2).await;
    store.resume.notify_one();
    assert!(matches!(
        delayed.await,
        Err(s3wal::Error::IdempotencyExpired)
    ));
    let restarted = open(store, "log").await.unwrap();
    assert!(matches!(
        restarted.append_once("late", vec![42]).await,
        Err(s3wal::Error::IdempotencyExpired)
    ));
    restarted.cleanup_retired_fragments().await.unwrap();
    assert_eq!(restarted.append(vec![8]).await.unwrap(), pos(3));
    let records = restarted
        .replay_from(pos(2))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        records,
        [
            Record {
                position: pos(2),
                data: vec![7]
            },
            Record {
                position: pos(3),
                data: vec![8]
            }
        ]
    );
}
