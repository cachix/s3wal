//! Crash a real writer, inspect the bucket before recovery, then force
//! independent clients to compete on the same conditional receipt PUT.
use std::{env, process, sync::Arc, time::Duration};

use crate::handles::{open, open_with_profile};
use aws_lc_rs::digest::{digest, SHA256};
use futures::TryStreamExt;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::ObjectStore;
use s3wal::low_level::{
    prefixed_fragment_path, ETag, FragmentSeqNo, Limits, S3LogWriter, Storage, StorageError,
};
use s3wal::{Error, LogPosition, Profile};
use tokio::sync::{Barrier, Mutex};

use super::{run_child, start_watchdog, support, CRASH, MANIFEST, WORKER};

const TEST: &str = "crash_recovery::keyed::keyed_writer_process_crash";

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Write {
    Single,
    Atomic,
    Group,
    Relocate,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Step {
    Start,
    Claim,
    Shift,
    Move,
    Upload,
    Publish,
    Commit,
    Ack,
}

impl Step {
    pub(crate) fn is_receipt(self) -> bool {
        matches!(self, Self::Claim | Self::Shift | Self::Move | Self::Commit)
    }
}

impl Write {
    // Each entry after Start and before Ack is one successful conditional PUT.
    pub(crate) fn steps(self) -> &'static [Step] {
        use Step::*;
        match self {
            Self::Single | Self::Atomic => &[Start, Claim, Upload, Publish, Commit, Ack],
            Self::Group => &[
                Start, Claim, Claim, Shift, Shift, Upload, Publish, Commit, Commit, Ack,
            ],
            Self::Relocate => &[Start, Move, Upload, Publish, Commit, Ack],
        }
    }

    // Unique keys under test and their first indices in the returned vector.
    fn members(self) -> &'static [(&'static str, usize)] {
        match self {
            Self::Group => &[("a", 1), ("b", 2)],
            _ => &[("a", 0)],
        }
    }

    pub(crate) async fn submit(self, log: &S3LogWriter) -> Result<Vec<LogPosition>, Error> {
        match self {
            Self::Single | Self::Relocate => Ok(vec![log.append_once("a", vec![7]).await?]),
            Self::Atomic => Ok(vec![
                log.append_many_once("a", vec![vec![7], vec![8]]).await?,
            ]),
            Self::Group => {
                log.append_keyed(vec![
                    ("earlier", vec![7]),
                    ("a", vec![7]),
                    ("b", vec![7]),
                    ("a", vec![7]),
                ])
                .await
            }
        }
    }

    fn expected(self) -> Vec<LogPosition> {
        match self {
            Self::Single | Self::Atomic => vec![pos(2)],
            Self::Group => vec![pos(1), pos(2), pos(3), pos(2)],
            Self::Relocate => vec![pos(3)],
        }
    }
}

fn pos(n: u64) -> LogPosition {
    LogPosition::from_offset(n)
}

fn receipt_path(key: &str) -> String {
    let hash = digest(&SHA256, key.as_bytes());
    format!("orders/idempotency/claims/{:02x}", hash.as_ref()[0] >> 2)
}

#[derive(Debug, Clone)]
pub(crate) enum Hook {
    Crash {
        write: Write,
        stop: usize,
    },
    Race {
        path: String,
        pending: Option<ETag>,
        barrier: Arc<Barrier>,
    },
}

impl HttpConnector for Hook {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            http: ReqwestConnector::default().connect(options)?,
            hook: self.clone(),
            progress: Mutex::new(0),
        }))
    }
}

#[derive(Debug)]
struct Client {
    http: HttpClient,
    hook: Hook,
    progress: Mutex<usize>,
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.method() != "PUT" {
            return self.http.execute(request).await;
        }
        let path = request.uri().path();
        let update = request.headers().contains_key("if-match");
        if !update {
            assert_eq!(request.headers()["if-none-match"], "*");
        }
        match &self.hook {
            Hook::Race {
                path: target,
                pending,
                barrier,
            } => {
                if update == pending.is_some() && path.ends_with(target) {
                    let mut attempts = self.progress.lock().await;
                    if *attempts == 0 {
                        if let Some(tag) = pending {
                            assert_eq!(request.headers()["if-match"], tag.0.as_str());
                        }
                        barrier.wait().await;
                    }
                    *attempts += 1;
                }
                self.http.execute(request).await
            }
            Hook::Crash { write, stop } => {
                // Serialize only in the child. No sibling PUT can still be
                // in flight when we exit after the Nth accepted write.
                let mut accepted = self.progress.lock().await;
                if *stop == 0 {
                    process::exit(CRASH);
                }
                let receipt = path.contains("/orders/idempotency/claims/");
                let fragment = path.ends_with(".s3wal");
                let manifest = path.ends_with(MANIFEST);
                let response = self.http.execute(request).await?;
                // Conditional creates of already claimed keys can fail.
                if response.status().is_success() {
                    *accepted += 1;
                    let step = write.steps()[*accepted];
                    assert!(
                        match step {
                            Step::Claim => receipt && !update,
                            Step::Shift | Step::Move | Step::Commit => receipt && update,
                            Step::Upload => fragment && !update,
                            Step::Publish => manifest && update,
                            _ => false,
                        },
                        "unexpected PUT at {step:?}"
                    );
                    if *accepted == *stop {
                        // RustFS accepted the write. The SDK has no response yet.
                        process::exit(CRASH);
                    }
                }
                Ok(response)
            }
        }
    }
}

async fn worker(endpoint: String, prefix: String, write: Write, stop: usize) -> ! {
    start_watchdog();
    let store = support::s3_store(endpoint, prefix, Hook::Crash { write, stop });
    let log = open(store, "orders").await.unwrap();
    let positions = write.submit(&log).await.unwrap();
    assert_eq!(write.steps()[stop], Step::Ack, "missed crash point");
    assert_eq!(positions, write.expected());
    process::exit(CRASH);
}

async fn receipt(storage: &Storage, key: &str) -> Option<(serde_json::Value, ETag)> {
    let (bytes, tag) = match storage.get_with_e_tag(&receipt_path(key)).await {
        Ok(bytes) => bytes,
        Err(StorageError::NotFound { .. }) => return None,
        Err(e) => panic!("{e}"),
    };
    let (body, crc) = bytes.split_last_chunk::<4>().unwrap();
    assert_eq!(crc32fast::hash(body), u32::from_be_bytes(*crc));
    let page: serde_json::Value = serde_json::from_slice(body).unwrap();
    let key = hex::encode(digest(&SHA256, key.as_bytes()).as_ref());
    page["rows"]
        .get(&key)
        .map(|row| (row.clone(), tag.unwrap()))
}

// Check the actual state before any open can repair an orphan. Return a
// pending key to race, or a fresh/completed key when nothing is pending.
async fn inspect(
    storage: &Storage,
    write: Write,
    stop: usize,
    before: &[u8],
) -> Option<(&'static str, ETag)> {
    let steps = &write.steps()[..=stop];
    let count = |step: Step| steps.iter().filter(|s| **s == step).count();
    let seq = if write == Write::Relocate { 3 } else { 2 };
    let path = prefixed_fragment_path("orders", FragmentSeqNo::from_u64(seq));
    let uploaded = match storage.get(&path).await {
        Ok(_) => true,
        Err(StorageError::NotFound { .. }) => false,
        Err(e) => panic!("{e}"),
    };
    assert_eq!(uploaded, steps.contains(&Step::Upload));
    assert_eq!(
        storage.get(MANIFEST).await.unwrap().as_slice() != before,
        steps.contains(&Step::Publish)
    );

    let mut pending = None;
    let mut claimed = 0;
    let mut committed = 0;
    let mut shifted = 0;
    for key in ["a", "b"] {
        let Some((value, tag)) = receipt(storage, key).await else {
            continue;
        };
        claimed += 1;
        if let Some(row) = value.get("committed") {
            committed += 1;
            let position = if key == "b" { 3 } else { seq };
            assert_eq!(row[1]["offset"], position);
            assert_eq!(row.as_array().unwrap().len(), 2);
        } else {
            let value = &value["pending"];
            pending = Some((key, tag));
            let slot = 2 + count(Step::Move) as u64;
            assert_eq!(value["slot"], slot);
            assert_eq!(value["position"]["offset"], slot);
            if write == Write::Group {
                let index = value["member"]["index"].as_u64().unwrap();
                let final_index = u64::from(key == "b");
                assert!(index == final_index || index == final_index + 1);
                shifted += usize::from(index == final_index);
            }
        }
    }
    assert_eq!(
        claimed,
        count(Step::Claim) + usize::from(write == Write::Relocate)
    );
    assert_eq!(committed, count(Step::Commit));
    if write == Write::Group {
        assert_eq!(shifted + committed, count(Step::Shift));
    }
    pending
}

async fn race(
    connect: impl Fn(Hook) -> Arc<dyn ObjectStore>,
    write: Write,
    pending: Option<(&str, ETag)>,
    storage: &Storage,
) -> Vec<LogPosition> {
    // Force both writers past the same receipt read before either CAS
    // can succeed. If no claim is pending, race their initial creates.
    let (key, tag) = pending.map_or(("a", None), |(key, tag)| (key, Some(tag)));
    let barrier = Arc::new(Barrier::new(3));
    let client = |name| {
        let hook = Hook::Race {
            path: receipt_path(key),
            pending: tag.clone(),
            barrier: barrier.clone(),
        };
        open_with_profile(connect(hook), "orders", name, Profile::MultiWriter)
    };
    let (left, right) = tokio::try_join!(client("left"), client("right")).unwrap();
    let retry = async {
        if write == Write::Atomic {
            right
                .append_many_once(key, vec![vec![7], vec![8]])
                .await
                .unwrap()
        } else {
            right.append_once(key, vec![7]).await.unwrap()
        }
    };
    let (positions, individual, _) = tokio::join!(write.submit(&left), retry, barrier.wait());
    let positions = positions.unwrap();
    for &(member, index) in write.members() {
        if member == key {
            assert_eq!(positions[index], individual);
        }
        // Check before close or another retry could finish the receipt.
        let (receipt, _) = receipt(storage, member).await.unwrap();
        assert_eq!(receipt["committed"][1]["offset"], positions[index].offset());
        assert!(receipt.get("pending").is_none());
    }
    left.close().await.unwrap();
    right.close().await.unwrap();
    positions
}

async fn exercise(endpoint: &str, write: Write, stop: usize) {
    let prefix = format!("test-{}", uuid::Uuid::new_v4());
    let store = support::s3_store(
        endpoint.to_owned(),
        prefix.clone(),
        ReqwestConnector::default(),
    );
    let storage = Storage::new(store.clone());
    let seed = open(store.clone(), "orders").await.unwrap();
    assert_eq!(seed.append_once("earlier", vec![7]).await.unwrap(), pos(1));
    if write == Write::Relocate {
        // Leave an uncommitted claim at 2. A different upload wins that
        // slot with identical bytes. Recovery must move the claim to 3.
        run_child(TEST, &prefix, (Write::Single, 1usize));
        assert_eq!(seed.append(vec![7]).await.unwrap(), pos(2));
    }
    seed.close().await.unwrap();
    let before = storage.get(MANIFEST).await.unwrap();
    run_child(TEST, &prefix, (write, stop));
    recover(store, write, stop, &before, |hook| {
        support::s3_store(endpoint.to_owned(), prefix.clone(), hook)
    })
    .await;
}

// Run the same pre-recovery checks and synchronized retries after either
// the writer process or the storage server has been killed.
pub(crate) async fn recover(
    store: Arc<dyn ObjectStore>,
    write: Write,
    stop: usize,
    before: &[u8],
    connect: impl Fn(Hook) -> Arc<dyn ObjectStore>,
) {
    let storage = Storage::new(store.clone());
    let pending = inspect(&storage, write, stop, before).await;
    let positions = race(connect, write, pending, &storage).await;
    if write == Write::Group && !write.steps()[..=stop].contains(&Step::Upload) {
        // Before the group upload, an individual retry can legitimately win first.
        assert_eq!(positions[0], pos(1));
        assert_eq!(positions[1], positions[3]);
        let mut pair = [positions[1], positions[2]];
        pair.sort();
        assert_eq!(pair, [pos(2), pos(3)]);
    } else {
        assert_eq!(positions, write.expected());
    }
    let stable = storage.get_with_e_tag(MANIFEST).await.unwrap();
    let audit = open(store, "orders").await.unwrap();
    assert_eq!(write.submit(&audit).await.unwrap(), positions);
    if write == Write::Group {
        for (key, index) in [("b", 2), ("a", 1)] {
            assert_eq!(
                audit.append_once(key, vec![7]).await.unwrap(),
                positions[index]
            );
        }
    }
    assert!(matches!(
        audit.append_once("a", vec![99]).await,
        Err(Error::IdempotencyConflict)
    ));
    assert_eq!(storage.get_with_e_tag(MANIFEST).await.unwrap(), stable);
    let expected = match write {
        Write::Single => vec![7, 7],
        Write::Atomic => vec![7, 7, 8],
        Write::Group | Write::Relocate => vec![7, 7, 7],
    };
    let next = pos(1) + expected.len();
    let replay = audit
        .replay_from(pos(1))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(replay.len(), expected.len());
    for (i, (record, byte)) in replay.iter().zip(expected).enumerate() {
        assert_eq!(record.position, pos(1) + i);
        assert_eq!(record.data, [byte]);
    }
    assert_eq!(audit.append(vec![99]).await.unwrap(), next);
    audit
        .reader(Default::default())
        .await
        .unwrap()
        .scrub(Limits::UNLIMITED)
        .await
        .unwrap();
    audit.close().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a shared S3 bucket, run with benchmarks/rustfs.sh and --include-ignored"]
async fn keyed_writer_process_crash() {
    let endpoint = env::var("S3WAL_TEST_ENDPOINT").expect("use benchmarks/rustfs.sh");
    if let Ok(args) = env::var(WORKER) {
        let (prefix, (write, stop)) = serde_json::from_str(&args).unwrap();
        worker(endpoint, prefix, write, stop).await;
    }
    for write in [Write::Single, Write::Atomic, Write::Group, Write::Relocate] {
        for (stop, step) in write.steps().iter().enumerate() {
            eprintln!("{write:?} at {step:?} (step {stop})");
            tokio::time::timeout(Duration::from_secs(60), exercise(&endpoint, write, stop))
                .await
                .expect("writers failed to reach the same PUT or finish recovery");
        }
    }
}
