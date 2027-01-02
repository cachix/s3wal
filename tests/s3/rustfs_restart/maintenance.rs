//! Crash both owners of the manifest with successful requests still unacknowledged.
use std::{
    env, fs,
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use crate::handles::{open, open_reader};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use s3wal::low_level::{
    cleanup_receipt_archive, compact_receipts, prefixed_fragment_path, FragmentSeqNo, Garbage,
    Storage,
};
use s3wal::LogPosition;

use super::{
    process::{pause, Process, WORKER},
    RustFs,
};
use crate::randomized::{entry, Model};

const TEST: &str = "rustfs_restart::maintenance::collection_and_compaction_crash_together";
const KEEP: u64 = 4;
const COUNT: u8 = 6;

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
enum Collection {
    Plan,
    Manifest,
    DeleteFragments,
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
enum Compaction {
    Pages,
    Publish,
    DeleteOldPages,
    RetireRow,
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
enum Job {
    Collect(Collection),
    Compact(Compaction),
}

impl HttpConnector for Job {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            http: ReqwestConnector::default().connect(options)?,
            job: *self,
            pages: AtomicUsize::new(0),
        }))
    }
}

#[derive(Debug)]
struct Client {
    http: HttpClient,
    job: Job,
    pages: AtomicUsize,
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let path = request.uri().path();
        let put = request.method() == "PUT";
        let plan = put && path.ends_with("/gc/GARBAGE");
        let manifest = put && path.ends_with("/manifest/MANIFEST");
        let page = put && path.contains("/idempotency/archive/");
        let retire = put && path.contains("/idempotency/claims/");
        let delete = request.method() == "POST" && request.uri().query() == Some("delete");
        let response = self.http.execute(request).await?;
        if !response.status().is_success() {
            if manifest && matches!(response.status().as_u16(), 409 | 412) {
                fs::write("conflict", []).unwrap();
            }
            return Ok(response);
        }
        // This fixture fits in one page and one root. Stop after storing
        // both, with the old manifest ETag still in the compactor's hands.
        if page && self.pages.fetch_add(1, Ordering::Relaxed) == 1 {
            pause("pages", "");
        }
        let stop = match self.job {
            Job::Collect(Collection::Plan) => plan,
            Job::Collect(Collection::Manifest) | Job::Compact(Compaction::Publish) => manifest,
            Job::Collect(Collection::DeleteFragments) => delete,
            Job::Compact(Compaction::Pages) => false,
            Job::Compact(Compaction::DeleteOldPages) => delete,
            Job::Compact(Compaction::RetireRow) => retire,
        };
        if stop {
            pause("accepted", "");
        }
        Ok(response)
    }
}

async fn worker(address: SocketAddr, prefix: String, job: Job) {
    let store = RustFs::client(address, &env::var("S3WAL_PRIVATE_SECRET").unwrap())
        .with_http_connector(job)
        .build()
        .unwrap();
    let store = Arc::new(store);
    match job {
        Job::Collect(_) => open(store, &prefix)
            .await
            .unwrap()
            .garbage_collect(&Default::default(), None)
            .await
            .unwrap(),
        Job::Compact(_) => {
            s3wal::low_level::compact_receipts_with_options(
                &Storage::new(store),
                &prefix,
                s3wal::ReceiptCompactionOptions::default()
                    .with_page_concurrency(std::num::NonZeroUsize::MIN),
            )
            .await
            .unwrap();
        }
    }
    panic!("missed {job:?}");
}

async fn interrupt(server: &mut RustFs, prefix: &str, gc: Collection, archive: Compaction) {
    let spawn = |job| {
        Process::spawn(
            server,
            TEST,
            &format!("{prefix}-{job:?}"),
            (server.address, prefix.to_owned(), job),
        )
    };
    let mut compactor = spawn(Job::Compact(archive));
    compactor.wait_for("pages").await;
    let mut collector = spawn(Job::Collect(gc));
    collector.wait_for("accepted").await;
    if archive != Compaction::Pages {
        compactor.resume();
        compactor.wait_for("accepted").await;
        assert_eq!(
            compactor.dir.join("conflict").exists(),
            gc != Collection::Plan
        );
    }
    // Both clients are blocked inside the HTTP layer. No response reaches
    // either SDK and no process can clean up or retry during shutdown.
    server.kill();
    collector.kill();
    compactor.kill();
    server.boot();
}

async fn plan(storage: &Storage, prefix: &str) -> Garbage {
    serde_json::from_slice(&storage.get(&Garbage::path(prefix)).await.unwrap()).unwrap()
}

async fn check_objects(storage: &Storage, prefix: &str, first: u64, pages: usize, hot: usize) {
    let mut fragments = storage.list_prefix(&format!("{prefix}/log")).await.unwrap();
    fragments.sort();
    let expected: Vec<_> = (first..=u64::from(COUNT))
        .map(|n| prefixed_fragment_path(prefix, FragmentSeqNo::from_u64(n)))
        .collect();
    assert_eq!(fragments, expected);
    let keys = storage
        .list_prefix(&format!("{prefix}/idempotency/archive"))
        .await
        .unwrap();
    assert_eq!(keys.len(), pages);
    assert_eq!(crate::receipts::live_receipts(storage, prefix).await, hot);
}

async fn retry_keys(writer: &s3wal::low_level::S3LogWriter, model: &mut Model) {
    let ids = (0..COUNT).rev();
    let positions = writer
        .append_keyed(ids.clone().map(entry).collect())
        .await
        .unwrap();
    assert_eq!(positions.len(), usize::from(COUNT));
    for (id, at) in ids.zip(positions) {
        model.observe(id, at);
    }
}

async fn exercise(server: &mut RustFs, gc: Collection, archive: Compaction) {
    let prefix = format!("{gc:?}-{archive:?}");
    let store = server.store(server.address);
    let storage = Storage::new(store.clone());
    let writer = open(store, &prefix).await.unwrap();
    let mut model = Model::default();
    model.resize(COUNT.into());
    // Archive two keys first. The next merge must preserve those keys
    // while GC retires both of their fragments and one newer fragment.
    for id in 0..COUNT {
        let (key, data) = entry(id);
        let at = writer.append_once(&key, data).await.unwrap();
        assert_eq!(at.offset(), u64::from(id) + 1);
        model.observe(id, at);
        if id == 1 {
            assert_eq!(compact_receipts(&storage, &prefix).await.unwrap(), 2);
        }
    }
    let reader = writer.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(LogPosition::from_offset(KEEP), 1, "audit", false)
        .await
        .unwrap();
    let before = reader
        .manifest()
        .await
        .unwrap()
        .unwrap()
        .receipt_archive
        .unwrap();
    writer.close().await.unwrap();
    interrupt(server, &prefix, gc, archive).await;

    // Inspect the persisted state before restarting either job.
    let store = server.store(server.address);
    let storage = Storage::new(store.clone());
    let reader = open_reader(store.clone(), &prefix).await.unwrap();
    let manifest = reader.manifest().await.unwrap().unwrap();
    assert_eq!(
        manifest.receipt_archive.unwrap() == before,
        archive == Compaction::Pages
    );
    assert_eq!(plan(&storage, &prefix).await.first_to_keep.offset(), KEEP);
    let oldest = if gc == Collection::Plan {
        1
    } else {
        KEEP as usize
    };
    model
        .check(store.clone(), &prefix, oldest, oldest, true)
        .await;
    let first = if gc == Collection::DeleteFragments {
        KEEP
    } else {
        1
    };
    let pages = if matches!(archive, Compaction::Pages | Compaction::Publish) {
        4
    } else {
        2
    };
    let hot = if archive == Compaction::RetireRow {
        3
    } else {
        4
    };
    check_objects(&storage, &prefix, first, pages, hot).await;

    let writer = open(store.clone(), &prefix).await.unwrap();
    retry_keys(&writer, &mut model).await;
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    assert!(plan(&storage, &prefix).await.is_empty());
    assert_eq!(compact_receipts(&storage, &prefix).await.unwrap(), hot);
    // Only the unpublished proposal or the superseded generation
    // should remain outside the one live page and root.
    assert_eq!(
        cleanup_receipt_archive(&storage, &prefix).await.unwrap(),
        pages - 2
    );
    assert_eq!(cleanup_receipt_archive(&storage, &prefix).await.unwrap(), 0);
    check_objects(&storage, &prefix, KEEP, 2, 0).await;
    // Force a fresh reader of the archive, including keys now missing
    // from both the log and the mutable claim pages.
    let audit = open(store.clone(), &prefix).await.unwrap();
    retry_keys(&audit, &mut model).await;
    model
        .check(store, &prefix, KEEP as usize, KEEP as usize, true)
        .await;
}

#[tokio::test]
#[ignore = "kills a collector, a compactor and private RustFS, requires rustfs and curl"]
async fn collection_and_compaction_crash_together() {
    if let Ok(args) = env::var(WORKER) {
        let (address, prefix, job) = serde_json::from_str(&args).unwrap();
        worker(address, prefix, job).await;
        return;
    }
    let mut server = RustFs::start();
    for gc in [
        Collection::Plan,
        Collection::Manifest,
        Collection::DeleteFragments,
    ] {
        for archive in [
            Compaction::Pages,
            Compaction::Publish,
            Compaction::DeleteOldPages,
            Compaction::RetireRow,
        ] {
            eprintln!("{gc:?} / {archive:?}");
            tokio::time::timeout(Duration::from_secs(120), exercise(&mut server, gc, archive))
                .await
                .unwrap_or_else(|_| panic!("stalled at {gc:?} / {archive:?}"));
        }
    }
}
