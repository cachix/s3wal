pub(crate) mod keyed;

use std::{env, process, time::Duration};

use crate::handles::{open_or_initialize, open_with_profile};
use futures::future::try_join_all;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use s3wal::low_level::{prefixed_fragment_path, FragmentSeqNo, Storage, StorageError};
use s3wal::{LogPosition, Profile};

use crate::{common::assert_numbered_replay, support};

pub(super) const WORKER: &str = "S3WAL_CRASH_WORKER";
pub(super) const CRASH: i32 = 86;
const MANIFEST: &str = "orders/manifest/MANIFEST";
const BATCH_END: u8 = 17;

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
enum Point {
    BeforeUpload,
    AfterUpload,
    AfterPublish,
    AfterAck,
    BeforeRepair,
    AfterRepair,
    Merge(usize),
}

impl HttpConnector for Point {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(CrashClient {
            client: ReqwestConnector::default().connect(options)?,
            point: *self,
            stored: Default::default(),
        }))
    }
}

#[derive(Debug)]
struct CrashClient {
    client: HttpClient,
    point: Point,
    stored: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl HttpService for CrashClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let path = request.uri().path();
        let fragment = request.method() == "PUT" && path.ends_with(".s3wal");
        let manifest = request.method() == "PUT" && path.ends_with(MANIFEST);
        if fragment {
            assert_eq!(request.headers()["if-none-match"], "*");
        }
        if manifest {
            assert!(request.headers().contains_key("if-match"));
        }
        if (fragment && self.point == Point::BeforeUpload)
            || (manifest && self.point == Point::BeforeRepair)
        {
            process::exit(CRASH);
        }
        let mutation = matches!(request.method().as_str(), "PUT" | "POST" | "DELETE");
        let response = self.client.execute(request).await?;
        if let Point::Merge(n) = self.point {
            if mutation
                && response.status().is_success()
                && self
                    .stored
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1
                    == n
            {
                process::exit(CRASH);
            }
        }
        // The server accepted the write, but the SDK has not seen the response.
        if response.status().is_success()
            && ((fragment && self.point == Point::AfterUpload)
                || (manifest && matches!(self.point, Point::AfterPublish | Point::AfterRepair)))
        {
            process::exit(CRASH);
        }
        Ok(response)
    }
}

pub(super) fn start_watchdog() {
    // A stuck writer should fail the test, never look like the intended exit.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(30));
        process::exit(124);
    });
}

async fn worker(endpoint: String, prefix: String, point: Point) -> ! {
    start_watchdog();
    let store = support::s3_store(endpoint, prefix, point);
    let log = open_with_profile(store, "orders", "child", Profile::Throughput)
        .await
        .unwrap();
    assert!(
        !matches!(point, Point::BeforeRepair | Point::AfterRepair),
        "recovery returned without repairing the orphan"
    );

    // On the current-thread runtime all producers queue before the flusher runs.
    let positions = try_join_all((2..=BATCH_END).map(|id| log.append(vec![id])))
        .await
        .unwrap();
    assert_eq!(point, Point::AfterAck);
    for (id, position) in (2..=BATCH_END).zip(positions) {
        assert_eq!(position, LogPosition::from_offset(id.into()));
    }
    process::exit(CRASH);
}

fn crash_at(prefix: &str, point: Point) {
    run_child("crash_recovery::writer_process_crash", prefix, point);
}

pub(super) fn run_child(test: &str, prefix: &str, point: impl serde::Serialize + std::fmt::Debug) {
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--ignored", "--nocapture"])
        .env(WORKER, serde_json::to_string(&(prefix, &point)).unwrap())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(CRASH), "{point:?}: {output:?}");
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires a shared S3 bucket, run with benchmarks/rustfs.sh and --include-ignored"]
async fn writer_process_crash() {
    let endpoint = env::var("S3WAL_TEST_ENDPOINT").expect("use benchmarks/rustfs.sh");
    if let Ok(args) = env::var(WORKER) {
        let (prefix, point) = serde_json::from_str(&args).unwrap();
        worker(endpoint, prefix, point).await;
    }

    for point in [
        Point::BeforeUpload,
        Point::AfterUpload,
        Point::AfterPublish,
        Point::AfterAck,
    ] {
        let prefix = format!("test-{}", uuid::Uuid::new_v4());
        let store = support::s3_store(
            endpoint.clone(),
            prefix.clone(),
            ReqwestConnector::default(),
        );
        let storage = Storage::new(store.clone());
        let seed = open_or_initialize(store.clone(), "orders", "seed")
            .await
            .unwrap();
        seed.append(vec![1]).await.unwrap();
        seed.close().await.unwrap();
        let before = storage.get(MANIFEST).await.unwrap();

        crash_at(&prefix, point);
        // Inspect storage before opening a writer can alter the evidence.
        let tail = prefixed_fragment_path("orders", FragmentSeqNo::from_u64(2));
        let published = matches!(point, Point::AfterPublish | Point::AfterAck);
        assert_eq!(
            storage.get(MANIFEST).await.unwrap() != before,
            published,
            "{point:?}"
        );
        let last = if point == Point::BeforeUpload {
            assert!(matches!(
                storage.get(&tail).await,
                Err(StorageError::NotFound { .. })
            ));
            1
        } else {
            let bytes = storage.get(&tail).await.unwrap();
            if point == Point::AfterUpload {
                // Restart twice, interrupting the repair on each side of its CAS.
                crash_at(&prefix, Point::BeforeRepair);
                assert_eq!(storage.get(MANIFEST).await.unwrap(), before);
                crash_at(&prefix, Point::AfterRepair);
                assert_ne!(storage.get(MANIFEST).await.unwrap(), before);
                assert_eq!(storage.get(&tail).await.unwrap(), bytes);
            }
            BATCH_END
        };

        // The last child either left no upload or completed publication.
        // Another open should have nothing left to repair.
        let stable = storage.get_with_e_tag(MANIFEST).await.unwrap();
        let recovered = open_with_profile(store.clone(), "orders", "restart", Profile::MultiWriter)
            .await
            .unwrap();
        assert_eq!(storage.get_with_e_tag(MANIFEST).await.unwrap(), stable);
        assert_numbered_replay(&recovered, last).await;
        assert_eq!(
            recovered.append(vec![last + 1]).await.unwrap(),
            LogPosition::from_offset(u64::from(last) + 1)
        );
        recovered.close().await.unwrap();
        let audit = open_or_initialize(store, "orders", "audit").await.unwrap();
        assert_numbered_replay(&audit, last + 1).await;
        audit.close().await.unwrap();
    }
}

#[tokio::test]
async fn invalid_orphan_blocks_recovery_without_changing_the_log() {
    let store = support::store();
    let storage = Storage::new(store.clone());
    let seed = open_or_initialize(store.clone(), "orders", "seed")
        .await
        .unwrap();
    seed.append(vec![1]).await.unwrap();
    seed.close().await.unwrap();
    let before = storage.get_with_e_tag(MANIFEST).await.unwrap();

    let seq = FragmentSeqNo::from_u64(2);
    // A valid checksum alone is insufficient. The orphan must continue the log.
    for (prefix, start) in [("orders", 2), ("gap", 3)] {
        s3wal::low_level::upload_fragment(
            &storage,
            prefix,
            seq,
            LogPosition::from_offset(start),
            vec![vec![2], vec![3]],
            None,
            s3wal::testing::now_micros(),
        )
        .await
        .unwrap();
    }
    let tail = prefixed_fragment_path("orders", seq);
    let valid = storage.get(&tail).await.unwrap();
    let wrong_start = storage
        .get(&prefixed_fragment_path("gap", seq))
        .await
        .unwrap();
    let mut bad_crc = valid.to_vec();
    *bad_crc.last_mut().unwrap() ^= 1;
    let truncated = valid[..valid.len() / 2].to_vec();

    for damaged in [truncated, bad_crc, wrong_start.to_vec()] {
        storage
            .put_bytes(&tail, damaged.clone(), Default::default())
            .await
            .unwrap();
        assert!(matches!(
            open_with_profile(store.clone(), "orders", "restart", Profile::MultiWriter).await,
            Err(s3wal::Error::CorruptFragment(_))
        ));
        assert_eq!(storage.get_with_e_tag(MANIFEST).await.unwrap(), before);
        assert_eq!(*storage.get(&tail).await.unwrap(), damaged);
    }

    storage
        .put_bytes(&tail, valid.to_vec(), Default::default())
        .await
        .unwrap();
    let repaired = open_or_initialize(store, "orders", "restart")
        .await
        .unwrap();
    assert_numbered_replay(&repaired, 3).await;
    repaired.close().await.unwrap();
}

#[tokio::test]
#[ignore = "kills a compactor after each durable transition on RustFS"]
async fn receipt_compactor_crash() {
    let endpoint = env::var("S3WAL_TEST_ENDPOINT").expect("use benchmarks/rustfs.sh");
    if let Ok(args) = env::var(WORKER) {
        start_watchdog();
        let (prefix, point): (String, Point) = serde_json::from_str(&args).unwrap();
        let store = Storage::new(support::s3_store(endpoint, prefix, point));
        s3wal::low_level::compact_receipts_with_options(
            &store,
            "orders",
            s3wal::ReceiptCompactionOptions::default()
                .with_page_concurrency(std::num::NonZeroUsize::MIN),
        )
        .await
        .unwrap();
        panic!("missed merge cut {point:?}");
    }
    // Segment, index, root CAS, three page updates. Stop before the SDK gets
    // each response, including the final acknowledgement.
    for n in 1..=6 {
        let prefix = format!("test-{}", uuid::Uuid::new_v4());
        let client = support::s3_store(
            endpoint.clone(),
            prefix.clone(),
            ReqwestConnector::default(),
        );
        let store = Storage::new(client.clone());
        let log = crate::handles::open(client.clone(), "orders")
            .await
            .unwrap();
        let entries = vec![("one", vec![1]), ("two", vec![2]), ("three", vec![3])];
        let at = log.append_keyed(entries.clone()).await.unwrap();
        log.close().await.unwrap();
        run_child(
            "crash_recovery::receipt_compactor_crash",
            &prefix,
            Point::Merge(n),
        );
        let manifest =
            s3wal::low_level::Manifest::decode(&store.get(MANIFEST).await.unwrap()).unwrap();
        assert_eq!(manifest.receipt_archive.is_some(), n >= 3);
        assert_eq!(
            crate::receipts::live_receipts(&store, "orders").await,
            3 - n.saturating_sub(3)
        );
        let log = crate::handles::open(client.clone(), "orders")
            .await
            .unwrap();
        assert_eq!(log.append_keyed(entries.clone()).await.unwrap(), at);
        log.close().await.unwrap();
        // The first two cuts leave pages before any root exists. Cleanup
        // must fence the failed first proposal before reclaiming them.
        let count = s3wal::low_level::cleanup_receipt_archive(&store, "orders")
            .await
            .unwrap();
        assert_eq!(count, if n < 3 { n } else { 0 });
        s3wal::low_level::compact_receipts(&store, "orders")
            .await
            .unwrap();
        assert_eq!(
            s3wal::low_level::cleanup_receipt_archive(&store, "orders")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .list_prefix("orders/idempotency/archive")
                .await
                .unwrap()
                .len(),
            2
        );
        let audit = crate::handles::open(client, "orders").await.unwrap();
        assert_eq!(audit.append_keyed(entries).await.unwrap(), at);
        assert_eq!(audit.append(vec![4]).await.unwrap().offset(), 4);
    }
}
