use std::{future::pending, sync::Arc, time::Duration};

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use s3wal::low_level::{
    prefixed_fragment_path, AppendContention, AppendOutcome, FragmentSeqNo, Garbage,
    GarbageCollectionOptions, ManifestReader, Storage,
};
use s3wal::LogPosition;
use tokio::sync::Notify;

use super::RustFs;
use crate::gc_recovery::{open, replay, resume_with_writers, seed, PREFIX};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cut {
    Plan,
    Manifest,
    SingleDelete(u64),
    BulkDelete,
}

#[derive(Debug)]
struct Pause {
    cut: Cut,
    uploaded: Notify,
    collected: Notify,
    disconnect: Notify,
}

#[derive(Debug)]
struct Connector(Arc<Pause>);

impl HttpConnector for Connector {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            inner: ReqwestConnector::default().connect(options)?,
            pause: self.0.clone(),
        }))
    }
}

#[derive(Debug)]
struct Client {
    inner: HttpClient,
    pause: Arc<Pause>,
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let path = request.uri().path();
        let method = request.method().as_str();
        let fragment = method == "PUT" && path.ends_with(".s3wal");
        let target = match self.pause.cut {
            Cut::Plan => method == "PUT" && path.ends_with("/gc/GARBAGE"),
            Cut::Manifest => method == "PUT" && path.ends_with("/manifest/MANIFEST"),
            Cut::SingleDelete(n) => {
                // Leave a hole in the middle of the retired range regardless of
                // the order in which the S3 client schedules parallel deletes.
                let deleting = method == "DELETE" && path.ends_with(".s3wal");
                if deleting && !path.ends_with(&format!("{n:016x}.s3wal")) {
                    return pending().await;
                }
                deleting
            }
            Cut::BulkDelete => method == "POST" && request.uri().query() == Some("delete"),
        };
        let response = self.inner.execute(request).await?;
        if fragment {
            assert!(response.status().is_success());
            self.pause.uploaded.notify_one();
            self.pause.disconnect.notified().await;
            return Err(HttpError::new(
                HttpErrorKind::Interrupted,
                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
            ));
        }
        if target {
            assert!(response.status().is_success());
            self.pause.collected.notify_one();
            // The test drops the in-flight collection when it kills RustFS.
            return pending().await;
        }
        Ok(response)
    }
}

async fn interrupt(server: &mut RustFs, cut: Cut, bound: LogPosition, value: u8) {
    let pause = Arc::new(Pause {
        cut,
        uploaded: Notify::new(),
        collected: Notify::new(),
        disconnect: Notify::new(),
    });
    let store = server
        .builder(server.address)
        .with_disable_bulk_delete(matches!(cut, Cut::SingleDelete(_)))
        .with_http_connector(Connector(pause.clone()))
        .build()
        .unwrap();
    let storage = Arc::new(Storage::new(Arc::new(store)));
    let writer = open(&storage, "writer").await;
    let collector = open(&storage, "collector").await;
    let gc = GarbageCollectionOptions::default();

    let stop = async {
        tokio::select! {
            result = collector.garbage_collect(&gc, Some(bound)) => panic!("missed {cut:?}: {result:?}"),
            () = async {
                pause.uploaded.notified().await;
                pause.collected.notified().await;
                server.kill();
            } => {}
        }
        // Keep the server offline through the writer's readback.
        pause.disconnect.notify_one();
    };
    let (result, ()) = tokio::join!(writer.append_with_options_outcome(vec![value], None), stop);
    assert_eq!(
        result.unwrap(),
        AppendOutcome::Contended(AppendContention::Indeterminate)
    );
    writer.close().await.unwrap();
    collector.close().await.unwrap();
    server.boot();
}

async fn plan(storage: &Storage) -> Garbage {
    let bytes = storage.get(&Garbage::path(PREFIX)).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

// Every append in this fixture occupies a separate fragment.
async fn check_keys(storage: &Storage, retained: impl Iterator<Item = u64>) {
    let mut keys = storage.list_prefix(&format!("{PREFIX}/log")).await.unwrap();
    keys.sort();
    let expected = retained
        .map(|n| prefixed_fragment_path(PREFIX, FragmentSeqNo::from_u64(n)))
        .collect::<Vec<_>>();
    assert_eq!(keys, expected);
}

async fn exercise(server: &mut RustFs) {
    let storage = Arc::new(Storage::new(server.store(server.address)));
    seed(&storage, 18).await.close().await.unwrap();
    let mut expected = (1..=18u8).collect::<Vec<_>>();
    let mut oldest = 1;
    let rounds = [
        (Cut::Plan, 4),
        (Cut::Manifest, 8),
        (Cut::SingleDelete(10), 12),
        (Cut::BulkDelete, 16),
    ];
    for (index, (cut, bound)) in rounds.into_iter().enumerate() {
        let orphan = 100 + index as u8;
        let next = oldest + expected.len() as u64;
        interrupt(server, cut, LogPosition::from_offset(bound), orphan).await;

        // Inspect the persisted state before any open can repair the orphan.
        let storage = Arc::new(Storage::new(server.store(server.address)));
        let (manifest, _) = ManifestReader::load(&Default::default(), &storage, PREFIX)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(manifest.next_position().offset(), next);
        assert_eq!(
            manifest.oldest_position().offset(),
            if cut == Cut::Plan { oldest } else { bound }
        );
        assert_eq!(plan(&storage).await.first_to_keep.offset(), bound);
        let remaining = (oldest..=next).filter(|&n| match cut {
            Cut::Plan | Cut::Manifest => true,
            Cut::SingleDelete(deleted) => n != deleted,
            Cut::BulkDelete => n >= bound,
        });
        check_keys(&storage, remaining).await;

        // Tighten retention while the first plan is still unpublished.
        let keep = if cut == Cut::Plan { bound - 1 } else { bound };
        let mut writes = resume_with_writers(
            &storage,
            LogPosition::from_offset(keep),
            120 + 30 * index as u8,
        )
        .await;
        expected.drain(..(keep - oldest) as usize);
        expected.push(orphan);
        writes.sort_by_key(|(position, _)| *position);
        for (position, value) in writes {
            assert_eq!(position.offset(), keep + expected.len() as u64);
            expected.push(value);
        }
        assert_eq!(replay(&storage, keep).await, expected, "{cut:?}");
        assert!(plan(&storage).await.is_empty());
        check_keys(&storage, keep..keep + expected.len() as u64).await;
        eprintln!(
            "{cut:?} recovered {} records starting at {keep}",
            expected.len()
        );
        oldest = keep;
    }
    server.kill();
    server.boot();
    let storage = Arc::new(Storage::new(server.store(server.address)));
    assert_eq!(replay(&storage, oldest).await, expected);
    assert!(plan(&storage).await.is_empty());
    check_keys(&storage, oldest..oldest + expected.len() as u64).await;
}

#[tokio::test]
#[ignore = "starts and kills a private RustFS server, requires rustfs and curl"]
async fn collection_and_writers_survive_repeated_restarts() {
    let mut server = RustFs::start();
    tokio::time::timeout(Duration::from_secs(120), exercise(&mut server))
        .await
        .expect("collection or recovery stalled");
}
