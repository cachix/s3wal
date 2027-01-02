//! Exercise the same instrumentation sites with a local tracing subscriber.
use futures::TryStreamExt;
use s3wal::low_level::{compact_receipts, Storage};
use s3wal::object_store::memory::InMemory;
use s3wal::open;
use std::sync::{Arc, Mutex};
use tracing_subscriber::{prelude::*, Layer};

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<String>>>);
impl<S: tracing::Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "s3wal::metrics" {
            self.0.lock().unwrap().push(format!("{event:?}"));
        }
    }
}

#[tokio::test]
async fn measurements_are_emitted_without_private_labels() {
    let capture = Capture::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let disk = Arc::new(InMemory::new());
    let store = Storage::new(disk.clone());
    let log = open(disk, "private-prefix").await.unwrap();
    let at = log.append_once("private-key", vec![42]).await.unwrap();
    compact_receipts(&store, "private-prefix").await.unwrap();
    assert_eq!(
        s3wal::low_level::cleanup_receipt_archive(&store, "private-prefix")
            .await
            .unwrap(),
        0
    );
    for _ in 0..2 {
        assert_eq!(log.append_once("private-key", vec![42]).await.unwrap(), at);
    }
    log.append(vec![9]).await.unwrap();
    assert_eq!(
        log.replay_from(at)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        2
    );
    let output = capture.0.lock().unwrap().join("\n");
    for name in [
        "duration",
        "append_once",
        "store.operations",
        "store.bytes",
        "maintenance.objects",
        "archive_cleanup",
        "archive_hit",
        "archive_miss",
        "batch.records",
        "queue.depth",
        "reader.lag",
    ] {
        assert!(output.contains(name), "missing {name}");
    }
    assert!(!output.contains("private-"));
}
