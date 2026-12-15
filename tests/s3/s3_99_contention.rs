use crate::support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use s3wal::{
    create_s3_factories, Error, LogReaderOptions, LogWriter, LogWriterOptions, Manifest,
    ManifestManagerFactory, S3ManifestManagerFactory,
};

type DefaultLogWriter = LogWriter<
    (s3wal::FragmentSeqNo, s3wal::LogPosition),
    s3wal::S3FragmentManagerFactory,
    s3wal::S3ManifestManagerFactory,
>;

async fn writer_thread(
    writer: Arc<DefaultLogWriter>,
    running: Arc<AtomicUsize>,
    num_writes: Arc<AtomicUsize>,
    total_writes: usize,
    thread_id: usize,
) -> (usize, usize) {
    let mut successful_writes = 0;
    let mut contention_errors = 0;
    println!(
        "writer {thread_id} also known as {:?}",
        &*writer as *const DefaultLogWriter
    );

    while num_writes.load(Ordering::Relaxed) < total_writes {
        let message = format!("Message from writer{}", thread_id).into_bytes();
        // We have the lock, do a write
        match writer.append(message.clone()).await {
            Ok(_) => {
                println!(
                    "writer {thread_id} succeeds {}",
                    num_writes.fetch_add(1, Ordering::Relaxed)
                );
                successful_writes += 1;
            }
            err @ Err(Error::LogContentionDurable)
            | err @ Err(Error::LogContentionRetry)
            | err @ Err(Error::LogContentionFailure) => {
                println!("writer {thread_id} sees contention preventing write {err:?}");
                contention_errors += 1;
            }
            Err(e) => panic!("Unexpected error: {:?}", e),
        }
    }

    eprintln!(
        "one thread done: rem={}",
        running.fetch_sub(1, Ordering::Relaxed) - 1
    );
    (successful_writes, contention_errors)
}

#[tokio::test]
async fn test_99_ping_pong_contention() {
    // Create a shared storage for both threads to use
    let storage = Arc::new(support::storage());
    let prefix = "test_99_ping_pong_contention";
    let writer_name = "init";

    // Initialize the log
    let init_factory = S3ManifestManagerFactory {
        write: LogWriterOptions::default(),
        read: LogReaderOptions::default(),
        storage: Arc::clone(&storage),
        prefix: prefix.to_string(),
        writer: writer_name.to_string(),
        mark_dirty: Arc::new(()),
        snapshot_cache: Arc::new(()),
    };
    init_factory
        .init_manifest(&Manifest::new_empty(writer_name))
        .await
        .unwrap();

    // Create two writers that will contend with each other
    let options1 = LogWriterOptions::default();
    let (fragment_factory1, manifest_factory1) = create_s3_factories(
        options1.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        prefix.to_string(),
        "writer1".to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let writer1 = Arc::new(
        LogWriter::open(
            options1,
            "writer1",
            fragment_factory1,
            manifest_factory1,
            None,
        )
        .await
        .unwrap(),
    );

    let options2 = LogWriterOptions::default();
    let (fragment_factory2, manifest_factory2) = create_s3_factories(
        options2.clone(),
        LogReaderOptions::default(),
        Arc::clone(&storage),
        prefix.to_string(),
        "writer2".to_string(),
        Arc::new(()),
        Arc::new(()),
    );
    let writer2 = Arc::new(
        LogWriter::open(
            options2,
            "writer2",
            fragment_factory2,
            manifest_factory2,
            None,
        )
        .await
        .unwrap(),
    );

    let running = Arc::new(AtomicUsize::new(2));
    let num_writes = Arc::new(AtomicUsize::new(0));
    // Launch both threads using the same writer_thread function
    let handle1 = tokio::spawn(writer_thread(
        Arc::clone(&writer1),
        Arc::clone(&running),
        Arc::clone(&num_writes),
        250,
        1,
    ));

    let handle2 = tokio::spawn(writer_thread(
        Arc::clone(&writer2),
        Arc::clone(&running),
        Arc::clone(&num_writes),
        250,
        2,
    ));

    // Wait for both threads to complete
    let (writer1_results, writer2_results) =
        tokio::time::timeout(Duration::from_secs(250), async {
            tokio::join!(handle1, handle2)
        })
        .await
        .expect("concurrent writers timed out");

    // Examine results
    let (writer1_successes, writer1_contentions) = writer1_results.unwrap();
    let (writer2_successes, writer2_contentions) = writer2_results.unwrap();

    println!(
        "Writer 1: {} successful writes, {} contentions",
        writer1_successes, writer1_contentions
    );
    println!(
        "Writer 2: {} successful writes, {} contentions",
        writer2_successes, writer2_contentions
    );

    // Assert some things about the test
    assert!(
        writer1_successes + writer2_successes > 0,
        "Writers should have some successful writes"
    );
}
