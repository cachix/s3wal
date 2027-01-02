//! Interrupt the storage server at each conditional receipt write.
use std::{sync::Arc, time::Duration};

use crate::handles::open;
use object_store::{prefix::PrefixStore, ObjectStore};
use s3wal::low_level::{Storage, StorageError};
use s3wal::{Error, LogPosition};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use super::{forward_put, read_put, Boundary, RustFs};
use crate::crash_recovery::keyed::{recover, Step, Write};

fn scoped(store: Arc<dyn ObjectStore>, prefix: &str) -> Arc<dyn ObjectStore> {
    Arc::new(PrefixStore::new(store, prefix))
}

async fn stored(storage: &Storage, key: &str) -> Option<(Vec<u8>, String)> {
    match storage.get_with_e_tag(key).await {
        Ok((bytes, tag)) => Some((Arc::unwrap_or_clone(bytes), tag.unwrap().0)),
        Err(StorageError::NotFound { .. }) => None,
        Err(e) => panic!("read {key}: {e}"),
    }
}

// Forward earlier receipt PUTs one at a time so no sibling can finish
// behind our back while the server is being killed.
async fn interrupt(
    server: &mut RustFs,
    prefix: &str,
    write: Write,
    stop: usize,
    boundary: Boundary,
) {
    let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = scoped(server.store(relay.local_addr().unwrap()), prefix);
    let operation = async {
        let log = open(store, "orders").await.unwrap();
        let result = write.submit(&log).await;
        log.close().await.unwrap();
        result
    };
    tokio::pin!(operation);

    let storage = Storage::new(scoped(server.store(server.address), prefix));
    let target = write.steps()[..=stop]
        .iter()
        .filter(|s| s.is_receipt())
        .count();
    // Poll the writer while the relay reads each request. A connection
    // can be accepted before the client has sent the first HTTP byte.
    let forward = async {
        let mut accepted = 0;
        loop {
            let (client, _) = relay.accept().await.unwrap();
            let mut client = BufReader::new(client);
            let mut line = String::new();
            client.read_line(&mut line).await.unwrap();
            let mut upstream = TcpStream::connect(server.address).await.unwrap();
            upstream.write_all(line.as_bytes()).await.unwrap();
            let path = line.split_whitespace().nth(1).unwrap();
            if !line.starts_with("PUT ") || !path.contains("/orders/idempotency/claims/") {
                tokio::spawn(async move {
                    let _ = io::copy_bidirectional(&mut client, &mut upstream).await;
                });
                continue;
            }

            let key = path.split_once("/orders/").unwrap().1;
            let key = format!("orders/{key}");
            let (body, if_match) = read_put(&mut client, &mut upstream).await;
            let previous = stored(&storage, &key).await;
            if previous.is_some() && if_match.is_none() {
                // A cold writer first tries a conditional create even for an
                // existing key. Let the server return its precondition failure.
                upstream.write_all(b"\r\n").await.unwrap();
                upstream.write_all(&body).await.unwrap();
                tokio::spawn(async move {
                    let _ = io::copy_bidirectional(&mut client, &mut upstream).await;
                });
                continue;
            }
            assert_eq!(if_match.as_ref(), previous.as_ref().map(|(_, tag)| tag));
            let mut upstream = BufReader::new(upstream);
            if accepted + 1 == target {
                assert_eq!(if_match.is_none(), write.steps()[stop] == Step::Claim);
                forward_put(&mut upstream, &body, boundary).await;
                server.kill();
                // Drop this connection without relaying the status line.
                break (key, previous, body);
            }
            let status = forward_put(&mut upstream, &body, Boundary::Accepted).await;
            accepted += 1;
            client.write_all(status.as_bytes()).await.unwrap();
            tokio::spawn(async move {
                let _ = io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    };
    let (key, previous, body) = tokio::select! {
        result = &mut operation => panic!("missed receipt PUT: {result:?}"),
        state = forward => state,
    };
    // Never forward queued sibling requests, even after the restart.
    drop(relay);
    let result = operation.await;
    assert!(matches!(result, Err(Error::StorageError(_))), "{result:?}");
    server.boot();
    let current = stored(&storage, &key).await;
    match boundary {
        Boundary::HalfBody => assert_eq!(current, previous),
        Boundary::Accepted => assert_eq!(current.unwrap().0, body),
    }
}

async fn exercise(server: &mut RustFs, write: Write, stop: usize, boundary: Boundary) {
    let prefix = format!("{write:?}-{stop}-{boundary:?}");
    let store = scoped(server.store(server.address), &prefix);
    let seed = open(store.clone(), "orders").await.unwrap();
    assert_eq!(
        seed.append_once("earlier", vec![7]).await.unwrap(),
        LogPosition::from_offset(1)
    );
    if write == Write::Relocate {
        // Crash once to leave a pending claim, then let an unrelated
        // upload take its slot before interrupting the retry.
        interrupt(server, &prefix, Write::Single, 1, Boundary::Accepted).await;
        assert_eq!(
            seed.append(vec![7]).await.unwrap(),
            LogPosition::from_offset(2)
        );
    }
    seed.close().await.unwrap();
    let before = Storage::new(store.clone())
        .get("orders/manifest/MANIFEST")
        .await
        .unwrap();
    interrupt(server, &prefix, write, stop, boundary).await;

    let persisted = stop - usize::from(boundary == Boundary::HalfBody);
    recover(store, write, persisted, &before, |hook| {
        let client = server
            .builder(server.address)
            .with_http_connector(hook)
            .build()
            .unwrap();
        scoped(Arc::new(client), &prefix)
    })
    .await;
}

#[tokio::test]
#[ignore = "starts and kills a private RustFS server, requires rustfs and curl"]
async fn receipt_writes_survive_restarts() {
    let mut server = RustFs::start();
    for write in [Write::Single, Write::Atomic, Write::Group, Write::Relocate] {
        for (stop, step) in write
            .steps()
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_receipt())
        {
            for boundary in [Boundary::HalfBody, Boundary::Accepted] {
                eprintln!("{write:?} at {step:?} (step {stop}, {boundary:?})");
                tokio::time::timeout(
                    Duration::from_secs(60),
                    exercise(&mut server, write, stop, boundary),
                )
                .await
                .expect("receipt interruption or recovery stalled");
            }
        }
    }
}
