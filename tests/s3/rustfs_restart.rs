//! Exercise the real HTTP client across a hard stop of a private RustFS server.
use std::{
    net::SocketAddr,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

use crate::handles::open_or_initialize;
use object_store::{aws::AmazonS3Builder, ClientOptions, ObjectStore, RetryConfig};
use s3wal::low_level::{
    prefixed_fragment_path, AppendContention, AppendOutcome, FragmentSeqNo, Storage, StorageError,
};
use s3wal::LogPosition;
use tokio::{
    io::{self, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

use crate::common::assert_numbered_replay;

mod collection;
mod concurrent;
mod keyed;
mod maintenance;
mod process;
mod receipts;

const ACCESS: &str = "s3wal-local";
const BUCKET: &str = "s3wal-tests";

struct RustFs {
    address: SocketAddr,
    secret: String,
    work: tempfile::TempDir,
    child: Child,
}

impl RustFs {
    fn start() -> Self {
        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let secret = uuid::Uuid::new_v4().simple().to_string();
        let work = tempfile::tempdir().unwrap();
        std::fs::create_dir(work.path().join("data")).unwrap();
        let child = Self::spawn(address, &secret, &work);
        let server = Self {
            address,
            secret,
            work,
            child,
        };
        server.ready(true);
        server
    }

    fn spawn(address: SocketAddr, secret: &str, work: &tempfile::TempDir) -> Child {
        Command::new("rustfs")
            .current_dir(work.path())
            .env_clear()
            .env("HOME", work.path())
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("RUSTFS_CONSOLE_ENABLE", "false")
            .env("RUSTFS_ACCESS_KEY", ACCESS)
            .env("RUSTFS_SECRET_KEY", secret)
            .args([
                "server",
                "--address",
                &address.to_string(),
                "--region",
                "us-east-1",
            ])
            .arg(work.path().join("data"))
            .stdout(Stdio::null())
            .spawn()
            .expect("install rustfs on PATH")
    }

    fn ready(&self, create: bool) {
        // Only create the bucket on the first boot. A restart must preserve it.
        let result = Command::new("curl")
            .args([
                "-q",
                "-fsS",
                "--noproxy",
                "*",
                "--retry",
                "15",
                "--retry-connrefused",
                "--retry-delay",
                "1",
                "--max-time",
                "5",
                "--retry-max-time",
                "20",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--user",
                &format!("{ACCESS}:{}", self.secret),
            ])
            .args(if create {
                &["-X", "PUT"][..]
            } else {
                &["--head"][..]
            })
            .arg(format!("http://{}/{BUCKET}", self.address))
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "RustFS bucket unavailable: {}",
            String::from_utf8_lossy(&result.stderr)
        );
    }

    fn kill(&mut self) {
        assert!(self.child.try_wait().unwrap().is_none());
        self.child.kill().unwrap();
        assert!(!self.child.wait().unwrap().success());
    }

    fn boot(&mut self) {
        self.child = Self::spawn(self.address, &self.secret, &self.work);
        self.ready(false);
    }

    fn store(&self, address: SocketAddr) -> Arc<dyn ObjectStore> {
        Arc::new(self.builder(address).build().unwrap())
    }

    fn builder(&self, address: SocketAddr) -> AmazonS3Builder {
        Self::client(address, &self.secret)
    }

    fn client(address: SocketAddr, secret: &str) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_endpoint(format!("http://{address}"))
            .with_access_key_id(ACCESS)
            .with_secret_access_key(secret)
            .with_region("us-east-1")
            .with_bucket_name(BUCKET)
            // One request per connection. Expose disconnects directly to s3wal.
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(true)
                    .with_pool_max_idle_per_host(0),
            )
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
    }
}

impl Drop for RustFs {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
    DuringFragment,
    StoredFragment,
    UnavailableReadback,
    DuringManifest,
    StoredManifest,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Boundary {
    HalfBody,
    Accepted,
}

// Forward signed headers, leaving the final blank line and body for the relay.
async fn read_put(
    client: &mut BufReader<TcpStream>,
    server: &mut TcpStream,
) -> (Vec<u8>, Option<String>) {
    let mut length = None;
    let mut if_match = None;
    let mut create = false;
    loop {
        let mut line = String::new();
        assert_ne!(client.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            } else if name.eq_ignore_ascii_case("if-match") {
                if_match = Some(value.trim().to_owned());
            } else if name.eq_ignore_ascii_case("if-none-match") {
                assert_eq!(value.trim(), "*");
                create = true;
            }
        }
        server.write_all(line.as_bytes()).await.unwrap();
    }
    assert_ne!(
        create,
        if_match.is_some(),
        "expected one conditional header"
    );
    let mut body = vec![0; length.expect("PUT must specify a length")];
    client.read_exact(&mut body).await.unwrap();
    (body, if_match)
}

// Stop at the chosen boundary without delivering the response to the client.
async fn forward_put(server: &mut BufReader<TcpStream>, body: &[u8], boundary: Boundary) -> String {
    let mut response = String::new();
    if boundary == Boundary::HalfBody {
        // Get a handshake from RustFS before sending only half the body.
        server
            .write_all(b"Expect: 100-continue\r\n\r\n")
            .await
            .unwrap();
        server.read_line(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 100 "), "{response}");
        server.write_all(&body[..body.len() / 2]).await.unwrap();
    } else {
        server.write_all(b"\r\n").await.unwrap();
        server.write_all(body).await.unwrap();
        server.read_line(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    }
    response
}

async fn exercise(server: &mut RustFs, cut: Cut) {
    let prefix = format!("{cut:?}");
    let direct = server.store(server.address);
    let seed = open_or_initialize(direct.clone(), &prefix, "seed")
        .await
        .unwrap();
    let first = LogPosition::from_offset(1);
    assert_eq!(seed.append(vec![1]).await.unwrap(), first);

    let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = server.store(relay.local_addr().unwrap());
    let writer_prefix = prefix.clone();
    let mut write = tokio::spawn(async move {
        let log = open_or_initialize(store, &writer_prefix, "writer")
            .await
            .unwrap();
        let outcome = log
            .append_with_options_outcome(vec![2], None)
            .await
            .unwrap();
        log.close().await.unwrap();
        outcome
    });
    let suffix = match cut {
        Cut::DuringFragment | Cut::StoredFragment | Cut::UnavailableReadback => ".s3wal",
        Cut::DuringManifest | Cut::StoredManifest => "/manifest/MANIFEST",
    };
    let mut interrupted = false;
    let mut failed_readback = false;
    let outcome = loop {
        let (client, _) = tokio::select! {
            result = &mut write => break result.unwrap(),
            accepted = relay.accept() => accepted.unwrap(),
        };
        let mut client = BufReader::new(client);
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        let upstream = TcpStream::connect(server.address).await;
        if interrupted && cut == Cut::UnavailableReadback {
            assert!(line.starts_with("GET ") && line.contains(".s3wal"));
            assert_eq!(
                upstream.unwrap_err().kind(),
                io::ErrorKind::ConnectionRefused
            );
            failed_readback = true;
            continue;
        }
        let mut upstream = upstream.unwrap();
        upstream.write_all(line.as_bytes()).await.unwrap();
        if interrupted
            || !line.starts_with("PUT ")
            || !line.split_whitespace().nth(1).unwrap().ends_with(suffix)
        {
            tokio::spawn(async move {
                let _ = io::copy_bidirectional(&mut client, &mut upstream).await;
            });
            continue;
        }

        let (body, _) = read_put(&mut client, &mut upstream).await;
        let boundary = match cut {
            Cut::DuringFragment | Cut::DuringManifest => Boundary::HalfBody,
            _ => Boundary::Accepted,
        };
        let mut upstream = BufReader::new(upstream);
        forward_put(&mut upstream, &body, boundary).await;
        server.kill();
        interrupted = true;
        if cut == Cut::UnavailableReadback {
            // Lose the response and keep the server down until the writer returns.
            continue;
        }
        server.boot();
        // Inspect the persisted state before disconnecting the live writer.
        let visible = if cut == Cut::StoredManifest { 2 } else { 1 };
        assert_numbered_replay(&seed, visible).await;
        let key = prefixed_fragment_path(&prefix, FragmentSeqNo::from_u64(2));
        let tail = Storage::new(direct.clone()).get(&key).await;
        if cut == Cut::DuringFragment {
            assert!(matches!(tail, Err(StorageError::NotFound { .. })));
        } else {
            tail.unwrap();
        }
        // Dropping the client socket loses the response. Relay all retries.
    };
    assert!(interrupted, "missed {cut:?}");
    match cut {
        Cut::UnavailableReadback => {
            assert!(failed_readback);
            assert_eq!(
                outcome,
                AppendOutcome::Contended(AppendContention::Indeterminate)
            );
            server.boot();
            assert_numbered_replay(&seed, 1).await;
            // Reconcile by reopening. Never resubmit the ambiguous append.
            let recovered = open_or_initialize(direct, &prefix, "recover")
                .await
                .unwrap();
            recovered.close().await.unwrap();
        }
        Cut::StoredManifest => {
            assert_eq!(outcome, AppendOutcome::Contended(AppendContention::Durable))
        }
        _ => assert_eq!(outcome, AppendOutcome::Committed(first + 1usize), "{cut:?}"),
    }
    assert_numbered_replay(&seed, 2).await;
    seed.close().await.unwrap();
}

#[tokio::test]
#[ignore = "starts and kills a private RustFS server, requires rustfs and curl"]
async fn rustfs_restart_during_writes() {
    let mut server = RustFs::start();
    let cuts = [
        Cut::DuringFragment,
        Cut::StoredFragment,
        Cut::UnavailableReadback,
        Cut::DuringManifest,
        Cut::StoredManifest,
    ];
    for cut in cuts {
        tokio::time::timeout(Duration::from_secs(45), exercise(&mut server, cut))
            .await
            .unwrap_or_else(|_| panic!("stalled at {cut:?}"));
    }

    // Crash once more after acknowledgement, then reopen with fresh clients.
    server.kill();
    server.boot();
    for cut in cuts {
        let log = open_or_initialize(server.store(server.address), &format!("{cut:?}"), "audit")
            .await
            .unwrap();
        assert_numbered_replay(&log, 2).await;
        assert_eq!(
            log.append(vec![3]).await.unwrap(),
            LogPosition::from_offset(3)
        );
        assert_numbered_replay(&log, 3).await;
        log.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "starts and kills a private RustFS server, requires rustfs and curl"]
async fn batch_receipt_survives_restart_without_the_fragment() {
    let mut server = RustFs::start();
    let prefix = "groups";
    let store = server.store(server.address);
    let writer = crate::handles::open(store.clone(), prefix).await.unwrap();
    let records: Vec<_> = (0..64).map(|i| (i.to_string(), vec![23])).collect();
    let positions = writer.append_keyed(records.clone()).await.unwrap();
    let end = LogPosition::from_offset(65);
    writer
        .reader(Default::default())
        .await
        .unwrap()
        .update_intrinsic_cursor(end, 1, "collector", false)
        .await
        .unwrap();
    writer
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    let disk = Storage::new(store);
    assert!(disk.list_prefix("groups/log").await.unwrap().is_empty());
    assert_eq!(
        disk.list_prefix("groups/idempotency/groups")
            .await
            .unwrap()
            .len(),
        1
    );
    server.kill();
    drop(writer);
    server.boot();
    let store = server.store(server.address);
    let recovered = crate::handles::open(store.clone(), prefix).await.unwrap();
    assert_eq!(
        recovered.append_keyed(records.clone()).await.unwrap(),
        positions
    );
    assert_eq!(recovered.compact_receipts().await.unwrap(), records.len());
    let audit = crate::handles::open(store, prefix).await.unwrap();
    assert_eq!(audit.append_keyed(records).await.unwrap(), positions);
    assert_eq!(audit.append(vec![42]).await.unwrap(), end);
}
