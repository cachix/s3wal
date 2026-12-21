//! Lose a writer and its storage server during the same round of keyed appends.
use std::{
    collections::HashSet,
    env, fs,
    io::{Read, Write},
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use s3wal::{open_with_profile, Error, Limits, LogPosition, Profile, Storage};

use super::{RustFs, BUCKET};
use crate::randomized::{entry, seeds, Model};

const TEST: &str = "rustfs_restart::keyed::randomized_process_crashes";
const WORKER: &str = "S3WAL_RUSTFS_WORKER";

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
enum Cut {
    Claim,
    Fragment,
    Publication,
    Update,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Plan {
    address: SocketAddr,
    prefix: String,
    id: u8,
    profile: Profile,
    batch: Vec<u8>,
    cut: Option<Cut>,
}

#[derive(Clone, Debug)]
struct Hook {
    armed: Arc<AtomicBool>,
    cut: Option<Cut>,
}

impl HttpConnector for Hook {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            http: ReqwestConnector::default().connect(options)?,
            hook: self.clone(),
        }))
    }
}

#[derive(Debug)]
struct Client {
    http: HttpClient,
    hook: Hook,
}

// Each child has its own directory and a current-thread runtime. Block
// the whole process here, including other PUTs waiting for their replies.
fn pause(event: &str, value: &str) {
    fs::write("pending", value).unwrap();
    fs::rename("pending", event).unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.method() != "PUT" {
            return self.http.execute(request).await;
        }
        let path = request.uri().path().to_owned();
        let update = request.headers().contains_key("if-match");
        let response = self.http.execute(request).await?;
        if !response.status().is_success() {
            return Ok(response);
        }
        let fragment = path.ends_with(".s3wal");
        if fragment {
            // Remember even an upload whose response never reaches s3wal.
            let encoded = path.strip_prefix(&format!("/{BUCKET}/")).unwrap();
            let key = object_store::path::Path::from_url_path(encoded).unwrap();
            let tag = response.headers()["etag"].to_str().unwrap();
            writeln!(
                fs::OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open("uploads")
                    .unwrap(),
                "{key} {tag}"
            )
            .unwrap();
        }
        let receipt = path.contains("/idempotency/v1/");
        let matches = match self.hook.cut {
            Some(Cut::Claim) => receipt && !update,
            Some(Cut::Fragment) => fragment,
            Some(Cut::Publication) => path.ends_with("/manifest/MANIFEST"),
            Some(Cut::Update) => receipt && update,
            None => false,
        };
        if matches && self.hook.armed.swap(false, Ordering::SeqCst) {
            pause("accepted", &format!("{:?}", self.hook.cut.unwrap()));
            // Only the second paused writer resumes, with RustFS offline.
            return Err(HttpError::new(
                HttpErrorKind::Interrupted,
                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
            ));
        }
        Ok(response)
    }
}

async fn worker(plan: Plan) {
    let hook = Hook {
        armed: Arc::default(),
        cut: plan.cut,
    };
    let store = RustFs::client(plan.address, &env::var("S3WAL_PRIVATE_SECRET").unwrap())
        .with_http_connector(hook.clone())
        .build()
        .unwrap();
    let writer = open_with_profile(
        Arc::new(store),
        &plan.prefix,
        &format!("client-{}", plan.id),
        plan.profile,
    )
    .await
    .unwrap();
    let (key, data) = entry(plan.id);
    let at = writer.append_once(&key, data).await.unwrap();
    pause("ready", &at.offset().to_string());
    hook.armed.store(true, Ordering::SeqCst);
    let batch = plan.batch.into_iter().map(entry).collect();
    match writer.append_keyed(batch).await {
        Ok(at) => {
            let positions: Vec<_> = at.iter().map(|pos| pos.offset()).collect();
            fs::write("ack", serde_json::to_vec(&positions).unwrap()).unwrap();
            // Peers can publish every fragment we uploaded. If we never
            // won a manifest PUT, stop just after the acknowledgement.
            if matches!(plan.cut, Some(Cut::Publication)) && hook.armed.load(Ordering::SeqCst) {
                pause("accepted", "Acknowledgement");
            }
        }
        Err(Error::StorageError(e))
            if matches!(e.as_ref(), object_store::Error::Generic { .. })
                && PathBuf::from(format!("../{}-offline", plan.prefix)).exists() => {}
        Err(
            Error::LogContentionRetry | Error::LogContentionFailure | Error::LogContentionDurable,
        ) => {}
        Err(e) => panic!("unexpected append error: {e:?}"),
    }
}

struct Writer {
    child: Child,
    dir: PathBuf,
    plan: Plan,
}

impl Writer {
    fn spawn(server: &RustFs, plan: Plan) -> Self {
        let dir = server
            .work
            .path()
            .join(format!("{}-{}", plan.prefix, plan.id));
        fs::create_dir(&dir).unwrap();
        let child = Command::new(env::current_exe().unwrap())
            .args(["--exact", TEST, "--ignored", "--nocapture"])
            .current_dir(&dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .env(WORKER, serde_json::to_string(&plan).unwrap())
            .env("S3WAL_PRIVATE_SECRET", &server.secret)
            .spawn()
            .unwrap();
        Self { child, dir, plan }
    }

    async fn wait_for(&mut self, event: &str) {
        while !self.dir.join(event).exists() {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "missed {event}: {:?}",
                self.plan
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn resume(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
    }

    async fn finish(&mut self) {
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}: {:?}", self.plan);
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn audit(&self, storage: &Storage, model: &mut Model, accepted: &mut HashSet<String>) {
        let at = fs::read_to_string(self.dir.join("ready")).unwrap();
        model.observe(self.plan.id, LogPosition::from_offset(at.parse().unwrap()));
        let ack = self.dir.join("ack");
        if ack.exists() {
            let at: Vec<u64> = serde_json::from_slice(&fs::read(ack).unwrap()).unwrap();
            assert_eq!(at.len(), self.plan.batch.len());
            for (&id, offset) in self.plan.batch.iter().zip(at) {
                model.observe(id, LogPosition::from_offset(offset));
            }
        }
        for line in fs::read_to_string(self.dir.join("uploads"))
            .unwrap()
            .lines()
        {
            let (key, expected) = line.split_once(' ').unwrap();
            let (_, tag) = storage.get_with_e_tag(key).await.unwrap();
            assert_eq!(tag.unwrap().0, expected, "changed upload {key}");
            assert!(accepted.insert(key.to_owned()), "stored twice: {key}");
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn exercise(server: &mut RustFs, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let prefix = format!("race-{seed}");
    s3wal::open(server.store(server.address), &prefix)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let n: u8 = rng.gen_range(3..=5);
    let mut cuts = [Cut::Claim, Cut::Fragment, Cut::Publication, Cut::Update];
    cuts.shuffle(&mut rng);
    let mut writers = Vec::new();
    let mut end = n + 1;
    for id in 0..n {
        // One already acknowledged key, one shared new key and private
        // keys ensure even the loser of the shared claim has work to do.
        let mut batch = vec![rng.gen_range(0..n), n];
        let count = rng.gen_range(2..=4);
        batch.extend(end..end + count);
        end += count;
        batch.shuffle(&mut rng);
        let plan = Plan {
            address: server.address,
            prefix: prefix.clone(),
            id,
            profile: if rng.gen_bool(0.5) {
                Profile::Latency
            } else {
                Profile::MultiWriter
            },
            batch,
            cut: cuts[..2].get(id as usize).copied(),
        };
        writers.push(Writer::spawn(server, plan));
    }
    for writer in &mut writers {
        writer.wait_for("ready").await;
    }
    for writer in &mut writers {
        writer.resume();
    }
    writers[0].wait_for("accepted").await;
    writers[0].child.kill().unwrap();
    assert!(!writers[0].child.wait().unwrap().success());
    writers[1].wait_for("accepted").await;
    fs::write(server.work.path().join(format!("{prefix}-offline")), []).unwrap();
    server.kill();
    writers[1].resume();
    for writer in &mut writers[1..] {
        writer.finish().await;
    }
    server.boot();

    eprintln!(
        "{n} writers, killed writer at {}, stopped RustFS at {}, {} batches acknowledged",
        fs::read_to_string(writers[0].dir.join("accepted")).unwrap(),
        fs::read_to_string(writers[1].dir.join("accepted")).unwrap(),
        writers
            .iter()
            .filter(|w| w.dir.join("ack").exists())
            .count(),
    );
    let store = server.store(server.address);
    let storage = Storage::new(store.clone());
    let mut model = Model::default();
    model.resize(end.into());
    let mut accepted = HashSet::new();
    for writer in &writers {
        writer.audit(&storage, &mut model, &mut accepted).await;
    }
    // Read before opening a writer can publish an orphan.
    model.check(store.clone(), &prefix, 1, 1, false).await;
    let audit = s3wal::open(store.clone(), &prefix).await.unwrap();
    // Every successful upload must now be published, including any
    // orphan. A disconnect can leave additional uploads without a reply.
    let reader = audit.reader(Default::default()).await.unwrap();
    let fragments = reader
        .scan(LogPosition::from_offset(1), Limits::UNLIMITED)
        .await
        .unwrap();
    for fragment in fragments {
        accepted.remove(&s3wal::fragment_path(&prefix, &fragment.path));
    }
    assert!(
        accepted.is_empty(),
        "unpublished after recovery: {accepted:?}"
    );
    model.check(store.clone(), &prefix, 1, 1, false).await;
    let mut ids: Vec<_> = (0..end).collect();
    ids.shuffle(&mut rng);
    for id in ids {
        let (key, data) = entry(id);
        model.observe(id, audit.append_once(&key, data).await.unwrap());
    }
    audit.close().await.unwrap();
    model.check(store, &prefix, 1, 1, true).await;
    server.kill();
    server.boot();
    model
        .check(server.store(server.address), &prefix, 1, 1, true)
        .await;
}

#[tokio::test]
#[ignore = "kills writer processes and private RustFS servers, requires rustfs and curl"]
async fn randomized_process_crashes() {
    if let Ok(args) = env::var(WORKER) {
        worker(serde_json::from_str(&args).unwrap()).await;
        return;
    }
    let mut server = RustFs::start();
    for seed in seeds(4) {
        eprintln!("S3WAL_SEED={seed}");
        tokio::time::timeout(Duration::from_secs(120), exercise(&mut server, seed))
            .await
            .unwrap_or_else(|_| panic!("stalled at seed {seed}"));
    }
}
