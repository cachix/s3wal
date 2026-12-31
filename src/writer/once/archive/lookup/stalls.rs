//! Attribute manifest retries to their caller and vary DeleteObjects timing
//! without changing the publisher, the writer or the objects they retire.
use super::{Requests, SeedLog};
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

// Compaction polls storage directly. Detached writer uploads do not
// inherit the compactor's scope even on the same runtime thread.
tokio::task_local! {
    pub(super) static COMPACTING: ();
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Normal,
    Separated,
    Serial,
    SeparatedSerial,
}

#[derive(Debug, serde::Serialize)]
struct Attempt {
    op: &'static str,
    start_ns: u64,
    end_ns: u64,
    status: u16,
}

#[derive(Debug)]
pub(super) struct Trace {
    mode: Mode,
    start: OnceLock<Instant>,
    attempts: Mutex<Vec<Attempt>>,
    completed: watch::Sender<usize>,
    release_at: OnceLock<usize>,
    deletes: tokio::sync::Mutex<()>,
}

impl Trace {
    fn new(mode: Mode) -> Arc<Self> {
        Arc::new(Self {
            mode,
            start: OnceLock::new(),
            attempts: Mutex::default(),
            completed: watch::Sender::new(0),
            release_at: OnceLock::new(),
            deletes: tokio::sync::Mutex::new(()),
        })
    }

    pub(super) fn start(&self, start: Instant) {
        self.start.set(start).unwrap();
    }

    pub(super) fn appended(&self, count: usize) {
        self.completed.send_replace(count);
    }

    async fn before_delete(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if matches!(self.mode, Mode::Separated | Mode::SeparatedSerial) {
            // The first delete follows successful publication. Let the
            // outstanding append and its successor finish before any delete.
            let mut completed = self.completed.subscribe();
            let target = *self.release_at.get_or_init(|| *completed.borrow() + 2);
            tokio::time::timeout(
                Duration::from_secs(30),
                completed.wait_for(|count| *count >= target),
            )
            .await
            .expect("writer made no progress after publication")
            .unwrap();
        }
        if matches!(self.mode, Mode::Serial | Mode::SeparatedSerial) {
            return Some(self.deletes.lock().await);
        }
        None
    }

    pub(super) fn report(&self, trial: usize, calls: &[(Instant, Instant)]) {
        let start = *self.start.get().unwrap();
        let stamps = calls
            .iter()
            .map(|(a, b)| {
                [
                    (*a - start).as_nanos() as u64,
                    (*b - start).as_nanos() as u64,
                ]
            })
            .collect::<Vec<_>>();
        let mut attempts = self.attempts.lock().unwrap();
        attempts.sort_by_key(|r| r.start_ns);
        assert!(
            attempts.iter().any(|r| r.op == "delete"),
            "requires S3 bulk deletion"
        );
        assert_eq!(
            attempts
                .iter()
                .filter(|r| r.op == "compact_put" && (200..300).contains(&r.status))
                .count(),
            1
        );
        assert_eq!(
            attempts
                .iter()
                .filter(|r| r.op == "writer_put" && (200..300).contains(&r.status))
                .count(),
            calls.len()
        );
        eprintln!(
            "stalls {}",
            serde_json::json!({
                "trial": trial, "mode": self.mode, "calls_ns": stamps,
                "attempts": &*attempts, "release_at": self.release_at.get()
            })
        );
    }
}

#[derive(Debug)]
pub(super) struct Connector(pub(super) Requests, pub(super) Arc<Trace>);

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Observe(
            self.0.connect(options)?,
            self.1.clone(),
        )))
    }
}

#[derive(Debug)]
struct Observe(HttpClient, Arc<Trace>);

#[async_trait::async_trait]
impl HttpService for Observe {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let Some(start) = self.1.start.get() else {
            return self.0.execute(request).await;
        };
        let path = request.uri().path();
        let manifest = path.ends_with("/manifest/MANIFEST");
        let compact = COMPACTING.try_with(|_| ()).is_ok();
        let op = match request.method().as_str() {
            "PUT" if manifest && compact => "compact_put",
            "GET" if manifest && compact => "compact_get",
            "PUT" if manifest => "writer_put",
            "GET" if manifest => "writer_get",
            "PUT" if path.ends_with(".s3wal") => "fragment",
            "POST"
                if request.uri().query().is_some_and(|q| {
                    q.split('&')
                        .any(|kv| kv.split('=').next() == Some("delete"))
                }) =>
            {
                "delete"
            }
            _ => return self.0.execute(request).await,
        };
        // Exclude the experimental gate and queue from HTTP duration.
        let _slot = if op == "delete" {
            self.1.before_delete().await
        } else {
            None
        };
        let start_ns = start.elapsed().as_nanos() as u64;
        let result = self.0.execute(request).await;
        let end_ns = start.elapsed().as_nanos() as u64;
        self.1.attempts.lock().unwrap().push(Attempt {
            op,
            start_ns,
            end_ns,
            status: result.as_ref().map_or(0, |r| r.status().as_u16()),
        });
        result
    }
}

#[tokio::test]
#[ignore = "profiles manifest conflicts and bulk deletes on an S3 endpoint"]
async fn profile_compaction_stalls() {
    assert!(
        std::env::var_os("S3WAL_TEST_ENDPOINT").is_some(),
        "run via benchmarks/rustfs.sh"
    );
    let rtt = Requests::configured_rtt_ms(true).unwrap();
    let seed = SeedLog::build().await;
    let modes = [
        Mode::Normal,
        Mode::Separated,
        Mode::Serial,
        Mode::SeparatedSerial,
    ];
    for trial in 0..modes.len() {
        for step in [0, 1, 3, 2] {
            let mode = modes[(trial + step) % modes.len()];
            super::foreground_trial(&seed, trial, 16, rtt, Some(Trace::new(mode))).await;
        }
    }
}
