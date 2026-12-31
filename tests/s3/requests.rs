//! HTTP counters and round-trip delay shared by the WAL benchmarks and S3 tests.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};

// For a single compaction group made entirely of committed receipts.
// The first manifest GET starts publication. The first delete starts
// retirement of the superseded root and the archived receipt rows.
#[derive(Debug, Default)]
pub(crate) struct CompactionTimes {
    pub(crate) publish: OnceLock<Instant>,
    pub(crate) retire: OnceLock<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct WriterRequests {
    pub(crate) page_gets: AtomicU64,
    pub(crate) page_unchanged: AtomicU64,
    pub(crate) page_bytes: AtomicU64,
    pub(crate) page_puts: AtomicU64,
    pub(crate) page_conflicts: AtomicU64,
    pub(crate) ticket_heads: AtomicU64,
}

// Count at the transport boundary so retries count as separate requests.
#[derive(Clone, Debug, Default)]
pub(crate) struct Requests {
    pub(crate) transport_error: Option<fn()>,
    pub(crate) precondition_failed: Option<fn(bool)>,
    pub(crate) counts: Arc<[AtomicU64; 4]>,
    pub(crate) no_pool: bool,
    pub(crate) timeout: Option<Duration>,
    pub(crate) rtt_ms: Arc<AtomicU64>,
    pub(crate) delay_ns: Arc<AtomicU64>,
    pub(crate) compaction: Option<Arc<CompactionTimes>>,
    pub(crate) writers: Option<Arc<WriterRequests>>,
}

impl Requests {
    pub(crate) fn configured_rtt_ms(has_endpoint: bool) -> Result<u16, Box<dyn std::error::Error>> {
        let rtt_ms: u16 = std::env::var("S3WAL_BENCH_RTT_MS")
            .unwrap_or_else(|_| "0".into())
            .parse()?;
        if rtt_ms != 0 && !has_endpoint {
            return Err("S3WAL_BENCH_RTT_MS requires an S3 endpoint".into());
        }
        Ok(rtt_ms)
    }

    // Use the blocking pool for sub-millisecond sleep precision without
    // blocking a Tokio worker or serializing concurrent requests.
    async fn delay(&self, duration: Duration) {
        let start = Instant::now();
        tokio::task::spawn_blocking(move || std::thread::sleep(duration))
            .await
            .expect("latency timer panicked");
        self.delay_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    // GET, LIST, delete (including DeleteObjects), other.
    pub(crate) fn take(&self) -> [u64; 4] {
        self.counts.each_ref().map(|n| n.swap(0, Ordering::Relaxed))
    }
}

impl HttpConnector for Requests {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        let mut options = options.clone();
        if self.no_pool {
            options = options.with_pool_max_idle_per_host(0);
        }
        if let Some(timeout) = self.timeout {
            options = options.with_timeout(timeout);
        }
        let client = ReqwestConnector::default().connect(&options)?;
        Ok(HttpClient::new(Meter {
            client,
            requests: self.clone(),
        }))
    }
}

#[derive(Debug)]
struct Meter {
    client: HttpClient,
    requests: Requests,
}

#[async_trait::async_trait]
impl HttpService for Meter {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let query = request.uri().query().unwrap_or_default();
        let has = |key| {
            query
                .split('&')
                .any(|pair| pair.split('=').next() == Some(key))
        };
        let index = match request.method().as_str() {
            "GET" if has("list-type") => 1,
            "GET" => 0,
            "DELETE" => 2,
            "POST" if has("delete") => 2,
            _ => 3,
        };
        self.requests.counts[index].fetch_add(1, Ordering::Relaxed);
        let mut page = None;
        if let Some(counts) = &self.requests.writers {
            let path = request.uri().path();
            if request.method() == "HEAD" && path.contains("/admission/") {
                counts.ticket_heads.fetch_add(1, Ordering::Relaxed);
            }
            if path.contains("/idempotency/claims/") {
                if request.method() == "GET" {
                    counts.page_gets.fetch_add(1, Ordering::Relaxed);
                    page = Some(counts);
                } else if request.method() == "PUT" {
                    counts.page_puts.fetch_add(1, Ordering::Relaxed);
                    page = Some(counts);
                }
            }
        }
        if let Some(times) = &self.requests.compaction {
            if index == 0 && request.uri().path().ends_with("/manifest/MANIFEST") {
                times.publish.get_or_init(Instant::now);
            } else if index == 2 {
                times.retire.get_or_init(Instant::now);
            }
        }
        let manifest_put =
            request.method() == "PUT" && request.uri().path().ends_with("/manifest/MANIFEST");
        // Read once per attempt so both halves use the same setting, even
        // on errors and retries inside the object store client.
        let rtt_ms = self.requests.rtt_ms.load(Ordering::Relaxed);
        let half = Duration::from_millis(rtt_ms) / 2;
        if rtt_ms != 0 {
            self.requests.delay(half).await;
        }
        let response = self.client.execute(request).await;
        if rtt_ms != 0 {
            self.requests.delay(half).await;
        }
        if let (Some(counts), Ok(r)) = (page, &response) {
            if index == 0 && r.status() == 304 {
                counts.page_unchanged.fetch_add(1, Ordering::Relaxed);
            } else if index == 0 && r.status() == 200 {
                let bytes = r
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok()?.parse().ok())
                    .unwrap_or_default();
                counts.page_bytes.fetch_add(bytes, Ordering::Relaxed);
            } else if index != 0 && r.status() == 412 {
                counts.page_conflicts.fetch_add(1, Ordering::Relaxed);
            }
        }
        match &response {
            Err(_) => {
                if let Some(record) = self.requests.transport_error {
                    record();
                }
            }
            Ok(r) if r.status() == 412 => {
                if let Some(record) = self.requests.precondition_failed {
                    record(manifest_put);
                }
            }
            _ => {}
        }
        response
    }
}
