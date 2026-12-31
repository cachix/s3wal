//! HTTP counters and round-trip delay shared by the WAL benchmarks and S3 tests.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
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

pub(crate) const STRANDED: &str = "admission/000000000000000000000000000000000000000000000000";

#[derive(Debug, Default)]
pub(crate) struct OperationTimes {
    pub(crate) attempts: u64,
    pub(crate) conflicts: u64,
    pub(crate) errors: u64,
    pub(crate) samples: Vec<(Instant, Duration, Option<tokio::task::Id>)>,
}

#[derive(Debug, Default)]
pub(crate) struct WriterRequests {
    pub(crate) timings: Option<Mutex<BTreeMap<&'static str, OperationTimes>>>,
    pub(crate) page_gets: AtomicU64,
    pub(crate) page_unchanged: AtomicU64,
    pub(crate) page_bytes: AtomicU64,
    pub(crate) page_puts: AtomicU64,
    pub(crate) page_conflicts: AtomicU64,
    pub(crate) create_conflicts: AtomicU64,
    pub(crate) manifest_gets: AtomicU64,
    pub(crate) ticket_puts: AtomicU64,
    pub(crate) ticket_heads: AtomicU64,
    pub(crate) first_head_delay: Option<Duration>,
    pub(crate) head_delay_finished: AtomicBool,
    pub(crate) stale_delete_delay: Option<Duration>,
    pub(crate) ticket_delete_delay: Option<Duration>,
    pub(crate) delayed_ticket_deletes: AtomicU64,
    pub(crate) stale_deletes: AtomicU64,
    pub(crate) slowest_us: AtomicU64,
    pub(crate) total_us: AtomicU64,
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

// Keep only fixed labels. LIST carries its prefix in the query and
// DeleteObjects can carry even a single ticket in the XML body.
pub(crate) fn writer_operation(request: &HttpRequest, index: usize) -> &'static str {
    let path = request.uri().path();
    if index == 1 {
        let query = request.uri().query().unwrap_or_default();
        let tickets = query
            .split('&')
            .filter_map(|s| s.strip_prefix("prefix="))
            .any(|p| {
                p.replace("%2F", "/")
                    .replace("%2f", "/")
                    .trim_end_matches('/')
                    .ends_with("/admission")
            });
        return if tickets { "ticket_list" } else { "other_list" };
    }
    if index == 2 {
        return match request.method().as_str() {
            "DELETE" if path.contains("/admission/") => "ticket_delete",
            "POST" if delete_contains(request, "/admission/") => "ticket_delete_objects",
            _ => "other_delete",
        };
    }
    let page = path.contains("/idempotency/claims/");
    let manifest = path.ends_with("/manifest/MANIFEST");
    match request.method().as_str() {
        "HEAD" if path.contains("/admission/") => "ticket_head",
        "PUT" if path.contains("/admission/") => "ticket_put",
        "GET" if path.contains("/idempotency/groups/") => "group_get",
        "PUT" if path.contains("/idempotency/groups/") => "group_put",
        "GET" if page => "page_get",
        "PUT" if page && request.headers().contains_key("if-none-match") => "page_create",
        "PUT" if page => "page_update",
        "HEAD" if manifest => "manifest_head",
        "GET" if manifest => "manifest_get",
        "PUT" if manifest => "manifest_put",
        "GET" if path.ends_with(".s3wal") => "fragment_get",
        "PUT" if path.ends_with(".s3wal") => "fragment_put",
        "GET" if path.contains("/snapshot/") => "snapshot_get",
        "PUT" if path.contains("/snapshot/") => "snapshot_put",
        "GET" => "other_get",
        "PUT" => "other_put",
        _ => "other",
    }
}

fn delete_contains(request: &HttpRequest, key: &str) -> bool {
    request
        .body()
        .as_bytes()
        .and_then(|b| std::str::from_utf8(b).ok())
        .is_some_and(|xml| xml.contains(key))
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
        let mut create = false;
        let mut profile = None;
        if let Some(counts) = &self.requests.writers {
            if let Some(times) = &counts.timings {
                let op = writer_operation(&request, index);
                times.lock().unwrap().entry(op).or_default().attempts += 1;
                profile = Some((times, op));
            }
            let path = request.uri().path();
            if let (2, Some(delay)) = (index, counts.ticket_delete_delay) {
                if matches!(
                    writer_operation(&request, index),
                    "ticket_delete" | "ticket_delete_objects"
                ) {
                    counts
                        .delayed_ticket_deletes
                        .fetch_add(1, Ordering::Relaxed);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
            if let (2, Some(delay)) = (index, counts.stale_delete_delay) {
                // The S3 client can use DeleteObjects even for one key.
                if path.ends_with(STRANDED) || delete_contains(&request, STRANDED) {
                    counts.stale_deletes.fetch_add(1, Ordering::Relaxed);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
            if index == 0 && path.ends_with("/manifest/MANIFEST") {
                counts.manifest_gets.fetch_add(1, Ordering::Relaxed);
            }
            if request.method() == "PUT" && path.contains("/admission/") {
                counts.ticket_puts.fetch_add(1, Ordering::Relaxed);
            }
            if request.method() == "HEAD" && path.contains("/admission/") {
                let prior = counts.ticket_heads.fetch_add(1, Ordering::Relaxed);
                if let (0, Some(delay)) = (prior, counts.first_head_delay) {
                    tokio::time::sleep(delay).await;
                    counts.head_delay_finished.store(true, Ordering::Relaxed);
                }
            }
            if path.contains("/idempotency/claims/") {
                if request.method() == "GET" {
                    counts.page_gets.fetch_add(1, Ordering::Relaxed);
                    page = Some(counts);
                } else if request.method() == "PUT" {
                    create = request.headers().contains_key("if-none-match");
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
        let started = self.requests.writers.as_ref().map(|_| Instant::now());
        let response = self.client.execute(request).await;
        if let (Some(counts), Some(started)) = (&self.requests.writers, started) {
            let elapsed = started.elapsed();
            let us = elapsed.as_micros() as u64;
            counts.slowest_us.fetch_max(us, Ordering::Relaxed);
            counts.total_us.fetch_add(us, Ordering::Relaxed);
            if let Some((times, op)) = profile {
                let mut times = times.lock().unwrap();
                let row = times.get_mut(op).unwrap();
                row.conflicts += u64::from(response.as_ref().is_ok_and(|r| r.status() == 412));
                row.errors += u64::from(response.is_err());
                row.samples.push((started, elapsed, tokio::task::try_id()));
            }
        }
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
                if create {
                    counts.create_conflicts.fetch_add(1, Ordering::Relaxed);
                }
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
