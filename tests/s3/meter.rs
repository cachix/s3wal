//! Count logical operations separately from SDK retries and injected latency.
use futures::stream::BoxStream;
use object_store::{path::Path, *};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    Arc,
};

#[derive(Debug, Default)]
pub(crate) struct Counts {
    pub(crate) operations: AtomicUsize,
    pub(crate) lists: AtomicUsize,
    pub(crate) puts: AtomicUsize,
    pub(crate) put_bytes: AtomicUsize,
    pub(crate) manifest_gets: AtomicUsize,
    pub(crate) manifest_get_us: AtomicU64,
    pub(crate) manifest_bytes: AtomicUsize,
    pub(crate) largest: AtomicUsize,
    pub(crate) snapshot_bytes: AtomicUsize,
    pub(crate) snapshot_puts: AtomicUsize,
    pub(crate) snapshot_gets: AtomicUsize,
    pub(crate) fragment_bytes: AtomicUsize,
    pub(crate) fragment_gets: AtomicUsize,
    pub(crate) fragment_puts: AtomicUsize,
    pub(crate) group_gets: AtomicUsize,
    pub(crate) rejected_claim_creates: AtomicUsize,
    pub(crate) claim_puts: AtomicUsize,
    pub(crate) claim_gets: AtomicUsize,
    pub(crate) claim_bytes: AtomicUsize,
}

#[derive(Debug)]
struct Meter {
    inner: Arc<dyn ObjectStore>,
    counts: Arc<Counts>,
}

impl std::fmt::Display for Meter {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Meter {
    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.counts.puts.fetch_add(1, Relaxed);
        self.counts
            .put_bytes
            .fetch_add(data.content_length(), Relaxed);
        if path.as_ref().ends_with("/manifest/MANIFEST") && matches!(opts.mode, PutMode::Update(_))
        {
            self.counts
                .manifest_bytes
                .fetch_add(data.content_length(), Relaxed);
            self.counts
                .largest
                .fetch_max(data.content_length(), Relaxed);
        } else if path.as_ref().ends_with(".s3wal") {
            self.counts
                .fragment_bytes
                .fetch_add(data.content_length(), Relaxed);
            self.counts.fragment_puts.fetch_add(1, Relaxed);
        } else if path.as_ref().contains("/snapshot/") {
            self.counts
                .snapshot_bytes
                .fetch_add(data.content_length(), Relaxed);
            self.counts.snapshot_puts.fetch_add(1, Relaxed);
        } else if path.as_ref().contains("/idempotency/claims/") {
            self.counts.claim_puts.fetch_add(1, Relaxed);
            self.counts
                .claim_bytes
                .fetch_add(data.content_length(), Relaxed);
            if matches!(opts.mode, PutMode::Create) {
                let result = self.inner.put_opts(path, data, opts).await;
                if matches!(
                    result,
                    Err(Error::AlreadyExists { .. } | Error::Precondition { .. })
                ) {
                    self.counts.rejected_claim_creates.fetch_add(1, Relaxed);
                }
                return result;
            }
        }
        self.inner.put_opts(path, data, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.counts.operations.fetch_add(1, Relaxed);
        if path.as_ref().ends_with("/manifest/MANIFEST") {
            self.counts.manifest_gets.fetch_add(1, Relaxed);
            let start = std::time::Instant::now();
            let result = self.inner.get_opts(path, opts).await;
            self.counts
                .manifest_get_us
                .fetch_add(start.elapsed().as_micros() as u64, Relaxed);
            return result;
        }
        if path.as_ref().contains("/snapshot/") {
            self.counts.snapshot_gets.fetch_add(1, Relaxed);
        }
        if path.as_ref().ends_with(".s3wal") {
            self.counts.fragment_gets.fetch_add(1, Relaxed);
        }
        if path.as_ref().contains("/idempotency/groups/") {
            self.counts.group_gets.fetch_add(1, Relaxed);
        }
        if path.as_ref().contains("/idempotency/claims/") {
            self.counts.claim_gets.fetch_add(1, Relaxed);
        }
        self.inner.get_opts(path, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.inner.put_multipart_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.counts.lists.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.counts.lists.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.counts.operations.fetch_add(1, Relaxed);
        self.inner.copy_opts(from, to, opts).await
    }
}

pub(crate) fn metered(inner: Arc<dyn ObjectStore>) -> (Arc<dyn ObjectStore>, Arc<Counts>) {
    let counts = Arc::new(Counts::default());
    let store = Arc::new(Meter {
        inner,
        counts: counts.clone(),
    });
    (store, counts)
}
