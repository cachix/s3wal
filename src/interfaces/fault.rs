use super::*;

/// The label used by downstream services to target s3wal fragment uploads with fault injection.
pub const FRAGMENT_UPLOAD_FAULT_LABEL: &str = "s3wal.fragment_upload";
/// Faults that can be injected immediately before a fragment upload begins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentUploadFault {
    Unavailable,
    Delay(Duration),
}

/// Supplies optional upload faults to s3wal without coupling the crate to a specific registry.
pub trait FragmentUploadFaultInjector: Send + Sync + 'static {
    fn fault_for_upload(&self) -> Option<FragmentUploadFault>;
}

impl FragmentUploadFaultInjector for () {
    fn fault_for_upload(&self) -> Option<FragmentUploadFault> {
        None
    }
}

/// Wraps a fragment manager factory so every publisher it creates applies upload fault injection.
pub struct FaultInjectingFragmentManagerFactory<F> {
    inner: F,
    fault_injector: Option<Arc<dyn FragmentUploadFaultInjector>>,
}

impl<F> FaultInjectingFragmentManagerFactory<F> {
    pub fn new(inner: F, fault_injector: Option<Arc<dyn FragmentUploadFaultInjector>>) -> Self {
        Self {
            inner,
            fault_injector,
        }
    }

    pub fn inner(&self) -> &F {
        &self.inner
    }

    pub fn into_inner(self) -> F {
        self.inner
    }
}

impl<F: Clone> Clone for FaultInjectingFragmentManagerFactory<F> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            fault_injector: self.fault_injector.as_ref().map(Arc::clone),
        }
    }
}

/// A fragment uploader wrapper that applies fault injection before delegating to
/// the wrapped uploader.
///
/// This type is public because it is observable through
/// `FaultInjectingFragmentManagerFactory`'s associated publisher type.
pub struct FaultInjectingFragmentUploader<FP: FragmentPointer, U: FragmentUploader<FP>> {
    inner: U,
    fault_injector: Option<Arc<dyn FragmentUploadFaultInjector>>,
    _phantom: std::marker::PhantomData<FP>,
}

impl<FP: FragmentPointer, U: FragmentUploader<FP>> FaultInjectingFragmentUploader<FP, U> {
    fn new(inner: U, fault_injector: Option<Arc<dyn FragmentUploadFaultInjector>>) -> Self {
        Self {
            inner,
            fault_injector,
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<FP: FragmentPointer, U: FragmentUploader<FP>> FragmentUploader<FP>
    for FaultInjectingFragmentUploader<FP, U>
{
    async fn upload_fragment(
        &self,
        pointer: &FP,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error> {
        let fragment_identifier = pointer.identifier();
        match self
            .fault_injector
            .as_ref()
            .and_then(|fault_injector| fault_injector.fault_for_upload())
        {
            Some(FragmentUploadFault::Delay(delay)) => {
                tracing::warn!(
                    fault_label = FRAGMENT_UPLOAD_FAULT_LABEL,
                    fragment_identifier = %fragment_identifier,
                    delay_seconds = delay.as_secs_f64(),
                    "injecting s3wal upload delay fault"
                );
                tokio::time::sleep(delay).await;
            }
            Some(FragmentUploadFault::Unavailable) => {
                tracing::warn!(
                    fault_label = FRAGMENT_UPLOAD_FAULT_LABEL,
                    fragment_identifier = %fragment_identifier,
                    "injecting s3wal upload unavailable fault"
                );
                return Err(Error::UploadUnavailable);
            }
            None => {}
        }
        self.inner
            .upload_fragment(pointer, messages, fragment_attributes, epoch_micros)
            .await
    }

    fn storage(&self) -> &Storage {
        self.inner.storage()
    }

    fn prefix(&self) -> &str {
        self.inner.prefix()
    }
}

/// A fragment publisher that is either the original factory publisher or a
/// fault-injecting `BatchManager` publisher built around a wrapped uploader.
///
/// This type is public because it is the associated publisher type returned by
/// `FaultInjectingFragmentManagerFactory`.
pub enum MaybeFaultInjectingFragmentPublisher<
    FP: FragmentPointer,
    P: FragmentPublisher<FragmentPointer = FP>,
    U: FragmentUploader<FP>,
> {
    Plain(P),
    FaultInjecting(Box<BatchManager<FP, FaultInjectingFragmentUploader<FP, U>>>),
}

#[async_trait::async_trait]
impl<FP, P, U> FragmentPublisher for MaybeFaultInjectingFragmentPublisher<FP, P, U>
where
    FP: FragmentPointer,
    P: FragmentPublisher<FragmentPointer = FP>,
    U: FragmentUploader<FP>,
{
    type FragmentPointer = FP;

    async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error> {
        match self {
            Self::Plain(publisher) => publisher.acquire_fragment_pin(reserved_bytes).await,
            Self::FaultInjecting(publisher) => publisher.acquire_fragment_pin(reserved_bytes).await,
        }
    }

    async fn push_work(&self, work: AppendWork, pin: Option<FragmentPin>) {
        match self {
            Self::Plain(publisher) => publisher.push_work(work, pin).await,
            Self::FaultInjecting(publisher) => publisher.push_work(work, pin).await,
        }
    }

    async fn take_work(
        &self,
        manifest_manager: &(dyn ManifestPublisher<Self::FragmentPointer> + Sync),
    ) -> Result<Option<(Self::FragmentPointer, Option<LogPosition>, Vec<AppendWork>)>, Error> {
        match self {
            Self::Plain(publisher) => publisher.take_work(manifest_manager).await,
            Self::FaultInjecting(publisher) => publisher.take_work(manifest_manager).await,
        }
    }

    async fn finish_write(&self) {
        match self {
            Self::Plain(publisher) => publisher.finish_write().await,
            Self::FaultInjecting(publisher) => publisher.finish_write().await,
        }
    }

    async fn wait_for_writable(&self) {
        match self {
            Self::Plain(publisher) => publisher.wait_for_writable().await,
            Self::FaultInjecting(publisher) => publisher.wait_for_writable().await,
        }
    }

    fn until_next_time(&self) -> Duration {
        match self {
            Self::Plain(publisher) => publisher.until_next_time(),
            Self::FaultInjecting(publisher) => publisher.until_next_time(),
        }
    }

    async fn upload_fragment(
        &self,
        pointer: &Self::FragmentPointer,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error> {
        match self {
            Self::Plain(publisher) => {
                publisher
                    .upload_fragment(pointer, messages, fragment_attributes, epoch_micros)
                    .await
            }
            Self::FaultInjecting(publisher) => {
                publisher
                    .upload_fragment(pointer, messages, fragment_attributes, epoch_micros)
                    .await
            }
        }
    }

    async fn read_json_file(&self, path: &str) -> Result<(Arc<Vec<u8>>, Option<ETag>), Error> {
        match self {
            Self::Plain(publisher) => publisher.read_json_file(path).await,
            Self::FaultInjecting(publisher) => publisher.read_json_file(path).await,
        }
    }

    fn storage(&self) -> &Storage {
        match self {
            Self::Plain(publisher) => publisher.storage(),
            Self::FaultInjecting(publisher) => publisher.storage(),
        }
    }

    fn prefix(&self) -> &str {
        match self {
            Self::Plain(publisher) => publisher.prefix(),
            Self::FaultInjecting(publisher) => publisher.prefix(),
        }
    }

    fn shutdown_prepare(&self) {
        match self {
            Self::Plain(publisher) => publisher.shutdown_prepare(),
            Self::FaultInjecting(publisher) => publisher.shutdown_prepare(),
        }
    }

    fn shutdown_finish(&self) {
        match self {
            Self::Plain(publisher) => publisher.shutdown_finish(),
            Self::FaultInjecting(publisher) => publisher.shutdown_finish(),
        }
    }

    async fn write_garbage(
        &self,
        options: &ThrottleOptions,
        existing: Option<&ETag>,
        garbage: &Garbage,
    ) -> Result<Option<ETag>, Error> {
        match self {
            Self::Plain(publisher) => publisher.write_garbage(options, existing, garbage).await,
            Self::FaultInjecting(publisher) => {
                publisher.write_garbage(options, existing, garbage).await
            }
        }
    }

    async fn reset_garbage(&self, options: &ThrottleOptions, e_tag: &ETag) -> Result<(), Error> {
        match self {
            Self::Plain(publisher) => publisher.reset_garbage(options, e_tag).await,
            Self::FaultInjecting(publisher) => publisher.reset_garbage(options, e_tag).await,
        }
    }
}

#[async_trait::async_trait]
impl<F> FragmentManagerFactory for FaultInjectingFragmentManagerFactory<F>
where
    F: FragmentManagerFactory + Send + Sync,
{
    type FragmentPointer = <F as FragmentManagerFactory>::FragmentPointer;
    type Publisher = MaybeFaultInjectingFragmentPublisher<
        Self::FragmentPointer,
        <F as FragmentManagerFactory>::Publisher,
        <F as FragmentManagerFactory>::Uploader,
    >;
    type Consumer = <F as FragmentManagerFactory>::Consumer;
    type Uploader = FaultInjectingFragmentUploader<
        Self::FragmentPointer,
        <F as FragmentManagerFactory>::Uploader,
    >;

    async fn make_publisher(&self) -> Result<Self::Publisher, Error> {
        if let Some(fault_injector) = self.fault_injector.as_ref() {
            let fragment_uploader = self.inner.make_fragment_uploader().await?;
            let fragment_uploader = FaultInjectingFragmentUploader::new(
                fragment_uploader,
                Some(Arc::clone(fault_injector)),
            );
            let publisher = BatchManager::new(self.inner.write_options(), fragment_uploader)
                .ok_or_else(|| Error::internal(file!(), line!()))?;
            Ok(MaybeFaultInjectingFragmentPublisher::FaultInjecting(
                Box::new(publisher),
            ))
        } else {
            Ok(MaybeFaultInjectingFragmentPublisher::Plain(
                FragmentManagerFactory::make_publisher(&self.inner).await?,
            ))
        }
    }

    async fn make_consumer(&self) -> Result<Self::Consumer, Error> {
        FragmentManagerFactory::make_consumer(&self.inner).await
    }

    async fn make_fragment_uploader(&self) -> Result<Self::Uploader, Error> {
        let uploader = self.inner.make_fragment_uploader().await?;
        Ok(FaultInjectingFragmentUploader::new(
            uploader,
            self.fault_injector.as_ref().map(Arc::clone),
        ))
    }

    fn write_options(&self) -> LogWriterOptions {
        self.inner.write_options()
    }
}
