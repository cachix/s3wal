use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::storage::{ETag, PutMode, PutOptions, Storage, StorageError};
use object_store::Attributes;
use setsum::Setsum;

use crate::interfaces::{
    AppendWork, FragmentPointer, FragmentPublisher, ManifestPublisher, UploadResult,
};
use crate::{Error, FragmentIdentifier, Garbage, LogPosition, LogWriterOptions, ThrottleOptions};

use super::FragmentUploader;

/////////////////////////////////////////// ManagerState ///////////////////////////////////////////

/// After publishing, allow the producers we just served to rejoin the queue.
/// The deadline is set once, so a partially filled batch cannot keep extending it.
#[derive(Debug)]
struct BatchWindow {
    target: usize,
    deadline: Instant,
}

impl BatchWindow {
    fn after_write(start: Instant, now: Instant, target: usize) -> Option<Self> {
        if target <= 1 {
            return None;
        }
        // Spend at most 1/16 of the last write time waiting for returning
        // producers. A slow store must not turn this into a long idle wait.
        let delay = ((now - start) / 16).min(Duration::from_millis(1));
        Some(Self {
            target,
            deadline: now + delay,
        })
    }
}

// Include spare Vec capacity so tiny slices of large allocations and
// empty records cannot accumulate indefinitely behind a slow upload.
const QUEUE_LIMIT: usize = 8192;
const QUEUE_BYTES: usize = 64 * 1024 * 1024;

fn retained_bytes(work: &AppendWork) -> usize {
    let vectors = work
        .messages
        .capacity()
        .saturating_mul(std::mem::size_of::<Vec<u8>>());
    let data = work
        .messages
        .iter()
        .map(Vec::capacity)
        .fold(vectors, usize::saturating_add);
    work.options
        .iter()
        .flat_map(|o| &o.admission_metadata)
        .fold(data, |sum, m| sum.saturating_add(m.len()))
}

/// ManagerState captures the state necessary to batch manifests.
#[derive(Debug)]
#[allow(clippy::type_complexity)]
struct ManagerState {
    backoff: bool,
    next_write: Instant,
    write_started: Instant,
    published_in_burst: usize,
    in_flight_appends: usize,
    window: Option<BatchWindow>,
    pin_generation: u64,
    fragment_pins: usize,
    pinned_start: Option<LogPosition>,
    pinned_bytes: usize,
    queued_bytes: usize,
    enqueued: Vec<AppendWork>,
    admission_metadata: Vec<Vec<Arc<[u8]>>>,
    tearing_down: bool,
}

impl ManagerState {
    /// Set the next_write instant based upon the current time and throttle options.  We wait at
    /// least the 1/\lambda to accommodate throughput, and at least the batch interval.
    fn set_next_write(&mut self, options: &ThrottleOptions) {
        let offset = std::cmp::max(
            Duration::from_micros(1_000_000 / options.throughput as u64),
            Duration::from_micros(options.batch_interval_us as u64),
        );
        self.write_started = Instant::now();
        self.next_write = self.write_started + offset;
    }

    fn ready_at(&self) -> Instant {
        if let Some(window) = &self.window {
            if !self.enqueued.is_empty() && self.enqueued.len() < window.target {
                return self.next_write.max(window.deadline);
            }
        }
        self.next_write
    }

    fn finish_write(&mut self, options: &LogWriterOptions) {
        let completed = std::mem::take(&mut self.in_flight_appends);
        if options.profile == crate::Profile::Throughput && !self.backoff {
            // Count append calls, not records. A single append_many has one producer.
            self.window = BatchWindow::after_write(
                self.write_started,
                Instant::now(),
                completed + self.enqueued.len(),
            );
        }
        let burst = options.burst_size();
        if burst == 0 {
            return;
        }
        self.published_in_burst += 1;
        if self.published_in_burst == burst {
            self.published_in_burst = 0;
            self.yield_to_peers(Instant::now());
        }
    }

    fn yield_to_peers(&mut self, now: Instant) {
        // The last upload and publication approximate the time another
        // writer needs to load the manifest and probe the next slot. Bound
        // the effect of a slow request and preserve stricter pacing.
        let delay = (now - self.write_started).min(Duration::from_millis(250));
        self.next_write = self.next_write.max(now + delay);
    }

    fn occupied_bytes(&self) -> usize {
        self.enqueued
            .iter()
            .map(AppendWork::byte_count)
            .sum::<usize>()
            .saturating_add(self.pinned_bytes)
    }

    fn can_reserve(&self, byte_count: usize, batch_size_bytes: usize) -> bool {
        // Only a lone request can exceed the target. An empty record or
        // a zero-byte pin still needs a place in this fragment.
        (self.enqueued.is_empty() && self.fragment_pins == 0)
            || self.occupied_bytes().saturating_add(byte_count) < batch_size_bytes
    }
}

//////////////////////////////////////// BatchCoordination ////////////////////////////////////////

#[derive(Debug)]
struct BatchCoordination {
    state: Mutex<ManagerState>,
    // Only the flusher may consume the retained notify_one permit.
    writable: tokio::sync::Notify,
    capacity_changed: tokio::sync::Notify,
}

/////////////////////////////////////////// FragmentPin ///////////////////////////////////////////

/// Keeps the next fragment open while an append is prepared.
///
/// Pins are generation-scoped.  Work submitted with a pin joins the fragment generation that was
/// open when the pin was acquired.  Dropping a pin without submitting work releases it, allowing
/// validation failures and cancelled requests to make progress without an explicit cleanup call.
#[must_use = "dropping the pin allows its fragment generation to publish"]
pub struct FragmentPin {
    pub(crate) admission: Option<(crate::writer::Permit, u64)>,
    coordination: Option<Arc<BatchCoordination>>,
    generation: u64,
    reserved_bytes: usize,
}

impl FragmentPin {
    pub(crate) fn bind_start(&self, start: LogPosition) -> Result<(), Error> {
        let coordination = self
            .coordination
            .as_ref()
            .ok_or(Error::LogContentionRetry)?;
        let mut state = coordination.state.lock().unwrap();
        if state.tearing_down {
            return Err(Error::LogContentionRetry);
        }
        // A pin can join only a queue that fits in one fragment at this start.
        if state.pinned_start.is_some_and(|s| s != start)
            || state
                .enqueued
                .iter()
                .filter_map(AppendWork::required_fragment_start)
                .any(|s| s != start)
        {
            return Err(Error::Backoff);
        }
        state.pinned_start = Some(start);
        Ok(())
    }

    fn belongs_to(&self, coordination: &Arc<BatchCoordination>) -> bool {
        self.coordination
            .as_ref()
            .is_some_and(|pinned| Arc::ptr_eq(pinned, coordination))
    }

    pub(crate) fn reserves(&self, byte_count: usize) -> bool {
        byte_count <= self.reserved_bytes
    }

    fn consume(
        mut self,
        coordination: &Arc<BatchCoordination>,
        state: &mut ManagerState,
    ) -> Result<(), Error> {
        let Some(pinned) = self.coordination.take() else {
            tracing::error!("consuming an already released s3wal fragment pin");
            return Err(Error::LogContentionRetry);
        };
        if !Arc::ptr_eq(&pinned, coordination) {
            // Belongs to another publisher; reattach so Drop releases the reservation against
            // the owning coordination rather than leaking it.
            self.coordination = Some(pinned);
            return Err(Error::LogContentionRetry);
        }
        if self.generation != state.pin_generation {
            // Unreachable while take_work refuses to publish with pins outstanding, but release
            // regardless: a leaked reservation wedges the publisher.
            tracing::error!(
                pin_generation = self.generation,
                current_generation = state.pin_generation,
                "consuming stale s3wal fragment pin"
            );
            release_pin_from_state(state, self.reserved_bytes);
            return Err(Error::LogContentionRetry);
        }
        release_pin_from_state(state, self.reserved_bytes);
        Ok(())
    }
}

impl std::fmt::Debug for FragmentPin {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("FragmentPin")
            .field("generation", &self.generation)
            .field("reserved_bytes", &self.reserved_bytes)
            .field("released", &self.coordination.is_none())
            .finish()
    }
}

impl Drop for FragmentPin {
    fn drop(&mut self) {
        let Some(coordination) = self.coordination.take() else {
            return;
        };
        let mut state = coordination.state.lock().unwrap();
        if self.generation != state.pin_generation || state.fragment_pins == 0 {
            // Unreachable while take_work refuses to publish with pins outstanding, but release
            // regardless: a leaked reservation wedges the publisher.
            tracing::error!(
                pin_generation = self.generation,
                current_generation = state.pin_generation,
                fragment_pins = state.fragment_pins,
                "dropping stale s3wal fragment pin"
            );
        }
        release_pin_from_state(&mut state, self.reserved_bytes);
        drop(state);
        coordination.capacity_changed.notify_waiters();
        coordination.writable.notify_one();
    }
}

fn release_pin_from_state(state: &mut ManagerState, reserved_bytes: usize) {
    // Saturating so that a stale release on the defensive paths above cannot corrupt the counts.
    state.fragment_pins = state.fragment_pins.saturating_sub(1);
    if state.fragment_pins == 0 {
        state.pinned_start = None;
    }
    state.pinned_bytes = state.pinned_bytes.saturating_sub(reserved_bytes);
}

fn count_compatible_required_fragment_starts(
    selected: &[AppendWork],
) -> (usize, Option<LogPosition>) {
    let mut required_fragment_start: Option<LogPosition> = None;
    for (index, work) in selected.iter().enumerate() {
        let Some(next_required_fragment_start) = work.required_fragment_start() else {
            continue;
        };
        if let Some(current_required_fragment_start) = required_fragment_start {
            if current_required_fragment_start != next_required_fragment_start {
                tracing::info!(
                    required_fragment_start = ?current_required_fragment_start,
                    ?next_required_fragment_start,
                    selected_work_count = selected.len(),
                    compatible_work_count = index,
                    "splitting s3wal batch on incompatible required_fragment_start"
                );
                return (index, Some(current_required_fragment_start));
            }
        } else {
            required_fragment_start = Some(next_required_fragment_start);
        }
    }
    (selected.len(), required_fragment_start)
}

fn take_selected_work(state: &mut ManagerState, split_off: usize) -> Vec<AppendWork> {
    let mut work = std::mem::take(&mut state.enqueued);
    state.enqueued = work.split_off(split_off);
    for selected in &work {
        state.queued_bytes = state.queued_bytes.saturating_sub(retained_bytes(selected));
    }
    let mut admission_metadata = std::mem::take(&mut state.admission_metadata);
    state.admission_metadata = admission_metadata.split_off(split_off);
    debug_assert_eq!(work.len(), admission_metadata.len());
    debug_assert_eq!(state.enqueued.len(), state.admission_metadata.len());
    work
}

fn refresh_backoff_after_split(state: &mut ManagerState, options: &LogWriterOptions) -> bool {
    if !state.enqueued.is_empty() {
        state.backoff = state
            .enqueued
            .iter()
            .map(AppendWork::byte_count)
            .sum::<usize>()
            >= options.throttle_fragment.batch_size_bytes;
        true
    } else {
        state.backoff = false;
        false
    }
}

fn reject_selected_work(work: Vec<AppendWork>, err: Error) {
    for work in work {
        let _ = work.tx.send(Err(err.clone()));
    }
}

impl Drop for ManagerState {
    fn drop(&mut self) {
        for work in std::mem::take(&mut self.enqueued).into_iter() {
            let _ = work.tx.send(Err(Error::LogContentionRetry));
        }
        self.admission_metadata.clear();
    }
}

/////////////////////////////////////////// BatchManager ///////////////////////////////////////////

pub struct BatchManager<FP: FragmentPointer, U: FragmentUploader<FP>> {
    options: LogWriterOptions,
    fragment_uploader: U,
    _fp_phantom: std::marker::PhantomData<FP>,
    coordination: Arc<BatchCoordination>,
}

impl<FP: FragmentPointer, U: FragmentUploader<FP>> BatchManager<FP, U> {
    pub fn new(options: LogWriterOptions, fragment_uploader: U) -> Option<Self> {
        let next_write = Instant::now();
        Some(Self {
            fragment_uploader,
            _fp_phantom: std::marker::PhantomData,
            options,
            coordination: Arc::new(BatchCoordination {
                state: Mutex::new(ManagerState {
                    backoff: false,
                    next_write,
                    write_started: next_write,
                    published_in_burst: 0,
                    in_flight_appends: 0,
                    window: None,
                    pin_generation: 0,
                    fragment_pins: 0,
                    pinned_start: None,
                    pinned_bytes: 0,
                    queued_bytes: 0,
                    enqueued: Vec::new(),
                    admission_metadata: Vec::new(),
                    tearing_down: false,
                }),
                writable: tokio::sync::Notify::new(),
                capacity_changed: tokio::sync::Notify::new(),
            }),
        })
    }

    pub fn count_waiters(&self) -> usize {
        let state = self.coordination.state.lock().unwrap();
        state.enqueued.len()
    }

    pub fn debug_dump(&self) -> String {
        let mut output = "[batch manager]\n".to_string();
        let state = self.coordination.state.lock().unwrap();
        output += &format!("backoff: {:?}\n", state.backoff);
        output += &format!("next_write: {:?}\n", state.next_write);
        output += &format!(
            "writers_active: {:?}\n",
            usize::from(state.in_flight_appends > 0)
        );
        output += &format!("fragment_pins: {:?}\n", state.fragment_pins);
        output += &format!("pinned_bytes: {:?}\n", state.pinned_bytes);
        output += &format!("enqueued: {}\n", state.enqueued.len());
        output
    }
}

impl<FP: FragmentPointer, U: FragmentUploader<FP>> std::fmt::Debug for BatchManager<FP, U> {
    fn fmt(&self, fmt: &mut std::fmt::Formatter) -> std::fmt::Result {
        fmt.debug_struct("BatchManager")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl<FP: FragmentPointer, U: FragmentUploader<FP>> FragmentPublisher for BatchManager<FP, U> {
    type FragmentPointer = FP;

    async fn acquire_fragment_pin(&self, reserved_bytes: usize) -> Result<FragmentPin, Error> {
        loop {
            let notified = self.coordination.capacity_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                // SAFETY(rescrv): Mutex poisoning.
                let mut state = self.coordination.state.lock().unwrap();
                if state.tearing_down {
                    return Err(Error::LogContentionRetry);
                }
                // Wait for the active writer to finish and for the reservation to fit in the
                // open generation rather than failing fast; capacity frees up as fragments
                // publish and pins resolve.  The backoff flag need not be checked: backoff
                // implies occupied_bytes >= batch_size_bytes, which fails can_reserve anyway.
                if state.in_flight_appends == 0
                    && state.can_reserve(
                        reserved_bytes,
                        self.options.throttle_fragment.batch_size_bytes,
                    )
                {
                    state.fragment_pins += 1;
                    state.pinned_bytes = state.pinned_bytes.saturating_add(reserved_bytes);
                    return Ok(FragmentPin {
                        admission: None,
                        coordination: Some(Arc::clone(&self.coordination)),
                        generation: state.pin_generation,
                        reserved_bytes,
                    });
                }
            }
            notified.await;
        }
    }

    /// Enqueue work to be published.
    async fn push_work(&self, mut work: AppendWork, pin: Option<FragmentPin>) {
        let bytes = retained_bytes(&work);
        let is_pinned = pin.is_some();
        if pin.as_ref().is_some_and(|pin| {
            !pin.belongs_to(&self.coordination) || !pin.reserves(work.byte_count())
        }) {
            let _ = work.tx.send(Err(Error::LogContentionRetry));
            return;
        }

        // SAFETY(rescrv): Mutex poisoning.
        let mut state = self.coordination.state.lock().unwrap();
        // Consuming the final pin clears the constraint for future admissions.
        // Carry it on each pinned request through assignment, even after release.
        let pinned_start = state.pinned_start;
        if let Some(pin) = pin {
            let consumed = pin.consume(&self.coordination, &mut state);
            // The reservation may be larger than the submitted work, or the
            // work may fail admission while other pins are still held.
            self.coordination.capacity_changed.notify_waiters();
            if let Err(err) = consumed {
                let _ = work.tx.send(Err(err));
                self.coordination.writable.notify_one();
                return;
            }
        }
        let conflicting_start = pinned_start
            .zip(work.required_fragment_start())
            .is_some_and(|(start, required)| start != required);
        if state.tearing_down {
            let _ = work.tx.send(Err(Error::LogContentionRetry));
            self.coordination.writable.notify_one();
        } else if state.backoff
            || conflicting_start
            // Preserve reservations and let a single oversized append
            // make progress when the queue drains.
            || (!is_pinned && !state.enqueued.is_empty()
                && (state.enqueued.len() >= QUEUE_LIMIT || state.queued_bytes.saturating_add(bytes) > QUEUE_BYTES))
            || (!is_pinned
                && state.fragment_pins > 0
                && !state.can_reserve(
                    work.byte_count(),
                    self.options.throttle_fragment.batch_size_bytes,
                ))
        {
            crate::metrics::event("backpressure");
            let _ = work.tx.send(Err(Error::Backoff));
            self.coordination.writable.notify_one();
        } else {
            if let (true, Some(start)) = (is_pinned, pinned_start) {
                work.options.get_or_insert_default().required_fragment_start = Some(start);
            }
            if let Some(admission_predicate) = work
                .options
                .as_ref()
                .and_then(|options| options.admission_predicate.as_ref())
            {
                if !admission_predicate(&state.admission_metadata) {
                    let _ = work.tx.send(Err(Error::AdmissionRejected));
                    self.coordination.writable.notify_one();
                    return;
                }
            }
            state.admission_metadata.push(work.admission_metadata());
            state.queued_bytes = state.queued_bytes.saturating_add(bytes);
            state.enqueued.push(work);
            crate::metrics::queue("ordinary", state.enqueued.len());
            // Throughput callers yield before trying to claim the batch.
            // Retain a wakeup even if the submitting future is cancelled.
            if self.options.profile == crate::Profile::Throughput {
                self.coordination.writable.notify_one();
            }
        }
    }

    /// Take enqueued work to be published.
    async fn take_work(
        &self,
        manifest_manager: &(dyn ManifestPublisher<Self::FragmentPointer> + Sync),
    ) -> Result<Option<(Self::FragmentPointer, Option<LogPosition>, Vec<AppendWork>)>, Error> {
        // SAFETY(rescrv): Mutex poisoning.
        let mut state = self.coordination.state.lock().unwrap();

        // We're shutting down.  Throw the work away.
        if state.tearing_down {
            state.enqueued.clear();
            state.queued_bytes = 0;
            state.admission_metadata.clear();
            self.coordination.writable.notify_one();
            return Ok(None);
        }

        // If there is no work, there is no notify.
        if state.enqueued.is_empty() {
            // No work, no notify.
            return Ok(None);
        }
        debug_assert_eq!(state.enqueued.len(), state.admission_metadata.len());
        if state.fragment_pins > 0 || state.in_flight_appends > 0 {
            return Ok(None);
        }
        // Even a queue large enough to split must wake the flusher again
        // after the throttle interval if no active write will wake it.
        if state.ready_at() > Instant::now() {
            self.coordination.writable.notify_one();
            return Ok(None);
        }

        // Consume this window even if the selected condition is rejected.
        state.window = None;
        let mut split_off = 0usize;
        let mut acc_count = 0usize;
        let mut acc_bytes = 0usize;
        for work in state.enqueued.iter() {
            let cur_count = work.record_count();
            let cur_bytes = work.byte_count();
            if split_off > 0
                && acc_bytes + cur_bytes >= self.options.throttle_fragment.batch_size_bytes
            {
                break;
            }
            acc_count += cur_count;
            acc_bytes += cur_bytes;
            split_off += 1;
        }
        let (compatible_split_off, required_fragment_start) =
            count_compatible_required_fragment_starts(&state.enqueued[..split_off]);
        if compatible_split_off < split_off {
            split_off = compatible_split_off;
            acc_count = state.enqueued[..split_off]
                .iter()
                .map(AppendWork::record_count)
                .sum();
        }
        let pointer = match manifest_manager.assign_timestamp_if(acc_count, required_fragment_start)
        {
            Ok(pointer) => pointer,
            Err(error) => {
                // The flusher can select work on behalf of other callers.
                // Complete their channels even when assignment fails.
                let rejected = take_selected_work(&mut state, split_off);
                refresh_backoff_after_split(&mut state, &self.options);
                self.coordination.capacity_changed.notify_waiters();
                self.coordination.writable.notify_one();
                reject_selected_work(rejected, error);
                return Ok(None);
            }
        };
        state.in_flight_appends = split_off;
        state.set_next_write(&self.options.throttle_fragment);
        state.pin_generation = state.pin_generation.wrapping_add(1);
        let work = take_selected_work(&mut state, split_off);
        if refresh_backoff_after_split(&mut state, &self.options) {
            self.coordination.writable.notify_one();
        }
        Ok(Some((pointer, required_fragment_start, work)))
    }

    /// Finish the previous call to take_work.
    async fn finish_write(&self) {
        self.coordination
            .state
            .lock()
            .unwrap()
            .finish_write(&self.options);
        self.coordination.capacity_changed.notify_waiters();
        self.coordination.writable.notify_one();
    }

    /// Wait until take_work might have work.
    async fn wait_for_writable(&self) {
        self.coordination.writable.notified().await;
    }

    /// How long to sleep until take work might have work.
    fn until_next_time(&self) -> Duration {
        // SAFETY(rescrv): Mutex poisoning.
        let state = self.coordination.state.lock().unwrap();
        state.ready_at().saturating_duration_since(Instant::now())
    }

    /// upload a fragment
    async fn upload_fragment(
        &self,
        pointer: &Self::FragmentPointer,
        messages: Vec<Vec<u8>>,
        fragment_attributes: Option<Attributes>,
        epoch_micros: u64,
    ) -> Result<UploadResult, Error> {
        self.fragment_uploader
            .upload_fragment(pointer, messages, fragment_attributes, epoch_micros)
            .await
    }

    async fn read_json_file(&self, path: &str) -> Result<(Arc<Vec<u8>>, Option<ETag>), Error> {
        let path = crate::fragment_path(self.prefix(), path);
        Ok(self
            .storage()
            .get_with_e_tag(&path)
            .await
            .map_err(Arc::new)?)
    }

    fn storage(&self) -> &Storage {
        self.fragment_uploader.storage()
    }

    fn prefix(&self) -> &str {
        self.fragment_uploader.prefix()
    }

    /// Start shutting down.  The shutdown is split for historical and unprincipled reasons.
    fn shutdown_prepare(&self) {
        let enqueued = {
            let mut state = self.coordination.state.lock().unwrap();
            state.tearing_down = true;
            state.admission_metadata.clear();
            state.queued_bytes = 0;
            std::mem::take(&mut state.enqueued)
        };
        for work in enqueued {
            let _ = work.tx.send(Err(Error::LogContentionRetry));
        }
    }

    /// Finish shutting down.
    fn shutdown_finish(&self) {
        self.coordination.capacity_changed.notify_waiters();
        self.coordination.writable.notify_one();
    }

    async fn write_garbage(
        &self,
        options: &crate::ThrottleOptions,
        existing: Option<&ETag>,
        garbage: &crate::Garbage,
    ) -> Result<Option<ETag>, Error> {
        let exp_backoff = crate::backoff::ExponentialBackoff::new(
            options.throughput as f64,
            options.headroom as f64,
        );
        let mut retry_count = 0;
        loop {
            let path = Garbage::path(self.prefix());
            let payload = serde_json::to_string(garbage)
                .map_err(|e| {
                    Error::CorruptManifest(format!("could not encode JSON garbage: {e:?}"))
                })?
                .into_bytes();
            let put_options = PutOptions::from(existing.map_or(PutMode::Create, ETag::update));
            match self.storage().put_bytes(&path, payload, put_options).await {
                Ok(e_tag) => return Ok(e_tag),
                Err(StorageError::AlreadyExists { path: _, source: _ }) => {
                    return Err(Error::LogContentionFailure);
                }
                Err(StorageError::Precondition { path: _, source: _ }) => {
                    return Err(Error::LogContentionFailure);
                }
                Err(StorageError::NotFound { path: _, source: _ }) => {
                    // NotFound means another process deleted gc/GARBAGE between our
                    // load (which obtained the ETag) and this conditional put.  Treat
                    // it as contention so callers retry with a fresh load.
                    return Err(Error::LogContentionFailure);
                }
                Err(e) => {
                    tracing::error!("error uploading garbage: {e:?}");
                    let backoff = exp_backoff.next();
                    if backoff > std::time::Duration::from_secs(60) || retry_count >= 3 {
                        return Err(Arc::new(e).into());
                    }
                    tokio::time::sleep(backoff).await;
                }
            }
            retry_count += 1;
        }
    }

    async fn reset_garbage(
        &self,
        options: &crate::ThrottleOptions,
        e_tag: &ETag,
    ) -> Result<(), Error> {
        let empty = crate::Garbage::empty();
        match self.write_garbage(options, Some(e_tag), &empty).await {
            Ok(_) => Ok(()),
            Err(Error::LogContentionFailure) => {
                // The GARBAGE file was modified or deleted by another process between
                // our load and this reset.  Either the file was deleted (nothing to
                // reset) or overwritten with new content from a concurrent GC cycle
                // (the new content will be processed in a future cycle).  Both cases
                // are safe to treat as success.
                tracing::info!("garbage reset skipped: file was concurrently modified or deleted");
                Ok(())
            }
            Err(err) => {
                tracing::error!(error =% err, "could not write garbage");
                Err(err)
            }
        }
    }
}

#[tracing::instrument(skip(storage, messages))]
pub async fn upload_fragment(
    storage: &Storage,
    prefix: &str,
    fragment_identifier: FragmentIdentifier,
    log_position: LogPosition,
    messages: Vec<Vec<u8>>,
    fragment_attributes: Option<Attributes>,
    epoch_micros: u64,
) -> Result<(String, Setsum, usize), Error> {
    // Upload the log.
    let unprefixed_path = crate::unprefixed_fragment_path(fragment_identifier);
    let path = format!("{prefix}/{unprefixed_path}");
    crate::storage::validate_prefix(prefix)?;
    let (buffer, setsum) = crate::fragment::encode(log_position, &messages, epoch_micros)?;
    let size = buffer.len();
    match storage
        .create_fragment(
            &path,
            buffer,
            fragment_attributes,
            crate::storage::FragmentConflict::VerifyUpload,
        )
        .await
    {
        Err(Error::LogContentionRetry) => {
            // A stale PUT can recreate a deleted key after our original upload
            // was published and collected. Only a fresh manifest read *after*
            // seeing different bytes can rule out retirement of this slot.
            let (manifest, _) = super::s3::manifest_load(&Default::default(), storage, prefix)
                .await
                .map_err(|_| Error::LogContentionFailure)?
                .ok_or(Error::LogContentionFailure)?;
            if manifest
                .initial_seq_no
                .is_some_and(|first| fragment_identifier < first)
                || log_position < manifest.oldest_timestamp()
            {
                return Err(Error::LogContentionFailure);
            }
            return Err(Error::LogContentionRetry);
        }
        other => other?,
    }
    Ok((unprefixed_path, setsum, size))
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::interfaces::s3::manifest_manager::ManifestManager;
    use crate::interfaces::s3::S3FragmentUploader;
    use crate::{
        AppendOptions, FragmentSeqNo, LogWriterOptions, Manifest, ManifestAndWitness,
        ManifestWitness, Snapshot, SnapshotOptions, SnapshotPointer, ThrottleOptions,
    };

    struct NoopUploader;

    #[async_trait::async_trait]
    impl FragmentUploader<(FragmentSeqNo, LogPosition)> for NoopUploader {
        async fn upload_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _messages: Vec<Vec<u8>>,
            _fragment_attributes: Option<Attributes>,
            _epoch_micros: u64,
        ) -> Result<UploadResult, Error> {
            unreachable!("upload_fragment is not used in admission tests")
        }

        fn storage(&self) -> &Storage {
            unreachable!("storage is not used in admission tests")
        }

        fn prefix(&self) -> &str {
            unreachable!("prefix is not used in admission tests")
        }
    }

    fn admission_batch_manager() -> BatchManager<(FragmentSeqNo, LogPosition), NoopUploader> {
        BatchManager::new(LogWriterOptions::default(), NoopUploader).unwrap()
    }

    fn admission_metadata(metadata: &[&str]) -> Vec<Arc<[u8]>> {
        metadata
            .iter()
            .map(|metadata| Arc::<[u8]>::from(metadata.as_bytes()))
            .collect()
    }

    fn append_options(metadata: &[&str]) -> AppendOptions {
        AppendOptions::new(admission_metadata(metadata))
    }

    struct NoopS3Uploader;

    #[async_trait::async_trait]
    impl FragmentUploader<(FragmentSeqNo, LogPosition)> for NoopS3Uploader {
        async fn upload_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _messages: Vec<Vec<u8>>,
            _fragment_attributes: Option<Attributes>,
            _epoch_micros: u64,
        ) -> Result<UploadResult, Error> {
            unreachable!("upload_fragment is not used in required-start selection tests")
        }

        fn storage(&self) -> &Storage {
            unreachable!("storage is not used in required-start selection tests")
        }

        fn prefix(&self) -> &str {
            unreachable!("prefix is not used in required-start selection tests")
        }
    }

    fn s3_batch_manager() -> BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader> {
        BatchManager::new(LogWriterOptions::default(), NoopS3Uploader).unwrap()
    }

    fn immediate_s3_batch_manager() -> BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader> {
        let options = LogWriterOptions {
            throttle_fragment: ThrottleOptions {
                throughput: 2_000_000,
                batch_interval_us: 0,
                ..ThrottleOptions::default()
            },
            ..LogWriterOptions::default()
        };
        BatchManager::new(options, NoopS3Uploader).unwrap()
    }

    async fn enqueue(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopUploader>,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> tokio::sync::oneshot::Receiver<Result<LogPosition, Error>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        batch_manager
            .push_work(
                AppendWork::new(vec![message], options, tx, tracing::Span::current()),
                None,
            )
            .await;
        rx
    }

    async fn enqueue_s3(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        message: Vec<u8>,
        options: Option<AppendOptions>,
    ) -> tokio::sync::oneshot::Receiver<Result<LogPosition, Error>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        batch_manager
            .push_work(
                AppendWork::new(vec![message], options, tx, tracing::Span::current()),
                None,
            )
            .await;
        rx
    }

    async fn enqueue_s3_pinned(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        message: &str,
        required_fragment_start: u64,
        pin: FragmentPin,
    ) -> tokio::sync::oneshot::Receiver<Result<LogPosition, Error>> {
        let options = append_options(&[message])
            .with_required_fragment_start(LogPosition::from_offset(required_fragment_start));
        enqueue_s3_pinned_with_options(batch_manager, message, options, pin).await
    }

    async fn enqueue_s3_pinned_with_options(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        message: &str,
        options: AppendOptions,
        pin: FragmentPin,
    ) -> tokio::sync::oneshot::Receiver<Result<LogPosition, Error>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        batch_manager
            .push_work(
                AppendWork::new(
                    vec![Vec::from(message)],
                    Some(options),
                    tx,
                    tracing::Span::current(),
                ),
                Some(pin),
            )
            .await;
        rx
    }

    async fn enqueue_s3_with_required_start(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        message: &str,
        required_fragment_start: Option<u64>,
    ) -> tokio::sync::oneshot::Receiver<Result<LogPosition, Error>> {
        let options = required_fragment_start.map(|offset| {
            append_options(&[message])
                .with_required_fragment_start(LogPosition::from_offset(offset))
        });
        enqueue_s3(batch_manager, Vec::from(message), options).await
    }

    async fn take_s3_work(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        assigned_fragment_start: u64,
    ) -> (
        (FragmentSeqNo, LogPosition),
        Option<LogPosition>,
        Vec<AppendWork>,
    ) {
        batch_manager
            .take_work(&FixedS3ManifestPublisher {
                assigned_fragment_start: LogPosition::from_offset(assigned_fragment_start),
            })
            .await
            .expect("required-start selection should not fail take_work")
            .expect("compatible prefix should be selected")
    }

    fn assert_s3_work(
        selected: (
            (FragmentSeqNo, LogPosition),
            Option<LogPosition>,
            Vec<AppendWork>,
        ),
        assigned_fragment_start: u64,
        required_fragment_start: Option<u64>,
        messages: &[&str],
    ) -> Vec<AppendWork> {
        let ((seq_no, log_position), selected_required_fragment_start, work) = selected;
        assert_eq!(FragmentSeqNo::BEGIN, seq_no);
        assert_eq!(
            LogPosition::from_offset(assigned_fragment_start),
            log_position
        );
        assert_eq!(
            required_fragment_start.map(LogPosition::from_offset),
            selected_required_fragment_start
        );
        assert_eq!(messages.len(), work.len());
        let selected_messages: Vec<Vec<Vec<u8>>> =
            work.iter().map(|work| work.messages.clone()).collect();
        let expected_messages: Vec<Vec<Vec<u8>>> = messages
            .iter()
            .map(|message| vec![Vec::from(*message)])
            .collect();
        assert_eq!(expected_messages, selected_messages);
        work
    }

    async fn commit_s3_work(
        batch_manager: &BatchManager<(FragmentSeqNo, LogPosition), NoopS3Uploader>,
        mut log_position: LogPosition,
        work: Vec<AppendWork>,
    ) {
        for work in work {
            let record_count = work.record_count();
            assert!(work.tx.send(Ok(log_position)).is_ok());
            log_position += record_count;
        }
        batch_manager.finish_write().await;
    }

    async fn expect_committed(
        rx: tokio::sync::oneshot::Receiver<Result<LogPosition, Error>>,
        log_position: u64,
    ) {
        assert_eq!(
            LogPosition::from_offset(log_position),
            rx.await
                .expect("append should receive a result")
                .expect("append should commit")
        );
    }

    struct FixedS3ManifestPublisher {
        assigned_fragment_start: LogPosition,
    }

    #[async_trait::async_trait]
    impl ManifestPublisher<(FragmentSeqNo, LogPosition)> for FixedS3ManifestPublisher {
        async fn recover(&mut self) -> Result<(), Error> {
            unreachable!("recover is not used in required-start selection tests")
        }

        async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
            unreachable!("manifest_and_witness is not used in required-start selection tests")
        }

        fn assign_timestamp(&self, _record_count: usize) -> Option<(FragmentSeqNo, LogPosition)> {
            Some((FragmentSeqNo::BEGIN, self.assigned_fragment_start))
        }

        async fn publish_fragment(
            &self,
            _pointer: &(FragmentSeqNo, LogPosition),
            _path: &str,
            _messages_len: u64,
            _num_bytes: u64,
            _setsum: Setsum,
            _required_fragment_start: Option<LogPosition>,
        ) -> Result<LogPosition, Error> {
            unreachable!("publish_fragment is not used in required-start selection tests")
        }

        async fn garbage_applies_cleanly(&self, _garbage: &Garbage) -> Result<bool, Error> {
            unreachable!("garbage_applies_cleanly is not used in required-start selection tests")
        }

        async fn apply_garbage(&self, _garbage: Garbage) -> Result<(), Error> {
            unreachable!("apply_garbage is not used in required-start selection tests")
        }

        async fn compute_garbage(
            &self,
            _options: &crate::GarbageCollectionOptions,
            _first_to_keep: LogPosition,
        ) -> Result<Option<Garbage>, Error> {
            unreachable!("compute_garbage is not used in required-start selection tests")
        }

        async fn snapshot_load(
            &self,
            _pointer: &SnapshotPointer,
        ) -> Result<Option<Snapshot>, Error> {
            unreachable!("snapshot_load is not used in required-start selection tests")
        }

        async fn snapshot_install(&self, _snapshot: &Snapshot) -> Result<SnapshotPointer, Error> {
            unreachable!("snapshot_install is not used in required-start selection tests")
        }

        async fn manifest_head(&self, _witness: &ManifestWitness) -> Result<bool, Error> {
            unreachable!("manifest_head is not used in required-start selection tests")
        }

        async fn manifest_load(&self) -> Result<Option<(Manifest, ManifestWitness)>, Error> {
            unreachable!("manifest_load is not used in required-start selection tests")
        }

        fn shutdown(&self) {}

        async fn destroy(&self) -> Result<(), Error> {
            unreachable!("destroy is not used in required-start selection tests")
        }

        async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
            unreachable!("load_intrinsic_cursor is not used in required-start selection tests")
        }
    }

    #[tokio::test]
    async fn admission_predicate_sees_earlier_metadata() {
        let batch_manager = admission_batch_manager();
        let _first_rx = enqueue(
            &batch_manager,
            Vec::from("first"),
            Some(append_options(&["metadata-1", "metadata-1b"])),
        )
        .await;

        let observed = Arc::new(std::sync::Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let observed_clone = Arc::clone(&observed);
        let predicate = Arc::new(move |earlier_metadata: &[Vec<Arc<[u8]>>]| {
            *observed_clone.lock().unwrap() = earlier_metadata
                .iter()
                .map(|entry_metadata| {
                    entry_metadata
                        .iter()
                        .map(|metadata| metadata.as_ref().to_vec())
                        .collect()
                })
                .collect();
            true
        });
        let _second_rx = enqueue(
            &batch_manager,
            Vec::from("second"),
            Some(append_options(&["metadata-2"]).with_admission_predicate(predicate)),
        )
        .await;

        assert_eq!(
            *observed.lock().unwrap(),
            vec![vec![Vec::from("metadata-1"), Vec::from("metadata-1b")]]
        );
        assert_eq!(2, batch_manager.count_waiters());
    }

    #[tokio::test]
    async fn admission_predicate_does_not_see_candidate_metadata() {
        let batch_manager = admission_batch_manager();
        let predicate = Arc::new(move |earlier_metadata: &[Vec<Arc<[u8]>>]| {
            !earlier_metadata
                .iter()
                .flatten()
                .any(|metadata| metadata.as_ref() == b"candidate")
        });
        let mut rx = enqueue(
            &batch_manager,
            Vec::from("candidate"),
            Some(append_options(&["candidate"]).with_admission_predicate(predicate)),
        )
        .await;

        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(1, batch_manager.count_waiters());
    }

    #[tokio::test]
    async fn admission_rejection_is_non_fatal() {
        let batch_manager = admission_batch_manager();
        let mut first_rx = enqueue(
            &batch_manager,
            Vec::from("first"),
            Some(append_options(&["first"])),
        )
        .await;
        let rejecting_predicate = Arc::new(|_earlier_metadata: &[Vec<Arc<[u8]>>]| false);
        let rejected_rx = enqueue(
            &batch_manager,
            Vec::from("reject"),
            Some(append_options(&["reject"]).with_admission_predicate(rejecting_predicate)),
        )
        .await;
        let mut third_rx = enqueue(
            &batch_manager,
            Vec::from("third"),
            Some(append_options(&["third"])),
        )
        .await;

        let rejected = rejected_rx.await.unwrap();
        assert!(matches!(rejected, Err(Error::AdmissionRejected)));
        assert!(matches!(
            first_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            third_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(2, batch_manager.count_waiters());
    }

    #[tokio::test]
    async fn normal_writes_contribute_empty_admission_metadata() {
        let batch_manager = admission_batch_manager();
        let _first_rx = enqueue(&batch_manager, Vec::from("normal"), None).await;

        let observed = Arc::new(std::sync::Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let observed_clone = Arc::clone(&observed);
        let predicate = Arc::new(move |earlier_metadata: &[Vec<Arc<[u8]>>]| {
            *observed_clone.lock().unwrap() = earlier_metadata
                .iter()
                .map(|entry_metadata| {
                    entry_metadata
                        .iter()
                        .map(|metadata| metadata.as_ref().to_vec())
                        .collect()
                })
                .collect();
            true
        });
        let _second_rx = enqueue(
            &batch_manager,
            Vec::from("conditional"),
            Some(append_options(&["conditional"]).with_admission_predicate(predicate)),
        )
        .await;

        assert_eq!(*observed.lock().unwrap(), vec![Vec::<Vec<u8>>::new()]);
        assert_eq!(2, batch_manager.count_waiters());
    }

    #[tokio::test]
    async fn fragment_pins_hold_compatible_work_until_every_pin_submits() {
        let batch_manager = immediate_s3_batch_manager();
        let first_pin = batch_manager.acquire_fragment_pin(5).await.unwrap();
        let second_pin = batch_manager.acquire_fragment_pin(6).await.unwrap();
        let mut first_rx = enqueue_s3_pinned(&batch_manager, "first", 10, first_pin).await;

        let selected = batch_manager
            .take_work(&FixedS3ManifestPublisher {
                assigned_fragment_start: LogPosition::from_offset(10),
            })
            .await
            .expect("pinned work selection should not fail");
        assert!(selected.is_none());
        assert!(matches!(
            first_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        let second_rx = enqueue_s3_pinned(&batch_manager, "second", 10, second_pin).await;
        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first", "second"],
        );
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(first_rx, 10).await;
        expect_committed(second_rx, 11).await;
    }

    #[tokio::test]
    async fn dropping_fragment_pin_unblocks_submitted_work() {
        let batch_manager = immediate_s3_batch_manager();
        let submitted_pin = batch_manager.acquire_fragment_pin(5).await.unwrap();
        let cancelled_pin = batch_manager.acquire_fragment_pin(9).await.unwrap();
        let submitted_rx = enqueue_s3_pinned(&batch_manager, "first", 10, submitted_pin).await;

        drop(cancelled_pin);

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first"],
        );
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(submitted_rx, 10).await;
    }

    #[tokio::test]
    async fn pinned_admission_rejection_unblocks_compatible_work() {
        let batch_manager = immediate_s3_batch_manager();
        let accepted_pin = batch_manager.acquire_fragment_pin(5).await.unwrap();
        let rejected_pin = batch_manager.acquire_fragment_pin(6).await.unwrap();
        let accepted_rx = enqueue_s3_pinned(&batch_manager, "first", 10, accepted_pin).await;
        let predicate = Arc::new(|earlier_metadata: &[Vec<Arc<[u8]>>]| {
            !earlier_metadata
                .iter()
                .flatten()
                .any(|metadata| metadata.as_ref() == b"first")
        });
        let rejected_options = append_options(&["second"])
            .with_admission_predicate(predicate)
            .with_required_fragment_start(LogPosition::from_offset(10));
        let rejected_rx = enqueue_s3_pinned_with_options(
            &batch_manager,
            "second",
            rejected_options,
            rejected_pin,
        )
        .await;

        assert!(matches!(
            rejected_rx.await.expect("rejected append should complete"),
            Err(Error::AdmissionRejected)
        ));
        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first"],
        );
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(accepted_rx, 10).await;
    }

    #[tokio::test]
    async fn fragment_pin_waits_for_publishing_generation() {
        let batch_manager = immediate_s3_batch_manager();
        let active_rx = enqueue_s3_with_required_start(&batch_manager, "active", Some(10)).await;
        let work = take_s3_work(&batch_manager, 10).await;
        let work = assert_s3_work(work, 10, Some(10), &["active"]);

        assert!(tokio::time::timeout(
            Duration::from_millis(1),
            batch_manager.acquire_fragment_pin(4)
        )
        .await
        .is_err());

        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(active_rx, 10).await;
        let next_pin = tokio::time::timeout(
            Duration::from_secs(1),
            batch_manager.acquire_fragment_pin(4),
        )
        .await
        .expect("next generation should become pinnable")
        .expect("pin acquisition should succeed");
        drop(next_pin);
    }

    #[tokio::test]
    async fn publishing_generation_wakes_every_fragment_pin_waiter() {
        let batch_manager = Arc::new(immediate_s3_batch_manager());
        let active_rx = enqueue_s3_with_required_start(&batch_manager, "active", Some(10)).await;
        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["active"],
        );
        let (first_ready_tx, first_ready_rx) = tokio::sync::oneshot::channel();
        let first_waiter = {
            let batch_manager = Arc::clone(&batch_manager);
            tokio::spawn(async move {
                first_ready_tx.send(()).unwrap();
                batch_manager.acquire_fragment_pin(4).await
            })
        };
        first_ready_rx.await.unwrap();
        let (second_ready_tx, second_ready_rx) = tokio::sync::oneshot::channel();
        let second_waiter = {
            let batch_manager = Arc::clone(&batch_manager);
            tokio::spawn(async move {
                second_ready_tx.send(()).unwrap();
                batch_manager.acquire_fragment_pin(4).await
            })
        };
        second_ready_rx.await.unwrap();

        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(active_rx, 10).await;

        let first_pin = tokio::time::timeout(Duration::from_secs(1), first_waiter)
            .await
            .expect("first waiter should wake")
            .expect("first waiter should not panic")
            .expect("first waiter should acquire a pin");
        let second_pin = tokio::time::timeout(Duration::from_secs(1), second_waiter)
            .await
            .expect("second waiter should wake")
            .expect("second waiter should not panic")
            .expect("second waiter should acquire a pin");
        drop(first_pin);
        drop(second_pin);
    }

    #[tokio::test]
    async fn stalled_queue_bounds_empty_records_and_shutdown_releases_waiters() {
        let batch = immediate_s3_batch_manager();
        let mut queued = Vec::new();
        for _ in 0..QUEUE_LIMIT {
            queued.push(enqueue_s3(&batch, Vec::new(), None).await);
        }
        assert!(matches!(
            enqueue_s3(&batch, Vec::new(), None).await.await.unwrap(),
            Err(Error::Backoff)
        ));
        batch.shutdown_prepare();
        batch.shutdown_finish();
        for rx in queued {
            assert!(matches!(rx.await.unwrap(), Err(Error::LogContentionRetry)));
        }
    }

    #[tokio::test]
    async fn smaller_pinned_submission_wakes_capacity_waiters() {
        let mut batch = immediate_s3_batch_manager();
        batch.options.throttle_fragment.batch_size_bytes = 10;
        let first = batch.acquire_fragment_pin(6).await.unwrap();
        let held = batch.acquire_fragment_pin(1).await.unwrap();
        let mut waiting = Box::pin(batch.acquire_fragment_pin(4));
        assert!(futures::poll!(&mut waiting).is_pending());

        let _submitted = enqueue_s3_pinned(&batch, "a", 1, first).await;
        assert!(matches!(
            futures::poll!(&mut waiting),
            std::task::Poll::Ready(Ok(_))
        ));
        drop(held);
    }

    #[tokio::test]
    async fn throttled_split_batch_keeps_a_flusher_wakeup() {
        let mut batch = immediate_s3_batch_manager();
        batch.options.throttle_fragment.batch_size_bytes = 2;
        batch.coordination.state.lock().unwrap().next_write =
            Instant::now() + Duration::from_secs(60);
        let _first = enqueue_s3(&batch, vec![1], None).await;
        let _second = enqueue_s3(&batch, vec![2], None).await;
        let manifest = FixedS3ManifestPublisher {
            assigned_fragment_start: LogPosition::from_offset(1),
        };
        assert!(batch.take_work(&manifest).await.unwrap().is_none());
        assert!(futures::poll!(Box::pin(batch.wait_for_writable())).is_ready());
    }

    #[test]
    fn throughput_window_tracks_write_cost_and_has_a_fixed_cap() {
        let start = Instant::now();
        let now = start + Duration::from_millis(8);
        assert!(BatchWindow::after_write(start, now, 1).is_none());
        let window = BatchWindow::after_write(start, now, 2).unwrap();
        assert_eq!(window.deadline, now + Duration::from_micros(500));
        let slow = start + Duration::from_secs(2);
        let window = BatchWindow::after_write(start, slow, 64).unwrap();
        assert_eq!(window.deadline, slow + Duration::from_millis(1));
    }

    #[tokio::test]
    async fn throughput_counts_appenders_and_releases_a_full_window_early() {
        let mut batch = immediate_s3_batch_manager();
        batch.options.profile = crate::Profile::Throughput;
        let first = enqueue_s3(&batch, vec![1], None).await;
        let second = enqueue_s3(&batch, vec![2], None).await;
        let (_, _, work) = take_s3_work(&batch, 1).await;
        let third = enqueue_s3(&batch, vec![3], None).await;
        commit_s3_work(&batch, LogPosition::from_offset(1), work).await;
        expect_committed(first, 1).await;
        expect_committed(second, 2).await;

        // Freeze the deadline well into the future to avoid racing a real timer.
        let deadline = Instant::now() + Duration::from_secs(60);
        {
            let mut state = batch.coordination.state.lock().unwrap();
            let window = state.window.as_mut().unwrap();
            assert_eq!(window.target, 3);
            window.deadline = deadline;
        }
        let fourth = enqueue_s3(&batch, vec![4], None).await;
        let manifest = FixedS3ManifestPublisher {
            assigned_fragment_start: LogPosition::from_offset(3),
        };
        assert!(batch.take_work(&manifest).await.unwrap().is_none());
        assert_eq!(
            batch.coordination.state.lock().unwrap().ready_at(),
            deadline
        );

        let fifth = enqueue_s3(&batch, vec![5], None).await;
        {
            let mut state = batch.coordination.state.lock().unwrap();
            // Reaching the target must not bypass a stricter fragment rate limit.
            let throttle = deadline + Duration::from_secs(1);
            state.next_write = throttle;
            assert_eq!(state.ready_at(), throttle);
            state.next_write = Instant::now();
        }
        let (_, _, work) = take_s3_work(&batch, 3).await;
        assert_eq!(work.len(), 3);
        commit_s3_work(&batch, LogPosition::from_offset(3), work).await;
        expect_committed(third, 3).await;
        expect_committed(fourth, 4).await;
        expect_committed(fifth, 5).await;
    }

    #[tokio::test]
    async fn partial_window_wakes_the_flusher_and_resets_after_one_append_many() {
        let mut batch = immediate_s3_batch_manager();
        batch.options.profile = crate::Profile::Throughput;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let work = AppendWork::new(vec![vec![1], vec![2]], None, tx, tracing::Span::current());
        batch.push_work(work, None).await;
        batch.coordination.state.lock().unwrap().window = Some(BatchWindow {
            target: 2,
            deadline: Instant::now() + Duration::from_secs(60),
        });
        let manifest = FixedS3ManifestPublisher {
            assigned_fragment_start: LogPosition::from_offset(1),
        };
        assert!(futures::poll!(Box::pin(batch.wait_for_writable())).is_ready());
        assert!(batch.take_work(&manifest).await.unwrap().is_none());
        assert!(batch.until_next_time() > Duration::ZERO);
        assert!(futures::poll!(Box::pin(batch.wait_for_writable())).is_ready());

        {
            let mut state = batch.coordination.state.lock().unwrap();
            state.window.as_mut().unwrap().deadline = Instant::now();
        }
        assert_eq!(batch.until_next_time(), Duration::ZERO);
        let (_, _, work) = take_s3_work(&batch, 1).await;
        commit_s3_work(&batch, LogPosition::from_offset(1), work).await;
        expect_committed(rx, 1).await;
        assert!(batch.coordination.state.lock().unwrap().window.is_none());
    }

    #[test]
    fn yield_delay_tracks_write_time_and_preserves_stricter_pacing() {
        let batch = s3_batch_manager();
        let mut state = batch.coordination.state.lock().unwrap();
        let start = state.write_started;
        let elapsed = Duration::from_millis(12);
        state.yield_to_peers(start + elapsed);
        assert_eq!(state.next_write, start + elapsed * 2);

        let slow = start + Duration::from_secs(3);
        state.yield_to_peers(slow);
        assert_eq!(state.next_write, slow + Duration::from_millis(250));

        let throttle = slow + Duration::from_secs(1);
        state.next_write = throttle;
        state.yield_to_peers(slow);
        assert_eq!(state.next_write, throttle);
    }

    #[tokio::test]
    async fn yield_counts_published_fragments_and_resets_after_each_burst() {
        let mut batch = immediate_s3_batch_manager();
        batch.options.yield_after_fragments = Some(2);
        for n in 1..=4 {
            // Two producers share a single fragment. Neither enqueueing
            // nor taking work should consume the next burst.
            let first = enqueue_s3(&batch, vec![1], None).await;
            let second = enqueue_s3(&batch, vec![2], None).await;
            let start = 2 * n - 1;
            let (_, _, work) = take_s3_work(&batch, start).await;
            assert_eq!(work.len(), 2);
            let before = {
                let mut state = batch.coordination.state.lock().unwrap();
                // Simulate a nonzero upload time without relying on timers.
                state.write_started -= Duration::from_millis(10);
                state.next_write
            };
            commit_s3_work(&batch, LogPosition::from_offset(start), work).await;
            expect_committed(first, start).await;
            expect_committed(second, start + 1).await;
            let mut state = batch.coordination.state.lock().unwrap();
            if n % 2 == 0 {
                assert!(state.next_write >= before + Duration::from_millis(10));
                state.next_write = Instant::now();
            } else {
                assert_eq!(state.next_write, before);
            }
        }
    }

    #[test]
    fn default_completion_keeps_the_existing_deadline() {
        let batch = s3_batch_manager();
        let mut state = batch.coordination.state.lock().unwrap();
        let before = state.next_write;
        state.in_flight_appends = 1;
        state.finish_write(&batch.options);
        assert_eq!(state.in_flight_appends, 0);
        assert_eq!(state.next_write, before);
    }

    #[tokio::test]
    async fn pin_cannot_join_an_incompatible_queue() {
        let batch = immediate_s3_batch_manager();
        let _queued = enqueue_s3_with_required_start(&batch, "first", Some(10)).await;
        let pin = batch.acquire_fragment_pin(1).await.unwrap();
        assert!(matches!(
            pin.bind_start(LogPosition::from_offset(11)),
            Err(Error::Backoff)
        ));
        drop(pin);
        let pin = batch.acquire_fragment_pin(1).await.unwrap();
        pin.bind_start(LogPosition::from_offset(10)).unwrap();
        drop(pin);
        assert!(batch
            .coordination
            .state
            .lock()
            .unwrap()
            .pinned_start
            .is_none());
    }

    #[tokio::test]
    async fn zero_byte_pin_still_reserves_space_in_the_generation() {
        let batch = immediate_s3_batch_manager();
        let pin = batch.acquire_fragment_pin(0).await.unwrap();
        let mut oversized = Box::pin(batch.acquire_fragment_pin(usize::MAX));
        assert!(futures::poll!(&mut oversized).is_pending());
        drop(pin);
        drop(oversized.await.unwrap());
    }

    #[tokio::test]
    async fn fragment_pin_reservations_honor_fragment_size_limit() {
        let options = LogWriterOptions {
            throttle_fragment: ThrottleOptions {
                batch_size_bytes: 10,
                throughput: 2_000_000,
                batch_interval_us: 0,
                ..ThrottleOptions::default()
            },
            ..LogWriterOptions::default()
        };
        let batch_manager =
            BatchManager::<(FragmentSeqNo, LogPosition), _>::new(options, NoopS3Uploader).unwrap();
        let first_pin = batch_manager.acquire_fragment_pin(6).await.unwrap();

        // A reservation that does not fit waits for capacity rather than failing.
        assert!(tokio::time::timeout(
            Duration::from_millis(1),
            batch_manager.acquire_fragment_pin(4)
        )
        .await
        .is_err());

        drop(first_pin);
        let second_pin = tokio::time::timeout(
            Duration::from_secs(1),
            batch_manager.acquire_fragment_pin(4),
        )
        .await
        .expect("dropping the first pin should free its reservation")
        .expect("pin acquisition should succeed");
        drop(second_pin);
    }

    #[tokio::test]
    async fn fragment_pin_reservation_rejects_unpinned_work_that_would_fill_batch() {
        let options = LogWriterOptions {
            throttle_fragment: ThrottleOptions {
                batch_size_bytes: 10,
                throughput: 2_000_000,
                batch_interval_us: 0,
                ..ThrottleOptions::default()
            },
            ..LogWriterOptions::default()
        };
        let batch_manager =
            BatchManager::<(FragmentSeqNo, LogPosition), _>::new(options, NoopS3Uploader).unwrap();
        let pin = batch_manager.acquire_fragment_pin(6).await.unwrap();

        let unpinned_rx = enqueue_s3(&batch_manager, b"four".to_vec(), None).await;

        assert!(matches!(
            unpinned_rx.await.expect("unpinned append should complete"),
            Err(Error::Backoff)
        ));
        assert_eq!(0, batch_manager.count_waiters());
        drop(pin);
    }

    #[tokio::test]
    async fn fragment_pin_rejects_work_larger_than_its_reservation() {
        let batch_manager = immediate_s3_batch_manager();
        let undersized_pin = batch_manager.acquire_fragment_pin(4).await.unwrap();

        let rejected_rx = enqueue_s3_pinned(&batch_manager, "first", 10, undersized_pin).await;

        assert!(matches!(
            rejected_rx.await.expect("rejected append should complete"),
            Err(Error::LogContentionRetry)
        ));
        assert_eq!(0, batch_manager.count_waiters());
        let replacement_pin = batch_manager.acquire_fragment_pin(5).await.unwrap();
        drop(replacement_pin);
    }

    #[tokio::test]
    async fn mismatched_required_fragment_starts_split_selected_batch() {
        let batch_manager = immediate_s3_batch_manager();
        let first_rx = enqueue_s3_with_required_start(&batch_manager, "first", Some(10)).await;
        let mut second_rx =
            enqueue_s3_with_required_start(&batch_manager, "second", Some(11)).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first"],
        );
        assert_eq!(1, batch_manager.count_waiters());
        assert!(matches!(
            second_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(first_rx, 10).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 11).await,
            11,
            Some(11),
            &["second"],
        );
        assert_eq!(0, batch_manager.count_waiters());
        commit_s3_work(&batch_manager, LogPosition::from_offset(11), work).await;
        expect_committed(second_rx, 11).await;
    }

    #[tokio::test]
    async fn compatible_required_fragment_start_prefix_commits_before_requeue() {
        let batch_manager = immediate_s3_batch_manager();
        let first_rx = enqueue_s3_with_required_start(&batch_manager, "first", Some(10)).await;
        let second_rx = enqueue_s3_with_required_start(&batch_manager, "second", Some(10)).await;
        let third_rx = enqueue_s3_with_required_start(&batch_manager, "third", Some(20)).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first", "second"],
        );
        assert_eq!(1, batch_manager.count_waiters());
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(first_rx, 10).await;
        expect_committed(second_rx, 11).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 20).await,
            20,
            Some(20),
            &["third"],
        );
        assert_eq!(0, batch_manager.count_waiters());
        commit_s3_work(&batch_manager, LogPosition::from_offset(20), work).await;
        expect_committed(third_rx, 20).await;
    }

    #[tokio::test]
    async fn none_required_fragment_start_between_mismatches_stays_with_prefix() {
        let batch_manager = immediate_s3_batch_manager();
        let first_rx = enqueue_s3_with_required_start(&batch_manager, "first", Some(10)).await;
        let second_rx = enqueue_s3_with_required_start(&batch_manager, "second", None).await;
        let third_rx = enqueue_s3_with_required_start(&batch_manager, "third", Some(20)).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 10).await,
            10,
            Some(10),
            &["first", "second"],
        );
        assert_eq!(1, batch_manager.count_waiters());
        commit_s3_work(&batch_manager, LogPosition::from_offset(10), work).await;
        expect_committed(first_rx, 10).await;
        expect_committed(second_rx, 11).await;

        let work = assert_s3_work(
            take_s3_work(&batch_manager, 20).await,
            20,
            Some(20),
            &["third"],
        );
        assert_eq!(0, batch_manager.count_waiters());
        commit_s3_work(&batch_manager, LogPosition::from_offset(20), work).await;
        expect_committed(third_rx, 20).await;
    }

    #[tokio::test]
    async fn s3_required_fragment_start_mismatch_rejects_before_upload_selection() {
        let batch_manager = s3_batch_manager();
        let rx = enqueue_s3(
            &batch_manager,
            Vec::from("record"),
            Some(
                append_options(&["record"])
                    .with_required_fragment_start(LogPosition::from_offset(42)),
            ),
        )
        .await;
        let manifest = FixedS3ManifestPublisher {
            assigned_fragment_start: LogPosition::from_offset(41),
        };

        let selected = batch_manager
            .take_work(&manifest)
            .await
            .expect("required-start mismatch should not fail take_work");

        assert!(selected.is_none());
        assert_eq!(0, batch_manager.count_waiters());
        assert!(matches!(
            rx.await.expect("append should receive a result"),
            Err(Error::LogContentionRetry)
        ));
    }

    #[tokio::test]
    async fn conflicting_upload_requires_a_live_slot_to_retry() {
        let storage = crate::storage::Storage::in_memory();
        let prefix = "test-upload-bytes-retry";
        let upload = || {
            upload_fragment(
                &storage,
                prefix,
                FragmentSeqNo::BEGIN,
                LogPosition::from_offset(1),
                vec![vec![1, 2, 3]],
                None,
                1_000_000,
            )
        };
        upload().await.unwrap();
        // Even identical records have different upload IDs. Without a
        // manifest the conflicting object alone cannot establish a winner.
        assert!(matches!(upload().await, Err(Error::LogContentionFailure)));
        ManifestManager::initialize(&Default::default(), &storage, prefix, "test")
            .await
            .unwrap();
        assert!(matches!(upload().await, Err(Error::LogContentionRetry)));
        storage
            .put_bytes(
                &crate::manifest::manifest_path(prefix),
                b"invalid".to_vec(),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(matches!(upload().await, Err(Error::LogContentionFailure)));
    }

    #[tokio::test]
    async fn test_batches() {
        let storage = Arc::new(crate::storage::Storage::in_memory());
        let prefix = "test-batches-prefix".to_string();
        let options = LogWriterOptions {
            throttle_fragment: ThrottleOptions {
                throughput: 100,
                headroom: 1,
                batch_size_bytes: 4,
                batch_interval_us: 1_000_000,
            },
            ..Default::default()
        };
        let fragment_uploader =
            S3FragmentUploader::new(Storage::clone(&*storage), prefix.clone(), Arc::new(()));
        let batch_manager = BatchManager::new(options, fragment_uploader).unwrap();
        ManifestManager::initialize(
            &LogWriterOptions::default(),
            &storage,
            &prefix,
            "initializer",
        )
        .await
        .unwrap();
        let manifest_manager = ManifestManager::new(
            ThrottleOptions::default(),
            SnapshotOptions::default(),
            storage,
            prefix.clone(),
            "writer".to_string(),
            Arc::new(()),
            Arc::new(()),
        )
        .await
        .unwrap();
        let (tx, _rx1) = tokio::sync::oneshot::channel();
        let options1 = append_options(&["metadata-1"]);
        batch_manager
            .push_work(
                AppendWork::new(
                    vec![vec![1]],
                    Some(options1.clone()),
                    tx,
                    tracing::Span::current(),
                ),
                None,
            )
            .await;
        let (tx, _rx2) = tokio::sync::oneshot::channel();
        batch_manager
            .push_work(
                AppendWork::new(vec![vec![2, 3]], None, tx, tracing::Span::current()),
                None,
            )
            .await;
        let (tx, _rx3) = tokio::sync::oneshot::channel();
        batch_manager
            .push_work(
                AppendWork::new(vec![vec![4, 5, 6]], None, tx, tracing::Span::current()),
                None,
            )
            .await;
        let ((seq_no, log_position), required_fragment_start, work) = batch_manager
            .take_work(&manifest_manager)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seq_no, FragmentSeqNo::from_u64(1));
        assert_eq!(log_position.offset(), 1);
        assert_eq!(None, required_fragment_start);
        assert_eq!(2, work.len());
        // Check batch 1
        assert_eq!(vec![vec![1]], work[0].messages);
        assert_eq!(
            Some(options1.admission_metadata.as_slice()),
            work[0]
                .options
                .as_ref()
                .map(|options| options.admission_metadata.as_slice())
        );
        // Check batch 2
        assert_eq!(vec![vec![2, 3]], work[1].messages);
        assert!(work[1].options.is_none());
    }
}
