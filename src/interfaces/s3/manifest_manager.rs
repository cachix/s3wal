use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::storage::{ETag, PutMode, PutOptions, SnapshotCreate, Storage, StorageError};
use setsum::Setsum;
use tracing::Instrument;

use crate::gc::Garbage;
use crate::interfaces::s3::read_fragment;
use crate::interfaces::{ManifestPublisher, ManifestWitness};
use crate::manifest::{Manifest, ManifestAndWitness, ManifestRefresh, Snapshot, SnapshotPointer};
use crate::writer::MarkDirty;
use crate::ReceiptCoverage;
use crate::{
    unprefixed_fragment_path, CursorStore, CursorStoreOptions, Error, Fragment, FragmentSeqNo,
    GarbageCollectionOptions, LogPosition, LogWriterOptions, SnapshotCache, SnapshotOptions,
    ThrottleOptions, INTRINSIC_CURSOR,
};

pub(crate) async fn install_snapshot(
    storage: &Storage,
    prefix: &str,
    throttle: ThrottleOptions,
    snapshot: &Snapshot,
) -> Result<SnapshotPointer, Error> {
    snapshot
        .scrub()
        .map_err(|e| Error::CorruptManifest(e.to_string()))?;
    super::validate_paths(&snapshot.snapshots, &snapshot.fragments)?;
    let path = format!("{}/{}", prefix, snapshot.path);
    let payload =
        bytes::Bytes::from(serde_json::to_vec(snapshot).map_err(|e| {
            Error::CorruptManifest(format!("could not encode JSON snapshot: {e:?}"))
        })?);
    let exp_backoff = crate::ExponentialBackoff::from(throttle);
    let mut retry_count = 0;
    loop {
        match storage.create_snapshot(&path, payload.clone()).await {
            Ok(SnapshotCreate::Created) => return Ok(snapshot.to_pointer()),
            Ok(SnapshotCreate::Existing) => {
                let pointer = snapshot.to_pointer();
                let stored = super::snapshot_load(throttle, storage, prefix, &(), &pointer)
                    .await?
                    .ok_or_else(|| {
                        Error::CorruptManifest(format!(
                            "missing snapshot {path} after create conflict"
                        ))
                    })?;
                stored.check_layout(snapshot)?;
                return Ok(pointer);
            }
            Err(e) => {
                tracing::error!("error uploading snapshot: {e:?}");
                let backoff = exp_backoff.next();
                if backoff > Duration::from_secs(60) || retry_count >= 3 {
                    return Err(Arc::new(e).into());
                }
                tokio::time::sleep(backoff).await;
            }
        }
        retry_count += 1;
    }
}

////////////////////////////////////////////// Staging /////////////////////////////////////////////

type Notifier = tokio::sync::oneshot::Sender<Option<Error>>;

#[derive(Debug)]
struct Staging {
    /// This is the manifest and e-tag most recently witnessed in storage.  It will be gotten at
    /// startup and will be maintained by the background thread.
    stable: ManifestAndWitness,
    /// Fragments that are waiting to be applied.  These are fragments that are in any order.
    fragments: Vec<(Fragment, u64, Notifier)>,
    /// The next timestamp to assign.
    next_log_position: LogPosition,
    /// The next fragment sequence number to assign to a not-yet completed fragment upload  .
    next_seq_no_to_assign: FragmentSeqNo,
    /// The next fragment sequence number to look for when applying fragments.
    next_seq_no_to_apply: FragmentSeqNo,
    /// A prefix of the log to be garbage collected.  This is added to the manager from somewhere
    /// else and the manager will apply the garbage to the next manifest that gets written.
    garbage: Option<(Garbage, Notifier)>,
    // A plan computed here has already traversed the source snapshots.
    planned_gc_digest: Option<String>,
    /// True iff the manifest manager is closing, so we want to prevent late-arriving threads from
    /// being stuck waiting on a notify.
    tearing_down: bool,
}

struct Work {
    base: ManifestAndWitness,
    next: Manifest,
    snapshot: Option<Snapshot>,
    // Only GC without local appends may follow a peer's newer tail.
    gc_only: Option<Garbage>,
    notifiers: Vec<Notifier>,
}

impl Staging {
    fn idle(&self) -> bool {
        !self.tearing_down
            && self.garbage.is_none()
            && self.fragments.is_empty()
            && self.next_seq_no_to_assign == self.next_seq_no_to_apply
    }

    fn new(stable: ManifestAndWitness) -> Result<Self, Error> {
        let next_log_position = stable.manifest.next_position();
        let next = stable
            .manifest
            .next_fragment_seq_no()
            .ok_or(Error::LogFull)?;
        Ok(Self {
            stable,
            fragments: vec![],
            next_log_position,
            next_seq_no_to_assign: next,
            next_seq_no_to_apply: next,
            garbage: None,
            planned_gc_digest: None,
            tearing_down: false,
        })
    }

    fn pull_work(&mut self, manager: &ManifestManager) -> Option<Work> {
        let base = &self.stable.manifest;
        let mut next: Option<Manifest> = None;
        let mut notifiers = Vec::new();
        let mut seq = self.next_seq_no_to_apply;
        // Apply only a contiguous prefix. A gap need not block GC.
        let mut fragments = std::mem::take(&mut self.fragments);
        fragments.sort_by_key(|(fragment, ..)| fragment.seq_no);
        for (fragment, shards, tx) in fragments {
            if fragment.seq_no != seq {
                self.fragments.push((fragment, shards, tx));
                continue;
            }
            if !next.as_ref().unwrap_or(base).can_apply_fragment(&fragment) {
                let _ = tx.send(Some(Error::CorruptManifest(format!(
                    "invalid record range at fragment {seq}"
                ))));
                continue;
            }
            let Some(successor) = seq.successor() else {
                let _ = tx.send(Some(Error::LogFull));
                continue;
            };
            let manifest = next.get_or_insert_with(|| {
                let mut manifest = base.clone();
                manifest.receipt_coverage = manager.coverage(base, &self.stable.witness);
                manifest.writer = manager.writer.clone();
                manifest
            });
            manifest.apply_with_shards(fragment, shards);
            notifiers.push(tx);
            seq = successor;
        }

        let mut gc_only = None;
        let snapshot = if let Some((plan, tx)) = self.garbage.take() {
            match next.as_ref().unwrap_or(base).with_garbage(&plan) {
                Ok(Some(mut manifest)) => {
                    // GC alone preserves the last fragment or removes everything.
                    // Never use the old proof on a tail appended with GC.
                    if next.is_none() {
                        manifest.receipt_coverage =
                            manager.coverage(&manifest, &self.stable.witness);
                        gc_only = Some(plan);
                    }
                    next = Some(manifest);
                    notifiers.push(tx);
                }
                Ok(None) => {
                    // The plan was already applied. Publish any queued appends.
                    let _ = tx.send(None);
                }
                Err(err) => {
                    notifiers.push(tx);
                    for tx in notifiers {
                        let _ = tx.send(Some(err.clone()));
                    }
                    return None;
                }
            }
            None
        } else {
            let manifest = next.as_mut()?;
            let snapshot = manifest.generate_snapshot(manager.snapshot, &manager.writer);
            if let Some(s) = &snapshot {
                if let Err(err) = manifest.apply_snapshot(s) {
                    for tx in notifiers {
                        let _ = tx.send(Some(err.clone()));
                    }
                    return None;
                }
            }
            snapshot
        };
        let next = next?;
        self.next_seq_no_to_apply = seq;
        Some(Work {
            base: self.stable.clone(),
            next,
            snapshot,
            gc_only,
            notifiers,
        })
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        for (_, _, notify) in std::mem::take(&mut self.fragments).into_iter() {
            let _ = notify.send(Some(Error::LogContentionFailure));
        }
    }
}

////////////////////////////////////////// ManifestManager /////////////////////////////////////////

/// ManifestManager is responsible for managing the manifest and batching writes to it.
pub struct ManifestManager {
    pub(super) refresh_before_recovery: bool,
    /// Options for rate limiting and batching the manifest.
    throttle: ThrottleOptions,
    /// Options related to snapshots.
    snapshot: SnapshotOptions,
    /// Storage for the manifest manager
    storage: Arc<Storage>,
    /// The prefix to store the log under in object storage.
    prefix: String,
    /// The unique ID of the process doing the writing.
    writer: String,
    /// Staging area for manifests to be written.
    staging: Mutex<Staging>,
    // Shared only by the active writer and its independent keyed publishers.
    // The ETag certifies the final fragment, even when earlier ones need GC.
    completed_tail: Arc<Mutex<Option<ETag>>>,
    /// Only one thread doing work at a time.
    do_work_mutex: tokio::sync::Mutex<()>,
    // Mark dirty.
    mark_dirty: Arc<dyn MarkDirty>,
    // Snapshot cache.
    snapshot_cache: Arc<dyn SnapshotCache>,
}

impl ManifestManager {
    /// Create a new manifest manager.
    #[tracing::instrument(name = "manifest_open", level = "debug", skip_all)]
    pub async fn new(
        throttle: ThrottleOptions,
        snapshot: SnapshotOptions,
        storage: Arc<Storage>,
        prefix: String,
        writer: String,
        mark_dirty: Arc<dyn MarkDirty>,
        snapshot_cache: Arc<dyn SnapshotCache>,
    ) -> Result<Self, Error> {
        let Some((manifest, e_tag)) = Self::load(&throttle, &storage, &prefix).await? else {
            return Err(Error::UninitializedLog);
        };
        let staging = Mutex::new(Staging::new(ManifestAndWitness {
            manifest,
            witness: e_tag,
        })?);
        let do_work_mutex = tokio::sync::Mutex::new(());
        Ok(Self {
            refresh_before_recovery: false,
            completed_tail: Default::default(),
            throttle,
            snapshot,
            storage,
            prefix,
            writer,
            staging,
            do_work_mutex,
            mark_dirty,
            snapshot_cache,
        })
    }

    /// Build an independent publisher at a verified manifest and ETag.
    pub(crate) fn fork_at(&self, view: ManifestAndWitness) -> Result<Self, Error> {
        let staging = Staging::new(view)?;
        Ok(Self {
            refresh_before_recovery: self.refresh_before_recovery,
            completed_tail: Arc::clone(&self.completed_tail),
            throttle: self.throttle,
            snapshot: self.snapshot,
            storage: Arc::clone(&self.storage),
            prefix: self.prefix.clone(),
            writer: self.writer.clone(),
            staging: Mutex::new(staging),
            do_work_mutex: tokio::sync::Mutex::new(()),
            mark_dirty: Arc::clone(&self.mark_dirty),
            snapshot_cache: Arc::clone(&self.snapshot_cache),
        })
    }

    /// Recheck a possible orphan before publishing it. A concurrent writer
    /// may have advanced the manifest while we were reading the fragment.
    async fn find_orphan(&mut self) -> Result<Option<Fragment>, Error> {
        // Bound the work even when a busy writer keeps advancing the log.
        for _ in 0..3 {
            let staging = self.staging.get_mut().unwrap();
            let Some(fragment) = read_fragment(
                &self.storage,
                &self.prefix,
                &unprefixed_fragment_path(staging.next_seq_no_to_apply),
                Some(staging.next_log_position),
            )
            .instrument(tracing::debug_span!("recovery_probe"))
            .await?
            else {
                return Ok(None);
            };
            if !self.refresh_before_recovery {
                return Ok(Some(fragment));
            }

            match Self::refresh(
                &self.throttle,
                &self.storage,
                &self.prefix,
                &staging.stable.witness,
            )
            .instrument(tracing::debug_span!("recovery_refresh"))
            .await?
            {
                ManifestRefresh::Changed(latest) if latest.witness != staging.stable.witness => {
                    // The new manifest may also reflect GC. Recompute both
                    // cursors and probe again before accepting any appends.
                    *staging = Staging::new(*latest)?;
                }
                ManifestRefresh::Missing => return Err(Error::UninitializedLog),
                // Some stores return the full object even for a matching ETag.
                ManifestRefresh::Unchanged | ManifestRefresh::Changed(_) => {
                    return Ok(Some(fragment))
                }
            }
        }
        Err(Error::LogContentionRetry)
    }

    // A keyed append or GC refresh can observe a newer manifest.
    // Never move an assigned slot, replace queued work or interfere
    // with an active PUT.
    pub(crate) fn observe_publication(&self, view: ManifestAndWitness) {
        let Ok(_guard) = self.do_work_mutex.try_lock() else {
            return;
        };
        let mut staging = self.staging.lock().unwrap();
        if staging.idle()
            && view.manifest.next_position() >= staging.next_log_position
            && view.manifest.oldest_position() >= staging.stable.manifest.oldest_position()
            && (view.manifest.next_position() > staging.next_log_position
                || view.manifest.oldest_position() > staging.stable.manifest.oldest_position())
        {
            if let Ok(updated) = Staging::new(view) {
                *staging = updated;
            }
        }
    }

    // A peer can advance either end of the retained range. In particular,
    // a collector can replace snapshots without moving the tail.
    async fn refresh_for_gc(&self, cutoff: LogPosition, force: bool) -> Result<(), Error> {
        let witness = {
            let staging = self.staging.lock().unwrap();
            if !force && cutoff <= staging.stable.manifest.next_position() {
                return Ok(());
            }
            staging.stable.witness.clone()
        };
        match Self::refresh(&self.throttle, &self.storage, &self.prefix, &witness)
            .instrument(tracing::debug_span!("gc_refresh"))
            .await?
        {
            ManifestRefresh::Changed(latest) => {
                let required = cutoff.min(latest.manifest.next_position());
                let oldest = latest.manifest.oldest_position();
                self.observe_publication(*latest);
                // An in-flight append can prevent adoption. Leave its slot
                // intact and let the caller retry instead of using a stale tail.
                let staging = self.staging.lock().unwrap();
                if staging.stable.manifest.oldest_position() < oldest {
                    // This epoch is still publishing against a retired base.
                    // Fence it exactly as a failed manifest CAS would.
                    return Err(Error::LogContentionFailure);
                }
                if staging.stable.manifest.next_position() < required {
                    return Err(Error::Backoff);
                }
            }
            ManifestRefresh::Unchanged => {}
            ManifestRefresh::Missing => return Err(Error::UninitializedLog),
        }
        Ok(())
    }

    /// Return the latest stable manifest
    pub fn latest(&self) -> ManifestAndWitness {
        let staging = self.staging.lock().unwrap();
        staging.stable.clone()
    }

    pub(crate) async fn publish_descriptor(
        &self,
        fragment: Fragment,
        shards: u64,
    ) -> Result<LogPosition, Error> {
        let log_position = fragment.start;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.push_work(fragment, shards, tx);
        self.do_work().await;
        match rx.await {
            Ok(None) => Ok(log_position),
            Ok(Some(err)) => Err(err),
            // NOTE(rescrv):  This is an error on a channel.  We made the oneshot above.  The
            // background push work call does not fail.  Do work does not fail.  The only way this
            // can fail is if some other thread picks up our work and encounters a failure that
            // causes it to enter a backoff-retry condition.
            //
            // See [LogWriter::handle_errors_and_contention] for more information.
            Err(_) => Err(Error::LogContentionFailure),
        }
    }

    fn push_work(&self, fragment: Fragment, shards: u64, tx: Notifier) {
        // SAFETY(rescrv):  Mutex poisoning.
        let mut staging = self.staging.lock().unwrap();
        if staging.tearing_down {
            let _ = tx.send(Some(Error::LogContentionFailure));
        } else {
            staging.fragments.push((fragment, shards, tx));
        }
    }

    async fn do_work(&self) {
        let _guard = self.do_work_mutex.lock().await;
        let mut iters = 0;
        for i in 0..u64::MAX {
            iters = i + 1;
            let work = {
                // SAFETY(rescrv):  Mutex poisoning.
                let mut staging = self.staging.lock().unwrap();
                staging.pull_work(self)
            };
            if let Some(mut work) = work {
                if let Some(snapshot) = &work.snapshot {
                    if let Err(err) = self.snapshot_install(snapshot).await {
                        for notifier in work.notifiers {
                            let _ = notifier.send(Some(err.clone()));
                        }
                        continue;
                    }
                }
                match self.publish_work(&mut work).await {
                    Ok(e_tag) => {
                        // SAFETY(rescrv):  Mutex poisoning.
                        {
                            let mut staging = self.staging.lock().unwrap();
                            staging.stable = ManifestAndWitness {
                                manifest: work.next,
                                witness: e_tag,
                            };
                        }
                        for notifier in work.notifiers {
                            let _ = notifier.send(None);
                        }
                    }
                    Err(e) => {
                        for notifier in work.notifiers {
                            let _ = notifier.send(Some(e.clone()));
                        }
                    }
                }
            } else {
                break;
            }
        }
        if iters > 3 {
            tracing::event!(tracing::Level::INFO, name = "do work iterated", iters =? iters);
        }
    }

    pub(crate) fn share_tail_with(&mut self, writer: &Self) {
        if self.prefix == writer.prefix && self.storage.same_store(&writer.storage) {
            self.completed_tail = Arc::clone(&writer.completed_tail);
        }
    }

    pub(crate) fn record_completed_tail(&self, witness: ETag) {
        *self.completed_tail.lock().unwrap() = Some(witness);
    }

    // A successful completion covers only this exact published tail.
    // Preserve the stored base unchanged for CAS and archive rebasing.
    fn coverage(&self, manifest: &Manifest, tag: &ETag) -> ReceiptCoverage {
        match manifest.receipt_coverage {
            ReceiptCoverage::Tail(_)
                if self.completed_tail.lock().unwrap().as_ref() == Some(tag) =>
            {
                ReceiptCoverage::Clean
            }
            other => other,
        }
    }

    // Called with do_work_mutex held, before the registry CAS. Only a
    // tail extension preserves the entire prefix whose receipts we checked.
    fn rebase_gc(&self, work: &mut Work, latest: ManifestAndWitness) -> Result<(), Error> {
        let plan = work.gc_only.as_ref().ok_or(Error::LogContentionFailure)?;
        let old = &work.base.manifest;
        let new = &latest.manifest;
        if new.next_position() <= old.next_position()
            || new.oldest_position() != old.oldest_position()
            || new.initial_seq_no != old.initial_seq_no
            || new.gc_plan_digest != old.gc_plan_digest
            || new.collected != old.collected
        {
            return Err(Error::LogContentionFailure);
        }
        // Recheck the plan against the new snapshot layout and retain the
        // new tail's own coverage, even if the old plan emptied the log.
        let next = new.with_garbage(plan)?.ok_or(Error::LogContentionFailure)?;
        let mut staging = self.staging.lock().unwrap();
        if !staging.idle() {
            return Err(Error::LogContentionFailure);
        }
        *staging = Staging::new(latest.clone())?;
        work.base = latest;
        work.next = next;
        tracing::debug!(name: "gc_rebase", "adopted a newer tail before reserving retention");
        Ok(())
    }

    async fn publish_work(&self, work: &mut Work) -> Result<ETag, Error> {
        let rejected = match self.install_work(work).await {
            Ok(Some(tag)) => return Ok(tag),
            Ok(None) => true,
            Err(Error::LogContentionFailure) => false,
            Err(err) => return Err(err),
        };
        let Ok(ManifestRefresh::Changed(view)) = Self::refresh(
            &self.throttle,
            &self.storage,
            &self.prefix,
            &work.base.witness,
        )
        .await
        else {
            return Err(Error::LogContentionFailure);
        };
        if rejected
            && work.gc_only.is_some()
            && view.manifest.next_position() > work.base.manifest.next_position()
        {
            // The retiring prefix was already checked. A new base needs
            // a new reservation and plan check. Try the PUT only once more.
            self.rebase_gc(work, *view)?;
            self.reserve_and_install(work)
                .await?
                .ok_or(Error::LogContentionFailure)
        } else {
            // Compaction can advance just the archive pointer.
            let generation = &view.manifest.receipt_archive;
            if generation.is_none() || generation == &work.base.manifest.receipt_archive {
                return Err(Error::LogContentionFailure);
            }
            work.base.manifest.receipt_archive = generation.clone();
            if view.manifest != work.base.manifest {
                return Err(Error::LogContentionFailure);
            }
            crate::metrics::event("publication_rebase");
            work.next.receipt_archive = generation.clone();
            work.base.witness = view.witness;
            self.install_work(work)
                .await?
                .ok_or(Error::LogContentionFailure)
        }
    }

    async fn install_work(&self, work: &mut Work) -> Result<Option<ETag>, Error> {
        let base = &work.base.manifest;
        if work.next.initial_seq_no != base.initial_seq_no {
            crate::writer::complete_before_retirement(
                &self.storage,
                &self.prefix,
                base,
                work.next.oldest_position(),
                self.coverage(base, &work.base.witness),
            )
            .await?;
        }
        self.reserve_and_install(work).await
    }

    async fn reserve_and_install(&self, work: &mut Work) -> Result<Option<ETag>, Error> {
        if work.next.initial_seq_no != work.base.manifest.initial_seq_no {
            let witness = &work.base.witness;
            let cutoff = work.next.oldest_position();
            self.cursor_store()
                .reserve(witness.clone(), cutoff, |latest| {
                    self.rebase_gc(work, latest)
                })
                .await?;
            // A replanner marks the plan before checking our reservation.
            // Check the plan after reserving, including on an archive rebase.
            let bytes = self
                .storage
                .get(&Garbage::path(&self.prefix))
                .await
                .map_err(Arc::new)?;
            let stored = crate::gc::StoredGarbage::decode(&bytes)?;
            if stored.resetting.is_some()
                || work.next.gc_plan_digest.as_deref() != Some(stored.plan.digest()?.as_str())
            {
                return Err(Error::LogContentionFailure);
            }
        }
        self.try_install(Some(&work.base.witness), &work.next).await
    }

    fn cursor_store(&self) -> CursorStore {
        CursorStore::new(
            CursorStoreOptions::default(),
            Arc::clone(&self.storage),
            self.prefix.clone(),
            self.writer.clone(),
        )
    }

    pub fn count_waiters(&self) -> usize {
        // SAFETY(rescrv):  Mutex poisoning.
        let staging = self.staging.lock().unwrap();
        staging.fragments.len()
    }

    pub fn debug_dump(&self) -> String {
        let mut output = "[manifest manager]\n".to_string();
        let staging = self.staging.lock().unwrap();
        output += &format!("next_log_position: {:?}\n", staging.next_log_position);
        output += &format!(
            "next_seq_no_to_assign: {:?}\n",
            staging.next_seq_no_to_assign
        );
        output += &format!("next_seq_no_to_apply: {:?}\n", staging.next_seq_no_to_apply);
        output += &format!("tearing_down: {:?}\n", staging.tearing_down);
        output += &format!("fragments: {}\n", staging.fragments.len());
        output
    }

    /// Initialize the log with an empty manifest.
    #[tracing::instrument(skip(storage))]
    pub async fn initialize(
        options: &LogWriterOptions,
        storage: &Storage,
        prefix: &str,
        writer: &str,
    ) -> Result<(), Error> {
        let initial = Manifest::new_empty(writer);
        Self::initialize_from_manifest(options, storage, prefix, initial).await
    }

    /// Initialize the log with an empty manifest.
    #[tracing::instrument(skip(storage))]
    pub async fn initialize_from_manifest(
        _: &LogWriterOptions,
        storage: &Storage,
        prefix: &str,
        initial: Manifest,
    ) -> Result<(), Error> {
        crate::storage::validate_prefix(prefix)?;
        let payload = initial.encode()?;
        super::create_manifest_object(storage, &crate::manifest::manifest_path(prefix), payload)
            .await?;
        Ok(())
    }

    /// Validate the e_tag against the manifest on object storage.
    pub async fn head(
        _: &ThrottleOptions,
        storage: &Storage,
        prefix: &str,
        e_tag: &ETag,
    ) -> Result<bool, Error> {
        let path = crate::manifest::manifest_path(prefix);
        Ok(storage.confirm_same(&path, e_tag).await.map_err(Arc::new)?)
    }

    /// Load the latest manifest from object storage.
    pub async fn load(
        options: &ThrottleOptions,
        storage: &Storage,
        prefix: &str,
    ) -> Result<Option<(Manifest, ETag)>, Error> {
        super::manifest_load(options, storage, prefix).await
    }

    /// Refresh the latest manifest using a conditional read.
    pub async fn refresh(
        options: &ThrottleOptions,
        storage: &Storage,
        prefix: &str,
        e_tag: &ETag,
    ) -> Result<ManifestRefresh, Error> {
        super::manifest_refresh(options, storage, prefix, e_tag).await
    }

    /// Install a manifest to object storage.
    pub async fn install(&self, current: Option<&ETag>, new: &Manifest) -> Result<ETag, Error> {
        self.try_install(current, new)
            .await?
            .ok_or(Error::LogContentionFailure)
    }

    // None means a definite rejection. A missing ETag or an earlier
    // transport failure leaves publication ambiguous.
    #[tracing::instrument(name = "install", skip(self, new))]
    async fn try_install(
        &self,
        current: Option<&ETag>,
        new: &Manifest,
    ) -> Result<Option<ETag>, Error> {
        let exp_backoff = crate::ExponentialBackoff::from(self.throttle);
        tracing::info!(
            "installing manifest at {} {:?} {:?}",
            self.prefix,
            new.next_position(),
            current,
        );
        let path = crate::manifest::manifest_path(&self.prefix);
        let payload = object_store::PutPayload::from(new.encode()?);
        let options = PutOptions::from(current.map_or(PutMode::Create, ETag::update));
        let mut retry_count = 0;
        loop {
            match self
                .storage
                .put_bytes(&path, payload.clone(), options.clone())
                .await
            {
                Ok(Some(e_tag)) => {
                    return Ok(Some(e_tag));
                }
                Ok(None) => {
                    // Reload the manifest to obtain a witness for the next update.
                    return Err(Error::LogContentionFailure);
                }
                Err(StorageError::AlreadyExists { path: _, source: _ })
                | Err(StorageError::Precondition { path: _, source: _ }) => {
                    tracing::debug!(name: "manifest_conflict", "conditional manifest write rejected");
                    if retry_count == 0 {
                        return Ok(None);
                    }
                    return Err(Error::LogContentionFailure);
                }
                Err(e) => {
                    tracing::error!("error uploading manifest: {e:?}");
                    let backoff = exp_backoff.next();
                    if backoff > Duration::from_secs(60) || retry_count >= 3 {
                        // Force recovery after exhausting the manifest retries.
                        return Err(Error::LogContentionFailure);
                    }
                    tokio::time::sleep(backoff).await;
                }
            }
            retry_count += 1;
        }
    }
}

#[async_trait::async_trait]
impl ManifestPublisher for ManifestManager {
    /// Signal log contention to anyone writing on the manifest.
    fn shutdown(&self) {
        let (fragments, garbage) = {
            let mut staging = self.staging.lock().unwrap();
            staging.tearing_down = true;
            (
                std::mem::take(&mut staging.fragments),
                std::mem::take(&mut staging.garbage),
            )
        };
        for (_, _, tx) in fragments {
            let _ = tx.send(Some(Error::LogContentionFailure));
        }
        if let Some((_, tx)) = garbage {
            let _ = tx.send(Some(Error::LogContentionFailure));
        }
    }

    async fn recover(&mut self) -> Result<(), Error> {
        let Some(fragment) = self.find_orphan().await? else {
            return Ok(());
        };
        // The refresh is only a hint. The conditional PUT still protects
        // against a writer that wins after our read.
        crate::metrics::event("orphan_recovery");

        crate::writer::notify_dirty(
            self.mark_dirty.as_ref(),
            fragment.start,
            (fragment.limit - fragment.start) as usize,
        )
        .await?;
        match self
            // Orphan bytes do not identify their keys. Cover every shard.
            .publish_descriptor(fragment, u64::MAX)
            .instrument(tracing::debug_span!("recovery_publish"))
            .await
        {
            // Reopen after either outcome to reset staging and check the next slot.
            Ok(_) | Err(Error::LogContentionFailure) => Err(Error::LogContentionRetry),
            Err(err) => Err(err),
        }
    }

    /// Return a possibly-stale version of the manifest.
    async fn manifest_and_witness(&self) -> Result<ManifestAndWitness, Error> {
        let staging = self.staging.lock().unwrap();
        Ok(staging.stable.clone())
    }

    async fn next_fragment_start(&self) -> Result<LogPosition, Error> {
        Ok(self.staging.lock().unwrap().next_log_position)
    }

    /// Assign a timestamp to a record.
    fn assign_timestamp(&self, record_count: usize) -> Option<(FragmentSeqNo, LogPosition)> {
        self.assign_timestamp_if(record_count, None).ok()
    }

    fn assign_timestamp_if(
        &self,
        record_count: usize,
        required_start: Option<LogPosition>,
    ) -> Result<(FragmentSeqNo, LogPosition), Error> {
        let mut staging = self.staging.lock().unwrap();
        let position = staging.next_log_position;
        if required_start.is_some_and(|required| required != position) {
            return Err(Error::LogContentionRetry);
        }
        // A cancelled caller may never observe a rejection or reopen the writer.
        // Leave both cursors unchanged unless the entire reservation succeeds.
        let seq_no = staging.next_seq_no_to_assign;
        let next_seq_no = seq_no.successor().ok_or(Error::LogFull)?;
        let limit = position
            .offset()
            .checked_add(record_count as u64)
            .ok_or(Error::LogFull)?;
        staging.next_log_position = LogPosition::from_offset(limit);
        staging.next_seq_no_to_assign = next_seq_no;
        Ok((seq_no, position))
    }

    /// Given a fragment, add it to the manifest, batch its application and wait for it to apply.
    #[tracing::instrument(skip(self))]
    async fn publish_fragment(
        &self,
        (seq_no, log_position): &(FragmentSeqNo, LogPosition),
        path: &str,
        num_records: u64,
        num_bytes: u64,
        setsum: Setsum,
        required_fragment_start: Option<LogPosition>,
    ) -> Result<LogPosition, Error> {
        if let Some(required_fragment_start) = required_fragment_start {
            if required_fragment_start != *log_position {
                tracing::info!(
                    ?required_fragment_start,
                    assigned_fragment_start = ?log_position,
                    "s3 publish_fragment missed required_fragment_start"
                );
                return Err(Error::LogContentionRetry);
            }
        }
        let fragment = Fragment {
            path: path.to_string(),
            seq_no: *seq_no,
            start: *log_position,
            limit: LogPosition::from_offset(
                log_position
                    .offset()
                    .checked_add(num_records)
                    .ok_or_else(|| Error::CorruptManifest("fragment offset overflow".into()))?,
            ),
            num_bytes,
            setsum,
        };
        self.publish_descriptor(fragment, 0).await
    }

    async fn garbage_applies_cleanly(&self, garbage: &Garbage) -> Result<bool, Error> {
        // A previous collector may have committed the manifest and stopped
        // before deleting the files. Do not clear its pending cleanup.
        let (latest, _) = self.manifest_load().await?.ok_or(Error::UninitializedLog)?;
        Ok(latest.garbage_applied(garbage)? || matches!(latest.with_garbage(garbage), Ok(Some(_))))
    }

    // Given garbage that has already been written to S3, apply the garbage collection to this
    // manifest.
    async fn apply_garbage(&self, garbage: Garbage) -> Result<(), Error> {
        // A saved plan may come from another collector. Snapshot traversal
        // can also outlive several appends. Publication still uses If-Match.
        let digest = garbage.digest()?;
        let local = self.staging.lock().unwrap().planned_gc_digest.as_ref() == Some(&digest);
        let snapshots_changed =
            !garbage.snapshots_to_drop.is_empty() || !garbage.snapshots_to_make.is_empty();
        self.refresh_for_gc(garbage.first_to_keep, !local || snapshots_changed)
            .await?;
        let (current, planned) = {
            let staging = self.staging.lock().unwrap();
            (
                staging.stable.manifest.clone(),
                staging.planned_gc_digest.clone(),
            )
        };
        // A saved plan from a different collector needs independent
        // validation before its deletion list can become authoritative.
        // Committed plans may already have deleted some source snapshots.
        if !current.garbage_applied(&garbage)? && planned.as_ref() != Some(&digest) {
            current.with_garbage(&garbage)?;
            let expected = if garbage.snapshot_only() {
                Some(Garbage::bug_patch_construct_garbage_from_manifest(
                    &current,
                    garbage.fragments_to_drop_limit,
                    garbage.first_to_keep,
                ))
            } else {
                Garbage::new(&current, &(), self, garbage.first_to_keep).await?
            };
            if expected.as_ref() != Some(&garbage) {
                return Err(Error::CorruptGarbage(
                    "saved plan disagrees with the manifest".into(),
                ));
            }
        }
        garbage
            .ensure_replacements(self, current.oldest_position())
            .await?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        // SAFETY(rescrv):  Mutex poisoning.
        {
            let mut staging = self.staging.lock().unwrap();
            if staging.garbage.is_some() {
                return Err(Error::GarbageCollection(
                    "tried collecting garbage twice".to_string(),
                ));
            }
            staging.garbage = Some((garbage, tx));
        }
        self.do_work().await;
        match rx.await {
            Ok(None) => Ok(()),
            Ok(Some(err)) => {
                tracing::error!("Unable to apply garbage: {err}");
                Err(err)
            }
            Err(err) => {
                tracing::error!(
                    "Unable to receive message for garbage application completion: {err}"
                );
                Err(Error::GarbageCollection(format!(
                    "Unable to receive message for garbage application completion: {err}"
                )))
            }
        }
    }

    async fn compute_garbage(
        &self,
        _options: &GarbageCollectionOptions,
        first_to_keep: LogPosition,
    ) -> Result<Option<Garbage>, Error> {
        // The empty plan ETag was read before this check. A peer can
        // advance retention multiple times without advancing the tail.
        // Never install a plan derived from an older lower bound.
        self.refresh_for_gc(first_to_keep, true).await?;
        let stable = self.staging.lock().unwrap().stable.manifest.clone();
        // Route cache hits through snapshot_load so they get the same
        // pointer and layout checks as objects fetched from storage.
        let plan = match Garbage::new(&stable, &(), self, first_to_keep).await {
            Err(Error::ScrubError(error))
                if matches!(*error, crate::ScrubError::MissingSnapshot { .. }) =>
            {
                // A competing collector may have removed the source during
                // traversal. Retry once, only on proof of newer retention.
                self.refresh_for_gc(first_to_keep, true).await?;
                let current = self.latest().manifest;
                if current.oldest_position() <= stable.oldest_position() {
                    return Err(Error::ScrubError(error));
                }
                Garbage::new(&current, &(), self, first_to_keep).await?
            }
            result => result?,
        };
        let digest = plan.as_ref().map(Garbage::digest).transpose()?;
        self.staging.lock().unwrap().planned_gc_digest = digest;
        Ok(plan)
    }

    async fn snapshot_load(&self, pointer: &SnapshotPointer) -> Result<Option<Snapshot>, Error> {
        super::snapshot_load(
            self.throttle,
            &self.storage,
            &self.prefix,
            &self.snapshot_cache,
            pointer,
        )
        .await
    }

    async fn snapshot_load_uncached(
        &self,
        pointer: &SnapshotPointer,
    ) -> Result<Option<Snapshot>, Error> {
        super::snapshot_load(self.throttle, &self.storage, &self.prefix, &(), pointer).await
    }

    async fn snapshot_install(&self, snapshot: &Snapshot) -> Result<SnapshotPointer, Error> {
        install_snapshot(&self.storage, &self.prefix, self.throttle, snapshot).await
    }

    async fn manifest_head(&self, witness: &ManifestWitness) -> Result<bool, Error> {
        let path = crate::manifest::manifest_path(&self.prefix);
        Ok(self
            .storage
            .confirm_same(&path, witness)
            .await
            .map_err(Arc::new)?)
    }

    async fn manifest_load(&self) -> Result<Option<(Manifest, ManifestWitness)>, Error> {
        Self::load(&self.throttle, &self.storage, &self.prefix).await
    }

    fn manifest_target(&self) -> (&Storage, &str) {
        (&self.storage, &self.prefix)
    }

    async fn load_intrinsic_cursor(&self) -> Result<Option<LogPosition>, Error> {
        let witness = self.cursor_store().load(&INTRINSIC_CURSOR).await?;
        Ok(witness.map(|w| w.cursor().position))
    }
}

/////////////////////////////////////////////// tests //////////////////////////////////////////////

#[cfg(test)]
mod tests {

    use crate::interfaces::ManifestPublisher;
    use crate::*;

    use super::*;

    #[tokio::test]
    async fn collection_batched_with_an_append_keeps_the_new_tails_claims() {
        let disk = Arc::new(object_store::memory::InMemory::new());
        let writer = crate::open(disk.clone(), "log")
            .await
            .unwrap()
            .into_low_level();
        writer.append_once("old", vec![1]).await.unwrap();
        let (_, factory) = create_s3_factories(
            Default::default(),
            Default::default(),
            Arc::new(Storage::new(disk)),
            "log".into(),
            "collector".into(),
            Arc::new(()),
            Arc::new(()),
        );
        let manager = factory.open_publisher().await.unwrap();
        manager.record_completed_tail(manager.latest().witness);
        let (seq_no, start) = manager.assign_timestamp(1).unwrap();
        let plan = manager
            .compute_garbage(&Default::default(), start)
            .await
            .unwrap()
            .unwrap();
        let (append, _) = tokio::sync::oneshot::channel();
        manager.push_work(
            Fragment {
                path: unprefixed_fragment_path(seq_no),
                seq_no,
                start,
                limit: start + 1u64,
                num_bytes: 1,
                setsum: Setsum::default(),
            },
            8,
            append,
        );
        let (collect, _) = tokio::sync::oneshot::channel();
        let mut staging = manager.staging.lock().unwrap();
        staging.garbage = Some((plan, collect));
        let work = staging.pull_work(&manager).unwrap();
        assert_eq!(work.notifiers.len(), 2);
        assert!(work.gc_only.is_none());
        assert_eq!(work.next.oldest_position(), start);
        assert_eq!(work.next.receipt_coverage, ReceiptCoverage::Tail(8));
    }

    #[tokio::test]
    async fn gc_refresh_preserves_an_active_reservation() {
        let disk = Arc::new(object_store::memory::InMemory::new());
        let peer = crate::open(disk.clone(), "log")
            .await
            .unwrap()
            .into_low_level();
        let (_, factory) = create_s3_factories(
            Default::default(),
            Default::default(),
            Arc::new(Storage::new(disk)),
            "log".into(),
            "collector".into(),
            Arc::new(()),
            Arc::new(()),
        );
        let manager = factory.open_publisher().await.unwrap();
        let (_, reserved) = manager.assign_timestamp(1).unwrap();
        let before = manager.latest();
        assert_eq!(peer.append(vec![42]).await.unwrap(), reserved);
        assert!(matches!(
            manager
                .compute_garbage(&Default::default(), reserved + 1u64)
                .await,
            Err(Error::Backoff)
        ));
        assert_eq!(manager.latest(), before);
        assert_eq!(
            manager.staging.lock().unwrap().next_log_position,
            reserved + 1u64
        );
    }

    #[tokio::test]
    async fn test_manager_staging() {
        // NOTE(rescrv):  This stest doesn't check writes to storage.  It just tracks the logic of
        // the manager.
        let storage = Arc::new(crate::storage::Storage::in_memory());
        ManifestManager::initialize(
            &LogWriterOptions::default(),
            &storage,
            "prefix",
            "init in test",
        )
        .await
        .unwrap();
        let manager = ManifestManager::new(
            ThrottleOptions::default(),
            SnapshotOptions::default(),
            storage,
            "prefix".to_string(),
            "manager in test".to_string(),
            Arc::new(()),
            Arc::new(()),
        )
        .await
        .unwrap();
        let (d1_tx, mut d1_rx) = tokio::sync::oneshot::channel();
        manager.push_work(
            Fragment {
                path: "path2".to_string(),
                seq_no: FragmentSeqNo::from_u64(2),
                num_bytes: 20,
                start: LogPosition::from_offset(22),
                limit: LogPosition::from_offset(42),
                setsum: Setsum::default(),
            },
            0,
            d1_tx,
        );
        let work = {
            // SAFETY(rescrv):  Mutex poisoning.
            let mut staging = manager.staging.lock().unwrap();
            staging.pull_work(&manager)
        };
        assert!(work.is_none());
        assert!(d1_rx.try_recv().is_err());
        let (d2_tx, mut d2_rx) = tokio::sync::oneshot::channel();
        manager.push_work(
            Fragment {
                path: "path1".to_string(),
                seq_no: FragmentSeqNo::from_u64(1),
                num_bytes: 30,
                start: LogPosition::from_offset(1),
                limit: LogPosition::from_offset(22),
                setsum: Setsum::default(),
            },
            0,
            d2_tx,
        );
        let work = {
            // SAFETY(rescrv):  Mutex poisoning.
            let mut staging = manager.staging.lock().unwrap();
            staging.pull_work(&manager).unwrap()
        };
        // pretend to install the manifest....
        // now finish work
        for n in work.notifiers {
            n.send(None).unwrap();
        }
        assert!(d1_rx.try_recv().is_ok());
        assert!(d2_rx.try_recv().is_ok());
        let staging = manager.staging.lock().unwrap();
        assert!(staging.fragments.is_empty());
        assert_eq!(
            Manifest {
                gc_plan_digest: None,
                receipt_coverage: crate::ReceiptCoverage::Clean,
                receipt_archive: None,
                writer: "init in test".to_string(),
                setsum: Setsum::default(),
                collected: Setsum::default(),
                acc_bytes: 0,
                snapshots: vec![],
                fragments: vec![],
                initial_offset: None,
                initial_seq_no: None,
            },
            work.base.manifest
        );
        assert_eq!(
            Manifest {
                gc_plan_digest: None,
                receipt_coverage: crate::ReceiptCoverage::Clean,
                receipt_archive: None,
                writer: "manager in test".to_string(),
                setsum: Setsum::default(),
                collected: Setsum::default(),
                acc_bytes: 50,
                snapshots: vec![],
                fragments: vec![
                    Fragment {
                        path: "path1".to_string(),
                        seq_no: FragmentSeqNo::from_u64(1),
                        num_bytes: 30,
                        start: LogPosition::from_offset(1),
                        limit: LogPosition::from_offset(22),
                        setsum: Setsum::default(),
                    },
                    Fragment {
                        path: "path2".to_string(),
                        seq_no: FragmentSeqNo::from_u64(2),
                        num_bytes: 20,
                        start: LogPosition::from_offset(22),
                        limit: LogPosition::from_offset(42),
                        setsum: Setsum::default(),
                    }
                ],
                initial_offset: None,
                initial_seq_no: None,
            },
            work.next
        );
        assert_eq!(None, work.snapshot);
    }

    #[tokio::test]
    async fn test_head_returns_true_for_matching_etag() {
        let storage = crate::storage::Storage::in_memory();
        let prefix = "test-head-matching";
        let throttle_options = crate::ThrottleOptions::default();

        let manifest = Manifest::new_empty("test-writer");

        ManifestManager::initialize_from_manifest(
            &crate::LogWriterOptions::default(),
            &storage,
            prefix,
            manifest,
        )
        .await
        .unwrap();

        let (_loaded_manifest, etag) = ManifestManager::load(&throttle_options, &storage, prefix)
            .await
            .unwrap()
            .unwrap();

        let result = ManifestManager::head(&throttle_options, &storage, prefix, &etag)
            .await
            .unwrap();
        assert!(result, "head should return true for matching etag");
    }

    #[tokio::test]
    async fn test_head_returns_error_for_nonexistent_manifest() {
        let storage = crate::storage::Storage::in_memory();
        let prefix = "test-head-nonexistent";
        let throttle_options = crate::ThrottleOptions::default();

        let fake_etag = crate::storage::ETag("fake-etag".to_string());

        let result = ManifestManager::head(&throttle_options, &storage, prefix, &fake_etag).await;
        assert!(
            result.is_err(),
            "head should return error for nonexistent manifest"
        );
    }

    #[tokio::test]
    async fn test_head_returns_false_for_non_matching_etag() {
        let storage = crate::storage::Storage::in_memory();
        let prefix = "test-head-non-matching";
        let throttle_options = crate::ThrottleOptions::default();

        let manifest = Manifest::new_empty("test-writer");

        ManifestManager::initialize_from_manifest(
            &crate::LogWriterOptions::default(),
            &storage,
            prefix,
            manifest,
        )
        .await
        .unwrap();

        let fake_etag = crate::storage::ETag("fake-etag-wont-match".to_string());

        let result = ManifestManager::head(&throttle_options, &storage, prefix, &fake_etag)
            .await
            .unwrap();
        assert!(!result, "head should return false for non-matching etag");
    }

    #[tokio::test]
    async fn test_load_intrinsic_cursor_returns_none_when_absent() {
        let storage = Arc::new(crate::storage::Storage::in_memory());
        let prefix = "test-load-intrinsic-none";
        ManifestManager::initialize(
            &LogWriterOptions::default(),
            &storage,
            prefix,
            "test-writer",
        )
        .await
        .unwrap();
        let manager = ManifestManager::new(
            ThrottleOptions::default(),
            SnapshotOptions::default(),
            Arc::clone(&storage),
            prefix.to_string(),
            "test-writer".to_string(),
            Arc::new(()),
            Arc::new(()),
        )
        .await
        .unwrap();

        let result = manager.load_intrinsic_cursor().await.unwrap();
        assert!(
            result.is_none(),
            "load_intrinsic_cursor should return None before any cursor is set"
        );
        println!("load_intrinsic_cursor_returns_none_when_absent: passed");
    }

    #[tokio::test]
    async fn test_load_intrinsic_cursor_returns_position_after_update() {
        let storage = Arc::new(crate::storage::Storage::in_memory());
        let prefix = "test-load-intrinsic-after";
        ManifestManager::initialize(
            &LogWriterOptions::default(),
            &storage,
            prefix,
            "test-writer",
        )
        .await
        .unwrap();
        let manager = ManifestManager::new(
            ThrottleOptions::default(),
            SnapshotOptions::default(),
            Arc::clone(&storage),
            prefix.to_string(),
            "test-writer".to_string(),
            Arc::new(()),
            Arc::new(()),
        )
        .await
        .unwrap();

        // Set up the cursor via the CursorStore (same path update_intrinsic_cursor uses).
        let cursor_store = CursorStore::new(
            CursorStoreOptions::default(),
            Arc::clone(&storage),
            prefix.to_string(),
            "test-writer".to_string(),
        );
        cursor_store
            .init(
                &CursorName::new("compaction").unwrap(),
                Cursor {
                    position: LogPosition::from_offset(77),
                    epoch_us: 999,
                    writer: "test-writer".to_string(),
                },
            )
            .await
            .unwrap();

        let result = manager.load_intrinsic_cursor().await.unwrap();
        assert_eq!(
            result,
            Some(LogPosition::from_offset(77)),
            "load_intrinsic_cursor should return the cursor position"
        );
        println!("load_intrinsic_cursor_returns_position_after_update: passed");
    }
}
