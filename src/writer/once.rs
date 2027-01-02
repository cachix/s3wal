//! Claims fix the candidate slot before upload. A delayed request can
//! only compete for that slot until a different published fragment wins.

pub(super) mod archive;
mod batch;
pub(super) mod hot;
pub(crate) mod retirement;
pub(super) mod turn;
use hot::Row;
use turn::Turn;

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::time::{Duration, Instant};

use aws_lc_rs::digest::{digest, Context, SHA256};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::now_micros;
use crate::fragment::Decoded;
use crate::interfaces::{ManifestManagerFactory, ManifestPublisher};
use crate::storage::FragmentConflict;
use crate::{
    prefixed_fragment_path, unprefixed_fragment_path, Error, FragmentSeqNo, Limits, LogPosition,
    Manifest, ManifestAndWitness, ManifestManager, S3LogWriter,
};

// Shared by keyed writers and receipt maintenance on this handle. Ordinary
// appends never initialize the queue, caches or admission history.
#[derive(Default)]
pub(super) struct Keyed {
    pub(super) gate: tokio::sync::Mutex<()>,
    pub(super) pending: super::coalesce::Queue,
    pub(super) archive: archive::Archive,
    hot: hot::Hot,
    hints: std::sync::Mutex<Hints>,
}

#[derive(Default)]
struct Hints {
    recent_keys: std::collections::VecDeque<String>,
    admission: Admission,
}

#[derive(Default)]
struct Admission {
    busy: u8,
    // End of this handle's last uncontended wide publication.
    solo_tail: Option<LogPosition>,
    after: Option<Instant>,
    delay: Duration,
}

impl Admission {
    // A winner yields only before its *next* claim. Time spent committing
    // receipts, serving retries or doing application work counts toward it.
    fn finish(&mut self, elapsed: Duration, displaced: bool) {
        self.delay = if displaced {
            (elapsed / 2).min(Duration::from_secs(2))
        } else {
            self.delay / 2
        };
        self.after = Some(Instant::now() + self.delay);
    }
}

enum Publication {
    Published(ManifestAndWitness),
    Occupied(ManifestAndWitness),
    Retry,
}

const CLAIM_ATTEMPTS: usize = 16;
const BATCH: &str = "batch-v1:";

// Scale the retry window with store latency and prior displacements.
// Cap the window before sampling so slow clients stay spread out.
fn slot_backoff(put: Duration, moves: usize, sample: u64) -> Duration {
    if moves == 0 {
        return Duration::ZERO;
    }
    let window = put
        .saturating_mul(1 << moves.min(4))
        .min(Duration::from_millis(250));
    window.mul_f64(sample as f64 / u64::MAX as f64)
}

pub(crate) fn hash(bytes: &[u8]) -> String {
    hex(digest(&SHA256, bytes).as_ref())
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut hex = String::with_capacity(64);
    for byte in bytes {
        write!(hex, "{byte:02x}").unwrap();
    }
    hex
}

// Keep the original single-record digest. The prefix separates batches
// from arbitrary single-record data, even if it encodes the same lengths.
fn payload_hash<'a>(records: impl ExactSizeIterator<Item = &'a [u8]>) -> Result<String, Error> {
    let count = records.len();
    if count == 0 {
        return Err(Error::EmptyBatch);
    }
    u32::try_from(count).map_err(|_| Error::Overflow("record count".into()))?;
    let mut ctx = Context::new(&SHA256);
    for record in records {
        let length =
            u32::try_from(record.len()).map_err(|_| Error::Overflow("record length".into()))?;
        if count == 1 {
            return Ok(hash(record));
        }
        ctx.update(&length.to_be_bytes());
        ctx.update(record);
    }
    Ok(format!("{BATCH}{}", hex(ctx.finish().as_ref())))
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
struct Member {
    upload_id: [u8; 16],
    index: u32,
    // Eligibility is known before claiming. A conflict or crash can
    // still leave this member without a shared completion.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    shared: bool,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    payload: String,
    position: LogPosition,
    slot: FragmentSeqNo,
    timestamp: u64,
    upload_id: [u8; 16],
    // Only present while an independently retryable member is pending.
    // The original upload_id remains available for a standalone retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    member: Option<Member>,
}

async fn load_slot(
    reader: &crate::LogReader,
    manifest: &Manifest,
    receipt: &Receipt,
) -> Result<(Option<Decoded>, ManifestAndWitness), Error> {
    let slot = receipt.slot;
    let position = receipt.position;
    // Publication won the race, possibly via orphan recovery.
    // Compare the entire object, including its upload identity.
    let limits = Limits {
        max_records: Some(1),
        ..Limits::UNLIMITED
    };
    let fragments = reader
        .scan_with_cache(manifest, position, limits, &mut false)
        .await?;
    let fragment = fragments.first().ok_or(Error::InvalidReceipt)?;
    if fragment.start != position || fragment.seq_no != slot {
        return Err(Error::InvalidReceipt);
    }
    // Collection can delete the object between the scan and GET.
    // A stale PUT can also recreate the key with different bytes.
    // Check retention after the GET before interpreting either result.
    let actual = reader.read_bytes(fragment).await;
    let current = reader
        .manifest_and_witness()
        .await?
        .ok_or(Error::UninitializedLog)?;
    if position < current.manifest.oldest_position() {
        return Ok((None, current));
    }
    let actual = actual?;
    let decoded = crate::fragment::decode(&actual, Some(position), true)?;
    fragment.verify_contents(decoded.setsum, decoded.records.len(), actual.len() as u64)?;
    Ok((Some(decoded), current))
}

impl Receipt {
    // Only a different upload proves displacement. A matching ID with
    // contradictory contents must never move the claim to another slot.
    fn winner(
        &self,
        upload_id: [u8; 16],
        timestamp: u64,
        matches_records: impl FnOnce() -> bool,
        member_digest: impl FnOnce(usize) -> Option<String>,
    ) -> Result<Option<LogPosition>, Error> {
        let index = if self.upload_id == upload_id {
            if timestamp != self.timestamp || !matches_records() {
                return Err(Error::InvalidReceipt);
            }
            0
        } else if let Some(member) = self.member.as_ref().filter(|m| m.upload_id == upload_id) {
            let index = member.index as usize;
            if timestamp != self.timestamp || member_digest(index).as_deref() != Some(&self.payload)
            {
                return Err(Error::InvalidReceipt);
            }
            index
        } else {
            return Ok(None);
        };
        // Decoding checked the range and the claim's start.
        Ok(Some(self.position + index))
    }

    fn pending(payload: String, manifest: &Manifest, count: usize) -> Result<Self, Error> {
        let slot = manifest.next_fragment_seq_no().ok_or(Error::LogFull)?;
        slot.successor().ok_or(Error::LogFull)?;
        let position = manifest.next_position();
        if position.offset().checked_add(count as u64).is_none() {
            return Err(Error::LogFull);
        }
        Ok(Self {
            payload,
            position,
            slot,
            timestamp: now_micros(),
            upload_id: *Uuid::new_v4().as_bytes(),
            member: None,
        })
    }
}

impl Hints {
    // Refresh hits so a frequently retried key stays in the bounded history
    // even when each batch adds new keys. Receipts remain authoritative.
    fn touch_recent(&mut self, hash: &str) -> bool {
        let Some(index) = self.recent_keys.iter().position(|key| key == hash) else {
            return false;
        };
        let key = self.recent_keys.remove(index).unwrap();
        self.recent_keys.push_back(key);
        true
    }
}

impl S3LogWriter {
    pub(super) fn keyed(&self) -> &Keyed {
        self.keyed.get_or_init(Box::default)
    }

    fn hints(&self) -> std::sync::MutexGuard<'_, Hints> {
        self.keyed().hints.lock().unwrap()
    }

    /// Append once per nonempty key within this log prefix. Repeating the key
    /// and bytes returns the original position, even across writers and restarts.
    /// Different bytes return [Error::IdempotencyConflict].
    ///
    /// Each key has its own row in a shared receipt page. Throughput can coalesce
    /// concurrent calls on this writer into one fragment. GC retains
    /// completed receipts. Every profile reads a fresh tail before a new
    /// claim. On v6 GC completes winning claims before retirement. A v5
    /// retry may return [Error::IdempotencyExpired]. After an I/O or
    /// contention error retry with the **same key and bytes**.
    pub async fn append_once(&self, key: &str, data: Vec<u8>) -> Result<LogPosition, Error> {
        let _timer = crate::metrics::timer("append_once");
        let _permit = self.admit().await?;
        self.coalesce(key, data).await
    }

    /// Append a nonempty ordered batch atomically under one idempotency key.
    /// Returns the first record's position. Retry with the identical batch.
    /// A one-record batch is interchangeable with [Self::append_once].
    /// Use [Self::append_keyed] if records need independent retries.
    pub async fn append_many_once(
        &self,
        key: &str,
        records: Vec<Vec<u8>>,
    ) -> Result<LogPosition, Error> {
        let _timer = crate::metrics::timer("append_many_once");
        let _permit = self.admit().await?;
        self.append_serialized(key, records).await
    }

    pub(super) async fn append_serialized(
        &self,
        key: &str,
        records: Vec<Vec<u8>>,
    ) -> Result<LogPosition, Error> {
        let _guard = self.keyed().gate.lock().await;
        let mut turn = Turn::standalone();
        let result = self.append_many_once_inner(key, records, &mut turn).await;
        turn.release(self).await;
        result
    }

    pub(super) async fn append_many_once_inner(
        &self,
        key: &str,
        records: Vec<Vec<u8>>,
        turn: &mut Turn,
    ) -> Result<LogPosition, Error> {
        if key.is_empty() {
            return Err(Error::EmptyIdempotencyKey);
        }
        let factory = &self.new_manifest_publisher;
        let storage = &factory.storage;
        let key_hash = hash(key.as_bytes());

        let payload = payload_hash(records.iter().map(Vec::as_slice))?;
        let mut checked = self.receipt_index().await?;
        if let Some(position) = self.archived(&key_hash, &payload).await? {
            return Ok(position);
        }

        // A recent retry can go straight to GET. The hint never authorizes
        // a write or a successful result, even if the receipt is damaged.
        let read_first = self.hints().touch_recent(&key_hash);

        let mut claim = None;
        let mut observed = None;
        let started = Instant::now();
        let mut moves = 0;
        let mut missing = Error::InvalidReceipt;
        if !read_first {
            let read = || async {
                self.admit_claim().await;
                factory.open_publisher().await
            };
            let manager = match turn.join_with(self, 0, read).await {
                Some(prepared) => prepared,
                None => read().await,
            };
            let pending = match manager {
                Ok(manager) => {
                    let manifest = manager.latest().manifest;
                    if manifest.receipt_archive != checked {
                        checked = manifest.receipt_archive.clone();
                        self.observe_generation(checked.clone());
                        if let Some(at) = self.archived(&key_hash, &payload).await? {
                            return Ok(at);
                        }
                    }
                    Receipt::pending(payload.clone(), &manifest, records.len())
                        .map(|r| (manager, r))
                }
                Err(err) => Err(err),
            };
            match pending {
                // A completed key remains readable even at the end of the log.
                Err(Error::LogFull) => missing = Error::LogFull,
                result => {
                    let (mut manager, receipt) = result?;
                    let page = self
                        .keyed()
                        .hot
                        .claim(
                            storage,
                            &factory.prefix,
                            &[(&key_hash, &Row::Pending(receipt.clone()))],
                            false,
                        )
                        .await?
                        .pages
                        .pop()
                        .ok_or(Error::InvalidReceipt)?;
                    if matches!(&page.body.rows[&key_hash],Row::Pending(row) if row == &receipt) {
                        self.refresh_claim(&mut manager).await?;
                        claim = Some((manager, receipt, page));
                    } else {
                        observed = Some((page.body.rows[&key_hash].clone(), page));
                    }
                }
            }
            if let Some((_, _, page)) = &claim {
                if self.receipt_index().await? != checked {
                    // A stale create can follow retirement. Never publish bytes
                    // for a key found in the post-create generation.
                    if let Some(at) = self.check_claim(page, &key_hash, &payload).await? {
                        return Ok(at);
                    }
                }
            }
        }

        // A successful create or move gives us the receipt and its ETag.
        // Fragment creation and manifest CAS fence a stale tail. After a
        // conflict, reload the receipt and reconcile with a fresh manifest.
        for _ in 0..CLAIM_ATTEMPTS {
            let (mut publisher, mut receipt, tag) = if let Some(new) = claim.take() {
                new
            } else {
                let loaded = match observed.take() {
                    Some(row) => Some(row),
                    None => {
                        self.keyed()
                            .hot
                            .find(storage, &factory.prefix, &key_hash)
                            .await?
                    }
                };
                let Some((receipt, tag)) = loaded else {
                    self.refresh_generation().await?;
                    return self.archived(&key_hash, &payload).await?.ok_or(missing);
                };
                let receipt = match receipt {
                    Row::Committed(digest, position) => {
                        if digest != payload {
                            return Err(Error::IdempotencyConflict);
                        }
                        if !read_first {
                            self.remember_key(key_hash);
                        }
                        return Ok(position);
                    }
                    Row::Pending(receipt) => receipt,
                };
                if let Some(at) = self.group_position(&key_hash, &payload, &receipt).await? {
                    return Ok(at);
                }
                let publisher = factory.open_publisher().await?;
                self.observe_generation(publisher.latest().manifest.receipt_archive);
                if let Some(at) = self.check_claim(&tag, &key_hash, &payload).await? {
                    return Ok(at);
                }
                if receipt.payload != payload {
                    return Err(Error::IdempotencyConflict);
                }
                (publisher, receipt, tag)
            };
            turn.join(self, moves).await;
            let view = publisher.latest();
            let manifest = &view.manifest;
            let slot = receipt.slot;
            let position = receipt.position;
            let mut completed_tail = None;
            let published = if position < manifest.next_position() {
                let (matched, current) = if position < manifest.oldest_position() {
                    // Retirement in v6 proves all winning rows were completed.
                    // A shared completion can be archived without changing
                    // this page, so check the group then a fresh archive.
                    if !tag.unchanged(storage, &key_hash).await? {
                        continue;
                    }
                    if let Some(at) = self.retired_answer(&key_hash, &payload, &receipt).await? {
                        return Ok(at);
                    }
                    if manifest.receipt_coverage == crate::ReceiptCoverage::Legacy {
                        return Err(Error::IdempotencyExpired);
                    }
                    if slot >= manifest.initial_seq_no.unwrap_or(FragmentSeqNo::BEGIN) {
                        return Err(Error::InvalidReceipt);
                    }
                    (None, view)
                } else {
                    match self.identify_slot(manifest, &receipt, &records).await {
                        // GC can split a snapshot while leaving this fragment
                        // live. Only retry a bad snapshot if retention advanced.
                        Err(Error::CorruptManifest(_))
                            if self.stream_reader().oldest_position().await?
                                > manifest.oldest_position() =>
                        {
                            continue;
                        }
                        // A peer may have corrected a batch index, moved the
                        // claim, or committed it while we looked up the slot.
                        Err(Error::InvalidReceipt | Error::IdempotencyExpired)
                            if !tag.unchanged(storage, &key_hash).await? =>
                        {
                            continue;
                        }
                        Err(Error::IdempotencyExpired)
                            if manifest.receipt_coverage != crate::ReceiptCoverage::Legacy =>
                        {
                            continue
                        }
                        Err(Error::IdempotencyExpired) => {
                            return self
                                .retired_answer(&key_hash, &payload, &receipt)
                                .await?
                                .ok_or(Error::IdempotencyExpired);
                        }
                        result => result?,
                    }
                };
                let Some(actual_position) = matched else {
                    // A verified different winner or v6 retirement fences late PUTs.
                    // CAS requires this exact pending row, including upload IDs.
                    let moved =
                        Receipt::pending(payload.clone(), &current.manifest, records.len())?;
                    if let Some(tag) = self
                        .keyed()
                        .hot
                        .update(
                            storage,
                            &tag,
                            &[(
                                &key_hash,
                                &tag.body.rows[&key_hash],
                                &Row::Pending(moved.clone()),
                            )],
                        )
                        .await?
                        .pop()
                        .unwrap()
                    {
                        // Start at the tail verified by identify_slot, which
                        // may have advanced since the original lookup.
                        claim = Some((publisher.fork_at(current)?, moved, tag));
                        moves += 1;
                    }
                    continue;
                };
                receipt.position = actual_position;
                current
            } else {
                if position != manifest.next_position()
                    || Some(slot) != manifest.next_fragment_seq_no()
                {
                    return Err(Error::InvalidReceipt);
                }
                match self
                    .publish_once(
                        &mut publisher,
                        &receipt,
                        &records,
                        1u64 << hot::shard(&key_hash),
                        moves,
                    )
                    .await?
                {
                    Publication::Published(view) => {
                        // Only the publisher can certify the whole fragment.
                        // Helping one member must never certify the others.
                        completed_tail = Some(view.witness.clone());
                        view
                    }
                    Publication::Occupied(view) if position < view.manifest.next_position() => {
                        // This slot is already published. Reuse the witness
                        // and our original claim. Both moving and completing
                        // it still require a matching receipt ETag.
                        claim = Some((publisher.fork_at(view)?, receipt, tag));
                        continue;
                    }
                    Publication::Occupied(_) | Publication::Retry => continue,
                }
            };
            self.observe_keyed_publication(published);
            self.finish_claim(started, moves);
            let done = Row::Committed(receipt.payload, receipt.position);
            let update = [(key_hash.as_str(), &tag.body.rows[&key_hash], &done)];
            let commit = self.keyed().hot.update(storage, &tag, &update);
            if turn.finish_single(self, commit).await?[0].is_some() {
                if let Some(witness) = completed_tail {
                    publisher.record_completed_tail(witness);
                }
                self.remember_key(key_hash);
                return Ok(receipt.position);
            }
        }
        Err(Error::LogContentionFailure)
    }

    // A group can finish without changing this page while we read the
    // fragment. Check the group before refreshing the archive so that
    // deleting the group during compaction cannot hide both answers.
    async fn retired_answer(
        &self,
        key: &str,
        payload: &str,
        receipt: &Receipt,
    ) -> Result<Option<LogPosition>, Error> {
        if let Some(at) = self.group_position(key, payload, receipt).await? {
            return Ok(Some(at));
        }
        self.refresh_generation().await?;
        self.archived(key, payload).await
    }

    fn finish_claim(&self, started: Instant, moves: usize) {
        if self.options.profile == crate::Profile::MultiWriter {
            self.hints().admission.finish(started.elapsed(), moves > 0);
        }
    }

    async fn admit_claim(&self) {
        let after = self.hints().admission.after;
        if let Some(after) = after.filter(|t| *t > Instant::now()) {
            tokio::time::sleep_until(after.into()).await;
        }
    }

    fn remember_key(&self, hash: String) {
        const RECENT_KEYS: usize = 256;
        let mut hints = self.hints();
        if hints.touch_recent(&hash) {
            return;
        }
        if hints.recent_keys.len() == RECENT_KEYS {
            hints.recent_keys.pop_front();
        }
        hints.recent_keys.push_back(hash);
    }

    fn observe_keyed_publication(&self, view: ManifestAndWitness) {
        let writer = self.inner.lock().unwrap().writer.clone();
        if let Some(writer) = writer {
            writer.manifest_manager.observe_publication(view);
        }
    }

    async fn identify_slot(
        &self,
        manifest: &Manifest,
        receipt: &Receipt,
        records: &[Vec<u8>],
    ) -> Result<(Option<LogPosition>, ManifestAndWitness), Error> {
        let (slot, current) = self.read_slot(manifest, receipt).await?;
        let matched = receipt.winner(
            slot.upload_id,
            slot.timestamp,
            || slot.records.iter().map(|(_, data)| data).eq(records),
            |i| slot.records.get(i).map(|(_, data)| hash(data)),
        )?;
        Ok((matched, current))
    }

    async fn read_slot(
        &self,
        manifest: &Manifest,
        receipt: &Receipt,
    ) -> Result<(Decoded, ManifestAndWitness), Error> {
        let (slot, current) = load_slot(&self.stream_reader(), manifest, receipt).await?;
        if let Some(slot) = slot {
            Ok((slot, current))
        } else {
            self.observe_keyed_publication(current);
            Err(Error::IdempotencyExpired)
        }
    }

    async fn publish_once(
        &self,
        publisher: &mut ManifestManager,
        receipt: &Receipt,
        records: &[impl AsRef<[u8]>],
        shards: u64,
        moves: usize,
    ) -> Result<Publication, Error> {
        let factory = &self.new_manifest_publisher;
        let storage = &factory.storage;
        let slot = receipt.slot;
        let position = receipt.position;
        let (bytes, sum) = crate::fragment::encode_with_id(
            position,
            records,
            receipt.timestamp,
            receipt.upload_id,
        )?;
        let count = records.len();
        crate::metrics::batch("keyed", count);
        let len = bytes.len() as u64;
        let fragment = prefixed_fragment_path(&factory.prefix, slot);
        let started = (self.options.profile == crate::Profile::MultiWriter).then(Instant::now);
        let conflict = if started.is_some() {
            FragmentConflict::ReconcileReceipt
        } else {
            FragmentConflict::VerifyUpload
        };
        match storage
            .create_fragment(&fragment, bytes, self.fragment_attributes.clone(), conflict)
            .await
        {
            Ok(()) => (),
            Err(Error::LogContentionRetry) => {
                crate::metrics::event("keyed_contention");
                if let Some(started) = started {
                    // The owner may still need to write a snapshot and the
                    // manifest. Allow two observed PUT times, but bound the
                    // delay if the owner crashed or the store is slow.
                    let put = started.elapsed();
                    let delay = (put * 2).min(Duration::from_millis(50));
                    tokio::time::sleep(delay).await;
                    // A change can also be GC. Reconcile from the receipt
                    // without inferring which upload won. Recovery still
                    // uses a conditional write if the ETag matches.
                    match self
                        .stream_reader()
                        .refresh_manifest(&publisher.latest())
                        .await?
                    {
                        crate::ManifestRefresh::Missing => return Err(Error::UninitializedLog),
                        crate::ManifestRefresh::Unchanged => (),
                        crate::ManifestRefresh::Changed(view) => {
                            // Only stagger repeat contenders. Wait before the
                            // fresh lookup, never while holding the next tail.
                            if moves > 0 {
                                let sample = RandomState::new().hash_one(started);
                                let pause = slot_backoff(put, moves, sample);
                                if !pause.is_zero() {
                                    tokio::time::sleep(pause).await;
                                }
                            }
                            return Ok(Publication::Occupied(*view));
                        }
                    }
                }
                // Help publish an orphan before deciding who owns this slot.
                match publisher.recover().await {
                    Ok(()) | Err(Error::LogContentionRetry) => return Ok(Publication::Retry),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
        super::notify_dirty(factory.mark_dirty.as_ref(), position, count).await?;
        if let Some(active) = &self.inner.lock().unwrap().writer {
            publisher.share_tail_with(&active.manifest_manager);
        }
        match publisher
            .publish_descriptor(
                crate::Fragment {
                    seq_no: slot,
                    start: position,
                    limit: position + count,
                    path: unprefixed_fragment_path(slot),
                    num_bytes: len,
                    setsum: sum,
                },
                shards,
            )
            .await
        {
            Ok(_) => (),
            Err(
                Error::LogContentionRetry
                | Error::LogContentionDurable
                | Error::LogContentionFailure,
            ) => {
                // A successful fragment PUT can have landed after GC deleted
                // this slot. Check the persisted boundary before moving or
                // completing any claim, including a claim a peer already moved.
                let Some(current) = self.stream_reader().manifest_and_witness().await? else {
                    return Err(Error::UninitializedLog);
                };
                super::cleanup_retired_fragment(publisher, &current.manifest, slot).await;
                return Ok(Publication::Occupied(current));
            }
            Err(e) => return Err(e),
        }
        Ok(Publication::Published(publisher.latest()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_displaced_winner_builds_an_admission_delay() {
        let mut admission = Admission::default();
        admission.finish(Duration::from_secs(8), false);
        assert!(admission.delay.is_zero());
        admission.finish(Duration::from_millis(100), true);
        assert_eq!(admission.delay, Duration::from_millis(50));
        admission.finish(Duration::from_secs(8), true);
        assert_eq!(admission.delay, Duration::from_secs(2));
        admission.finish(Duration::from_secs(8), false);
        assert_eq!(admission.delay, Duration::from_secs(1));
    }

    #[test]
    fn slot_backoff_scales_with_moves_and_caps_before_sampling() {
        let ms = Duration::from_millis;
        assert_eq!(slot_backoff(ms(10), 0, u64::MAX), Duration::ZERO);
        assert_eq!(slot_backoff(ms(10), 1, u64::MAX), ms(20));
        assert_eq!(slot_backoff(ms(10), 2, u64::MAX), ms(40));
        assert_eq!(slot_backoff(ms(10), 4, u64::MAX), ms(160));
        assert_eq!(slot_backoff(ms(10), 15, u64::MAX), ms(160));
        assert_eq!(slot_backoff(ms(50), 4, u64::MAX), ms(250));
        assert_eq!(slot_backoff(ms(50), 4, u64::MAX / 2), ms(125));
        assert_eq!(slot_backoff(ms(50), 4, 0), Duration::ZERO);
    }
}

#[cfg(test)]
mod decoder_fuzz {
    use super::*;
    use proptest::prelude::*;

    fn mutate(seed: &[u8], offset: usize, noise: &[u8], truncate: bool, crc: bool) -> Vec<u8> {
        let mut bytes = seed[..seed.len() - if crc { 4 } else { 0 }].to_vec();
        let start = offset % bytes.len();
        if truncate {
            bytes.truncate(start)
        }
        for (byte, mask) in bytes[start..].iter_mut().zip(noise) {
            *byte ^= mask;
        }
        if crc {
            bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        }
        bytes
    }

    proptest! {
        // Recompute the trailer to exercise parsers behind the CRC check.
        #[test]
        fn durable_decoders(
            offset in any::<usize>(),
            noise in prop::collection::vec(any::<u8>(), 1..64),
            truncate in any::<bool>(),
        ) {
            let fragment = include_bytes!(
                "../../tests/fixtures/v5/log/Bucket=0000000000000000/FragmentSeqNo=0000000000000002.s3wal"
            );
            let receipt = include_bytes!(
                "../../tests/fixtures/v5/idempotency/claims/09"
            );
            let manifest = include_bytes!("../../tests/fixtures/v5/manifest/MANIFEST");
            let snapshot = include_bytes!(
                "../../tests/fixtures/v5/snapshot/SNAPSHOT.5a049b51816ba62a416706837cf83bad1ee866052fd108cdb1ce919f54d67fb7"
            );
            let change = |bytes: &[u8], crc| mutate(bytes, offset, &noise, truncate, crc);
            let input = change(fragment, true);
            let strict = crate::fragment::decode(&input, None, true);
            let fast = crate::fragment::decode(&input, None, false);
            prop_assert_eq!(strict.is_ok(), fast.is_ok());
            if let (Ok(a), Ok(b)) = (strict, fast) {
                prop_assert_eq!(a.records, b.records);
            }
            let _ = hot::Rows::decode("09", &change(receipt, true));
            let _ = crate::Manifest::decode(&change(manifest, true));
            if let Ok(s) = serde_json::from_slice::<crate::Snapshot>(&change(snapshot, false)) {
                let _ = s.scrub();
            }
        }
    }
}
