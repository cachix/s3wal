//! Independent keys can share one fragment. Individual retries race that upload
//! at the same slot, so a partial set of claims survives a writer crash.

use std::collections::HashMap;

use futures::future::try_join_all;
use uuid::Uuid;

use super::{hash, Member, Publication, Receipt, Turn};
use crate::storage::{ETag, PutMode, Storage};
use crate::{Error, LogPosition, ManifestManager, Profile, S3LogWriter};

// Bound concurrent requests regardless of the number of records.
const RECEIPT_CONCURRENCY: usize = 16;

struct Candidate {
    input: usize,
    key_hash: String,
    path: String,
    payload: String,
}

impl Candidate {
    fn member(&self, group: &Receipt, index: u32) -> Receipt {
        Receipt {
            payload: self.payload.clone(),
            upload_id: *Uuid::new_v4().as_bytes(),
            member: Some(Member {
                upload_id: group.upload_id,
                index,
            }),
            ..group.clone()
        }
    }

    async fn completed(&self, storage: &Storage) -> Result<Option<LogPosition>, Error> {
        let Some((receipt, _)) = Receipt::load(storage, &self.path).await? else {
            return Ok(None);
        };
        if !receipt.committed {
            return Ok(None);
        }
        if receipt.payload != self.payload {
            return Err(Error::IdempotencyConflict);
        }
        Ok(Some(receipt.position))
    }
}

struct Claim {
    key: Candidate,
    receipt: Receipt,
    tag: ETag,
}

// A pending receipt must go through the ordinary per-key recovery protocol.
async fn resolve_completed(
    storage: &Storage,
    keys: &[Candidate],
    positions: &mut [Option<LogPosition>],
) -> Result<bool, Error> {
    for chunk in keys.chunks(RECEIPT_CONCURRENCY) {
        let loaded = try_join_all(chunk.iter().map(|key| key.completed(storage))).await?;
        for (key, at) in chunk.iter().zip(loaded) {
            let Some(at) = at else { return Ok(false) };
            positions[key.input] = Some(at);
        }
    }
    Ok(true)
}

impl Claim {
    async fn update(&mut self, storage: &Storage) -> Result<bool, Error> {
        let Some(tag) = self
            .receipt
            .save(storage, &self.key.path, self.tag.update())
            .await?
        else {
            return Ok(false);
        };
        self.tag = tag;
        Ok(true)
    }

    // Removing existing keys can shift the proposed index. Keep the slot
    // and both upload IDs fixed so a racing solo retry remains fenced.
    async fn set_index(&mut self, storage: &Storage, index: u32) -> Result<bool, Error> {
        let member = self.receipt.member.as_mut().ok_or(Error::InvalidReceipt)?;
        if member.index == index {
            return Ok(true);
        }
        member.index = index;
        self.update(storage).await
    }
}

impl S3LogWriter {
    /// Append records with independent idempotency keys, returning positions
    /// in input order. Each pair can be retried with [Self::append_once].
    ///
    /// New keys normally share a fragment, even when mixed with completed
    /// keys. Identical pairs return the same position. Pending claims or
    /// contention can split the batch. An error may leave some records durable.
    /// Retry with the same keys and bytes. For atomic batches use
    /// [Self::append_many_once] instead.
    pub async fn append_keyed<K: AsRef<str>>(
        &self,
        entries: Vec<(K, Vec<u8>)>,
    ) -> Result<Vec<LogPosition>, Error> {
        let _timer = crate::metrics::timer("append_keyed");
        let _permit = self.admit().await?;
        let _guard = self.keyed.gate.lock().await;
        self.append_keyed_inner(entries).await
    }

    pub(in crate::writer) async fn append_keyed_inner<K: AsRef<str>>(
        &self,
        entries: Vec<(K, Vec<u8>)>,
    ) -> Result<Vec<LogPosition>, Error> {
        let mut turn = Turn::default();
        let result = self.drive_keyed(entries, &mut turn).await;
        turn.release(self).await;
        result
    }

    async fn drive_keyed<K: AsRef<str>>(
        &self,
        entries: Vec<(K, Vec<u8>)>,
        turn: &mut Turn,
    ) -> Result<Vec<LogPosition>, Error> {
        if entries.is_empty() {
            return Err(Error::EmptyBatch);
        }
        let mut distinct = HashMap::new();
        let mut order = Vec::with_capacity(entries.len());
        let mut unique = Vec::new();
        for (key, data) in &entries {
            let key = key.as_ref();
            if key.is_empty() {
                return Err(Error::EmptyIdempotencyKey);
            }
            let index = *distinct.entry(key).or_insert(unique.len());
            if index == unique.len() {
                unique.push((key, data.as_slice()));
            } else if unique[index].1 != data {
                return Err(Error::IdempotencyConflict);
            }
            order.push(index);
        }

        if unique.len() > 1 {
            match self.try_keyed_fragment(&unique, turn).await {
                Ok(Some(positions)) => return Ok(order.iter().map(|&i| positions[i]).collect()),
                // Existing receipts remain readable even when a new
                // fragment of this size cannot fit at the tail.
                Ok(None) | Err(Error::LogFull) => (),
                Err(e) => return Err(e),
            }
        }
        // Reconcile each distinct key from its latest durable receipt.
        // An earlier attempt may already have completed some members.
        let mut resolved = Vec::with_capacity(unique.len());
        for ((key, data), &index) in entries.into_iter().zip(&order) {
            if index == resolved.len() {
                resolved.push(
                    self.append_many_once_inner(key.as_ref(), vec![data], turn)
                        .await?,
                );
            }
        }
        Ok(order.into_iter().map(|i| resolved[i]).collect())
    }

    async fn try_keyed_fragment(
        &self,
        entries: &[(&str, &[u8])],
        turn: &mut Turn,
    ) -> Result<Option<Vec<LogPosition>>, Error> {
        let factory = &self.new_manifest_publisher;
        let storage = &factory.storage;
        u32::try_from(entries.len()).map_err(|_| Error::Overflow("record count".into()))?;
        let mut keys = Vec::with_capacity(entries.len());
        for (input, (key, data)) in entries.iter().enumerate() {
            u32::try_from(data.len()).map_err(|_| Error::Overflow("record length".into()))?;
            let key_hash = hash(key.as_bytes());
            keys.push(Candidate {
                input,
                path: format!("{}/idempotency/v1/{key_hash}", factory.prefix),
                key_hash,
                payload: hash(data),
            });
        }
        let mut positions = vec![None; entries.len()];
        let checked = self.receipt_index().await?;
        if checked.is_some() {
            // Touch each immutable page at most once per batch. Restore
            // input order before assigning any new positions.
            keys.sort_unstable_by(|a, b| a.key_hash.cmp(&b.key_hash));
            for key in &keys {
                positions[key.input] = self.archived(&key.key_hash, &key.payload).await?;
            }
            keys.retain(|key| positions[key.input].is_none());
            keys.sort_unstable_by_key(|key| key.input);
        }
        let (recent, mut candidates): (Vec<_>, Vec<_>) = {
            let mut inner = self.inner.lock().unwrap();
            keys.into_iter()
                .partition(|key| inner.touch_recent(&key.key_hash))
        };
        // The local history is a hint. Verify every payload against storage
        // before removing a recent key from the proposed fragment.
        if !resolve_completed(storage, &recent, &mut positions).await? {
            return Ok(None);
        }
        if candidates.is_empty() {
            return Ok(positions.into_iter().collect());
        }

        // Peers ahead of us often finish shared keys. Probe them in
        // parallel with the tail GET and the final admission check.
        let prepared = if candidates.len() <= RECEIPT_CONCURRENCY {
            turn.join_with(self, 0, || async {
                tokio::try_join!(
                    self.claim_manager(),
                    try_join_all(candidates.iter().map(|key| key.completed(storage)))
                )
            })
            .await
        } else {
            turn.join(self, 0).await;
            None
        };
        let started = std::time::Instant::now();
        let mut manager = if let Some(read) = prepared {
            let (manager, completed) = read?;
            for (key, at) in candidates.iter().zip(completed) {
                positions[key.input] = at;
            }
            candidates.retain(|key| positions[key.input].is_none());
            if candidates.is_empty() {
                return Ok(positions.into_iter().collect());
            }
            manager
        } else {
            self.admit_claim().await;
            self.claim_manager().await?
        };
        let mut stale = false;
        let mut group =
            Receipt::pending(String::new(), &manager.latest().manifest, candidates.len())?;
        let mut claims = Vec::with_capacity(candidates.len());
        let mut remaining = candidates.into_iter();
        while !remaining.as_slice().is_empty() {
            let base = claims.len();
            let attempts = remaining
                .by_ref()
                .take(RECEIPT_CONCURRENCY)
                .enumerate()
                .map(|(index, key)| {
                    let receipt = key.member(&group, (base + index) as u32);
                    async move {
                        let tag = receipt.save(storage, &key.path, PutMode::Create).await?;
                        Ok::<_, Error>((key, receipt, tag))
                    }
                });
            let saved = try_join_all(attempts).await?;
            let mut existing = Vec::new();
            for (key, receipt, tag) in saved {
                self.remember_key(key.key_hash.clone());
                match tag {
                    Some(tag) => claims.push(Claim { key, receipt, tag }),
                    None => existing.push(key),
                }
            }
            if !existing.is_empty() {
                if !resolve_completed(storage, &existing, &mut positions).await? {
                    if self.options.profile != Profile::MultiWriter || claims.len() < 2 {
                        return Ok(None);
                    }
                    // A shared key may still be pending in a peer's upload.
                    // Reconcile it without giving up the other claims.
                    for key in existing {
                        if positions[key.input].is_none() {
                            let (name, data) = entries[key.input];
                            positions[key.input] = Some(
                                self.append_many_once_inner(name, vec![data.to_vec()], turn)
                                    .await?,
                            );
                        }
                    }
                }
                // A completed peer at or beyond this slot fences the proposed
                // upload. Moving the group will also correct every index.
                stale |= self.options.profile == Profile::MultiWriter
                    && positions.iter().flatten().any(|at| *at >= group.position);
                if stale {
                    continue;
                }
                // Never upload a compacted fragment until all shifted
                // receipts durably point to the correct record.
                let corrected = try_join_all(
                    claims[base..]
                        .iter_mut()
                        .enumerate()
                        .map(|(i, claim)| claim.set_index(storage, (base + i) as u32)),
                )
                .await?;
                if corrected.contains(&false) {
                    return Ok(None);
                }
            }
        }
        if claims.is_empty() {
            return Ok(positions.into_iter().collect());
        }

        stale |= self.refresh_claim(&mut manager).await?;
        if self.receipt_index().await? != checked {
            let mut retired = false;
            let mut conflict = false;
            for claim in &claims {
                // A conflict on one member must not strand later claims
                // for keys that were also archived while we were writing.
                match self
                    .check_claim(&claim.key.path, &claim.key.key_hash, &claim.key.payload)
                    .await
                {
                    Ok(position) => retired |= position.is_some(),
                    Err(Error::IdempotencyConflict) => conflict = true,
                    Err(err) => return Err(err),
                }
            }
            if conflict {
                return Err(Error::IdempotencyConflict);
            }
            if retired {
                // Reconcile all remaining members from the latest
                // generation or their pending receipts.
                return Ok(None);
            }
        }
        let records: Vec<_> = claims.iter().map(|c| entries[c.key.input].1).collect();
        let mut attempts = 0;
        let view = loop {
            let conflict = if stale {
                stale = false;
                Some(manager.latest())
            } else {
                let (bytes, sum) = crate::fragment::encode_with_id(
                    group.position,
                    &records,
                    group.timestamp,
                    group.upload_id,
                )?;
                match self
                    .publish_once(&mut manager, &group, bytes, sum, claims.len(), attempts)
                    .await?
                {
                    Publication::Published(view) => break view,
                    Publication::Occupied(view) => Some(view),
                    Publication::Retry => None,
                }
            };
            // Bound the extra work before falling back to individual keys.
            attempts += 1;
            if self.options.profile != Profile::MultiWriter
                || attempts == super::CLAIM_ATTEMPTS
                || claims.len() < 2
            {
                return Ok(None);
            }
            let Some(moved) = self
                .move_group(&manager, conflict, &group, &mut claims, turn)
                .await?
            else {
                return Ok(None);
            };
            (manager, group) = moved;
        };
        self.observe_keyed_publication(view);
        self.finish_claim(started, attempts);

        for (index, claim) in claims.iter_mut().enumerate() {
            let at = group.position + index;
            positions[claim.key.input] = Some(at);
            claim.receipt.position = at;
            claim.receipt.committed = true;
            claim.receipt.member = None;
        }
        // The manifest is durable. Hand the next slot to a peer while
        // committing these receipts. An overlapping retry can help.
        let commit = async {
            for chunk in claims.chunks(RECEIPT_CONCURRENCY) {
                let saved = try_join_all(chunk.iter().map(|claim| {
                    claim
                        .receipt
                        .save(storage, &claim.key.path, claim.tag.update())
                }))
                .await?;
                if saved.iter().any(Option::is_none) {
                    // A concurrent retry may have completed a receipt first.
                    return Ok(None);
                }
            }
            Ok(positions.into_iter().collect())
        };
        let (result, ()) = tokio::join!(commit, turn.release(self));
        result
    }

    async fn move_group(
        &self,
        manager: &ManifestManager,
        conflict: Option<crate::ManifestAndWitness>,
        group: &Receipt,
        claims: &mut [Claim],
        turn: &mut Turn,
    ) -> Result<Option<(ManifestManager, Receipt)>, Error> {
        let latest = match conflict {
            Some(view) => view,
            None => self.claim_manager().await?.latest(),
        };
        if group.position < latest.manifest.oldest_timestamp()
            || group.position >= latest.manifest.next_write_timestamp()
        {
            return Ok(None);
        }
        // Only a different published upload fences both the batch and
        // every independent retry. Otherwise reconcile keys separately.
        let (slot, current) = match self.read_slot(&latest.manifest, group).await {
            Err(Error::IdempotencyExpired | Error::CorruptManifest(_)) => return Ok(None),
            result => result?,
        };
        let winner = slot.decoded.upload_id;
        if winner == group.upload_id || claims.iter().any(|c| c.receipt.upload_id == winner) {
            return Ok(None);
        }
        drop(slot);
        // Verify the immutable winner before joining the queue. Peers
        // can read it concurrently without holding up later publishers.
        let current = match turn.join_with(self, 1, || self.claim_manager()).await {
            Some(read) => read?.latest(),
            None => current,
        };
        let moved = Receipt::pending(String::new(), &current.manifest, claims.len())?;
        // A partial move is recoverable one key at a time. Never upload
        // the new batch unless every conditional update succeeded.
        for (index, claim) in claims.iter_mut().enumerate() {
            claim.receipt = claim.key.member(&moved, index as u32);
        }
        let storage = &self.new_manifest_publisher.storage;
        for chunk in claims.chunks_mut(RECEIPT_CONCURRENCY) {
            let updates = try_join_all(chunk.iter_mut().map(|c| c.update(storage))).await?;
            if updates.contains(&false) {
                return Ok(None);
            }
        }
        Ok(Some((manager.fork_at(current)?, moved)))
    }
}
