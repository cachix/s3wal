//! Independent keys can share one fragment. Individual retries race that upload
//! at the same slot, so a partial set of claims survives a writer crash.

use std::collections::HashMap;

use futures::future::try_join_all;
use uuid::Uuid;

use super::{hash, Member, Receipt};
use crate::storage::{ETag, PutMode, Storage};
use crate::{Error, LogPosition, S3LogWriter};

// Bound concurrent requests regardless of the number of records.
const RECEIPT_CONCURRENCY: usize = 16;

struct Candidate {
    input: usize,
    key_hash: String,
    path: String,
    payload: String,
}

impl Candidate {
    async fn completed(&self, storage: &Storage) -> Result<Option<LogPosition>, Error> {
        let (receipt, _) = Receipt::load(storage, &self.path)
            .await?
            .ok_or(Error::InvalidReceipt)?;
        if receipt.payload != self.payload {
            return Err(Error::IdempotencyConflict);
        }
        Ok(receipt.committed.then_some(receipt.position))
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
    // Removing existing keys can shift the proposed index. Keep the slot
    // and both upload IDs fixed so a racing solo retry remains fenced.
    async fn set_index(&mut self, storage: &Storage, index: u32) -> Result<bool, Error> {
        let member = self.receipt.member.as_mut().ok_or(Error::InvalidReceipt)?;
        if member.index != index {
            member.index = index;
            let Some(tag) = self
                .receipt
                .save(storage, &self.key.path, self.tag.update())
                .await?
            else {
                return Ok(false);
            };
            self.tag = tag;
        }
        Ok(true)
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
            match self.try_keyed_fragment(&unique).await {
                Ok(Some(positions)) => return Ok(order.iter().map(|&i| positions[i]).collect()),
                // Existing receipts remain readable even when a new
                // fragment of this size cannot fit at the tail.
                Ok(None) | Err(Error::LogFull) => (),
                Err(e) => return Err(e),
            }
        }
        // Reconcile pending receipts and publication races at their original
        // slots. Never submit the same key twice within this call.
        let mut resolved = Vec::with_capacity(unique.len());
        for ((key, data), &index) in entries.into_iter().zip(&order) {
            if index == resolved.len() {
                resolved.push(self.append_once(key.as_ref(), data).await?);
            }
        }
        Ok(order.into_iter().map(|i| resolved[i]).collect())
    }

    async fn try_keyed_fragment(
        &self,
        entries: &[(&str, &[u8])],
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
        let (recent, candidates): (Vec<_>, Vec<_>) = {
            let mut inner = self.inner.lock().unwrap();
            keys.into_iter()
                .partition(|key| inner.touch_recent(&key.key_hash))
        };
        let mut positions = vec![None; entries.len()];
        // The local history is a hint. Verify every payload against storage
        // before removing a recent key from the proposed fragment.
        if !resolve_completed(storage, &recent, &mut positions).await? {
            return Ok(None);
        }
        if candidates.is_empty() {
            return Ok(positions.into_iter().collect());
        }

        let manager = self.claim_manager().await?;
        let group = Receipt::pending(String::new(), &manager.latest().manifest, candidates.len())?;
        let mut claims = Vec::with_capacity(candidates.len());
        let mut remaining = candidates.into_iter();
        while !remaining.as_slice().is_empty() {
            let base = claims.len();
            let attempts = remaining
                .by_ref()
                .take(RECEIPT_CONCURRENCY)
                .enumerate()
                .map(|(index, key)| {
                    let receipt = Receipt {
                        payload: key.payload.clone(),
                        upload_id: *Uuid::new_v4().as_bytes(),
                        member: Some(Member {
                            upload_id: group.upload_id,
                            index: (base + index) as u32,
                        }),
                        ..group.clone()
                    };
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
                    return Ok(None);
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

        let records: Vec<_> = claims.iter().map(|c| entries[c.key.input].1).collect();
        let (bytes, sum) = crate::fragment::encode_with_id(
            group.position,
            &records,
            group.timestamp,
            group.upload_id,
        )?;
        let Some(view) = self
            .publish_once(manager, &group, bytes, sum, claims.len())
            .await?
        else {
            return Ok(None);
        };
        self.observe_keyed_publication(view);

        for (index, claim) in claims.iter_mut().enumerate() {
            let at = group.position + index;
            positions[claim.key.input] = Some(at);
            claim.receipt.position = at;
            claim.receipt.committed = true;
            claim.receipt.member = None;
        }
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
    }
}
