//! Independent keys can share one fragment. Individual retries race that upload
//! at the same slot, so a partial set of claims survives a writer crash.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::{future::try_join_all, StreamExt};
use uuid::Uuid;

use super::{hash, hot, Member, Publication, Receipt, Row, Turn};

use crate::{Error, LogPosition, ManifestManager, ManifestManagerFactory, Profile, S3LogWriter};

// Bound concurrent requests regardless of the number of records.
const RECEIPT_CONCURRENCY: usize = 16;
// Admission and receipt selection are independent of request concurrency.
const WIDE_BATCH_MIN: usize = 17;
pub(super) const SHARED_MIN_PAGES: usize = 16;

// A stale primary costs two extra requests (failed PUT and GET). Reading
// first costs one. With 48 independent keys a peer touches about 34 of
// 64 primaries, just over half. Fragment size is only a hint.
const REFRESH_AFTER_RECORDS: u64 = 48;

struct Candidate {
    input: usize,
    key_hash: String,
    payload: String,
}

impl Candidate {
    fn member(&self, group: &Receipt, index: u32, shared: bool) -> Receipt {
        Receipt {
            payload: self.payload.clone(),
            upload_id: *Uuid::new_v4().as_bytes(),
            member: Some(Member {
                upload_id: group.upload_id,
                index,
                shared,
            }),
            ..group.clone()
        }
    }
}

// Keep members of the same upload adjacent even when the caller alternates
// between more groups than the cache holds. Only the indices and borrowed
// claims outlive a lookup. Missing groups still require per-key recovery.
async fn resolve_existing<'a>(
    writer: &S3LogWriter,
    rows: impl Iterator<Item = (usize, &'a Candidate, &'a Row)>,
    positions: &mut [Option<LogPosition>],
) -> Result<(), Error> {
    let mut groups = BTreeMap::new();
    for (i, key, row) in rows {
        match row {
            Row::Pending(receipt) => {
                if let Some(member) = receipt.member.as_ref().filter(|m| m.shared) {
                    groups
                        .entry(member.upload_id)
                        .or_insert_with(Vec::new)
                        .push((i, key, receipt));
                }
            }
            Row::Committed(digest, position) if digest == &key.payload => {
                positions[i] = Some(*position)
            }
            Row::Committed(..) => return Err(Error::IdempotencyConflict),
        }
    }
    for members in groups.into_values() {
        for (i, key, receipt) in members {
            positions[i] = writer
                .group_position(&key.key_hash, &key.payload, receipt)
                .await?;
            if positions[i].is_none() {
                break;
            }
        }
    }
    Ok(())
}

struct Claim {
    key: Candidate,
    receipt: Row,
    tag: Arc<hot::Page>,
}

// Touch each immutable page at most once per pass. Restore input order
// before assigning slots to the keys still missing from the archive.
async fn resolve_archived(
    writer: &S3LogWriter,
    keys: &mut Vec<Candidate>,
    positions: &mut [Option<LogPosition>],
) -> Result<(), Error> {
    keys.sort_unstable_by(|a, b| a.key_hash.cmp(&b.key_hash));
    for key in keys.iter() {
        positions[key.input] = writer.archived(&key.key_hash, &key.payload).await?;
    }
    keys.retain(|key| positions[key.input].is_none());
    keys.sort_unstable_by_key(|key| key.input);
    Ok(())
}

fn groups(keys: &[Candidate]) -> Vec<Vec<usize>> {
    let mut shards = BTreeMap::<u8, Vec<usize>>::new();
    for (i, key) in keys.iter().enumerate() {
        shards.entry(hot::shard(&key.key_hash)).or_default().push(i);
    }
    shards.into_values().collect()
}

// Only unresolved receipts need the per-key recovery protocol.
async fn completed(
    writer: &S3LogWriter,
    keys: &[Candidate],
) -> Result<Vec<Option<LogPosition>>, Error> {
    let factory = &writer.new_manifest_publisher;
    let mut positions = vec![None; keys.len()];
    let mut existing = Vec::new();
    for chunk in groups(keys).chunks(RECEIPT_CONCURRENCY) {
        let loaded = try_join_all(chunk.iter().map(|indices| async {
            let hashes: Vec<_> = indices.iter().map(|&i| keys[i].key_hash.as_str()).collect();
            writer
                .keyed()
                .hot
                .read(&factory.storage, &factory.prefix, &hashes)
                .await
        }))
        .await?;
        for (indices, pages) in chunk.iter().zip(loaded) {
            for (&i, page) in indices.iter().zip(pages) {
                if let Some(page) = page {
                    existing.push((i, page));
                }
            }
        }
    }
    let rows = existing.iter().map(|(i, page)| {
        let key = &keys[*i];
        (*i, key, &page.body.rows[&key.key_hash])
    });
    resolve_existing(writer, rows, &mut positions).await?;
    Ok(positions)
}

// A stale batch can claim keys already retired by another writer. Only
// remove archive hits, sharing one conditional update per affected page.
async fn retire_archived_claims(
    writer: &S3LogWriter,
    claims: &[Claim],
    positions: &mut [Option<LogPosition>],
) -> Result<bool, Error> {
    let mut pages = BTreeMap::new();
    let mut conflict = false;
    for claim in claims {
        let key = &claim.key;
        match writer.archived(&key.key_hash, &key.payload).await {
            Ok(None) => continue,
            Ok(Some(at)) => positions[key.input] = Some(at),
            // Still clean up other archived members of a conflicting batch.
            Err(Error::IdempotencyConflict) => conflict = true,
            Err(err) => return Err(err),
        }
        let (_, keys) = pages
            .entry(&claim.tag.path)
            .or_insert_with(|| (&claim.tag, Vec::new()));
        keys.push(key.key_hash.clone());
    }
    if pages.is_empty() {
        return Ok(false);
    }
    let store = &writer.new_manifest_publisher.storage;
    futures::stream::iter(pages.into_values())
        .for_each_concurrent(RECEIPT_CONCURRENCY, |(page, keys)| async move {
            // As with a solo retry, compaction can finish interrupted cleanup.
            let _ = page.retire(store, &keys).await;
        })
        .await;
    if conflict {
        return Err(Error::IdempotencyConflict);
    }
    Ok(true)
}

// Group by page for each phase. A peer can finish one member between the
// claim and the update, so complete every other row before reconciling.
async fn update_claims(writer: &S3LogWriter, claims: &mut [Claim]) -> Result<bool, Error> {
    let mut groups = BTreeMap::<String, Vec<&mut Claim>>::new();
    for claim in claims {
        if claim.tag.body.rows.get(&claim.key.key_hash) != Some(&claim.receipt) {
            groups
                .entry(claim.tag.path.clone())
                .or_default()
                .push(claim);
        }
    }
    let mut groups: Vec<_> = groups.into_values().collect();
    let mut ok = true;
    for chunk in groups.chunks_mut(RECEIPT_CONCURRENCY) {
        let saved = try_join_all(chunk.iter_mut().map(|group| async {
            let rows: Vec<_> = group
                .iter()
                .map(|c| {
                    (
                        c.key.key_hash.as_str(),
                        &c.tag.body.rows[&c.key.key_hash],
                        &c.receipt,
                    )
                })
                .collect();
            let tags = writer
                .keyed()
                .hot
                .update(&writer.new_manifest_publisher.storage, &group[0].tag, &rows)
                .await?;
            let mut ok = true;
            for (claim, tag) in group.iter_mut().zip(tags) {
                if let Some(tag) = tag {
                    claim.tag = tag;
                } else {
                    ok = false;
                }
            }
            Ok::<_, Error>(ok)
        }))
        .await?;
        ok &= !saved.contains(&false);
    }
    Ok(ok)
}

impl S3LogWriter {
    /// Append records with independent idempotency keys, returning positions
    /// in input order. Each pair can be retried with [Self::append_once].
    ///
    /// New keys normally share a fragment, even when mixed with completed
    /// keys. A fresh batch can also share an immutable receipt until
    /// compaction. Identical pairs return the same position. Pending claims or
    /// contention can split the batch. An error may leave some records durable.
    /// Retry with the same keys and bytes. For atomic batches use
    /// [Self::append_many_once] instead.
    pub async fn append_keyed<K: AsRef<str>>(
        &self,
        entries: Vec<(K, Vec<u8>)>,
    ) -> Result<Vec<LogPosition>, Error> {
        let _timer = crate::metrics::timer("append_keyed");
        let _permit = self.admit().await?;
        let _guard = self.keyed().gate.lock().await;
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
        u32::try_from(entries.len()).map_err(|_| Error::Overflow("record count".into()))?;
        let mut keys = Vec::with_capacity(entries.len());
        for (input, (key, data)) in entries.iter().enumerate() {
            u32::try_from(data.len()).map_err(|_| Error::Overflow("record length".into()))?;
            let key_hash = hash(key.as_bytes());
            keys.push(Candidate {
                input,
                key_hash,
                payload: hash(data),
            });
        }
        let mut positions = vec![None; entries.len()];
        let mut checked = self.receipt_index().await?;
        if checked.is_some() {
            resolve_archived(self, &mut keys, &mut positions).await?;
        }
        let (mut recent, mut candidates): (Vec<_>, Vec<_>) = {
            let mut hints = self.hints();
            keys.into_iter()
                .partition(|key| hints.touch_recent(&key.key_hash))
        };
        // The local history is a hint. Verify every payload against storage
        // before removing a recent key from the proposed fragment.
        for (key, at) in recent.iter().zip(completed(self, &recent).await?) {
            positions[key.input] = at;
        }
        recent.retain(|key| positions[key.input].is_none());
        if !recent.is_empty() {
            // Compaction can retire recent rows without updating this
            // writer's archive view. Check the new generation for both
            // sets before considering recovery one record at a time.
            self.refresh_generation().await?;
            checked = self.receipt_index().await?;
            resolve_archived(self, &mut recent, &mut positions).await?;
            if !recent.is_empty() {
                return Ok(None);
            }
            resolve_archived(self, &mut candidates, &mut positions).await?;
        }
        if candidates.is_empty() {
            return Ok(positions.into_iter().collect());
        }

        let wide = candidates.len() >= WIDE_BATCH_MIN;
        let started;
        let mut manager = if wide {
            self.admit_claim().await;
            let prepared = turn.join_wide(self).await;
            started = std::time::Instant::now();
            // A stale wide retry can otherwise rewrite every page just to
            // remove the same rows again.
            match prepared {
                Some(manager) => manager,
                None => factory.open_publisher().await?,
            }
        } else {
            // Peers ahead of us often finish shared keys. Probe them in
            // parallel with the tail GET and the final admission check.
            let prepared = turn
                .join_with(self, 0, || async {
                    tokio::try_join!(factory.open_publisher(), completed(self, &candidates))
                })
                .await;
            started = std::time::Instant::now();
            if let Some(read) = prepared {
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
                factory.open_publisher().await?
            }
        };
        let manifest = manager.latest().manifest;
        if manifest.receipt_archive != checked {
            checked = manifest.receipt_archive.clone();
            self.observe_generation(checked.clone());
            resolve_archived(self, &mut candidates, &mut positions).await?;
            if candidates.is_empty() {
                return Ok(positions.into_iter().collect());
            }
        }
        let mut stale = false;
        let mut group = Receipt::pending(String::new(), &manifest, candidates.len())?;
        let mut claims = Vec::with_capacity(candidates.len());
        let groups = groups(&candidates);
        // Keep small, concentrated or oversized batches on page completion.
        let eligible = wide
            && groups.len() >= SHARED_MIN_PAGES
            && candidates.len() <= super::archive::MAX_GROUP_MEMBERS;
        let refresh_primary = eligible
            && turn.waited
            && manifest.fragments.last().is_some_and(|f| {
                f.limit.offset().saturating_sub(f.start.offset()) >= REFRESH_AFTER_RECORDS
            });
        let proposed: Vec<_> = candidates
            .iter()
            .enumerate()
            .map(|(i, k)| Row::Pending(k.member(&group, i as u32, eligible)))
            .collect();
        let mut tags = vec![None; candidates.len()];
        let mut direct = wide;
        let mut shared = eligible;
        for chunk in groups.chunks(RECEIPT_CONCURRENCY) {
            let saved = try_join_all(chunk.iter().map(|indices| async {
                let rows: Vec<_> = indices
                    .iter()
                    .map(|&i| (candidates[i].key_hash.as_str(), &proposed[i]))
                    .collect();
                self.keyed()
                    .hot
                    .claim(&factory.storage, &factory.prefix, &rows, refresh_primary)
                    .await
            }))
            .await?;
            for (indices, claimed) in chunk.iter().zip(saved) {
                // A reload requires the archive check below. Inserting all
                // rows still preserves the proposed membership and indices.
                direct &= claimed.primary == hot::PrimaryClaim::Direct;
                shared &= claimed.primary != hot::PrimaryClaim::Incomplete;
                for (&i, tag) in indices.iter().zip(claimed.pages) {
                    tags[i] = Some(tag);
                }
            }
        }
        let mut existing = Vec::new();
        for ((key, receipt), tag) in candidates.into_iter().zip(proposed).zip(tags) {
            self.remember_key(key.key_hash.clone());
            let tag = tag.ok_or(Error::InvalidReceipt)?;
            let row = &tag.body.rows[&key.key_hash];
            if row == &receipt {
                claims.push(Claim { key, receipt, tag });
            } else {
                existing.push((key, tag));
            }
        }
        if !existing.is_empty() {
            let rows = existing
                .iter()
                .map(|(key, page)| (key.input, key, &page.body.rows[&key.key_hash]));
            resolve_existing(self, rows, &mut positions).await?;
            if existing
                .iter()
                .any(|(key, _)| positions[key.input].is_none())
            {
                if self.options.profile != Profile::MultiWriter || claims.len() < 2 {
                    return Ok(None);
                }
                for (key, _) in existing {
                    if positions[key.input].is_none() {
                        let (name, data) = entries[key.input];
                        positions[key.input] = Some(
                            self.append_many_once_inner(name, vec![data.to_vec()], turn)
                                .await?,
                        );
                    }
                }
            }
            stale = self.options.profile == Profile::MultiWriter
                && positions.iter().flatten().any(|at| *at >= group.position);
            if !stale {
                // Correct every shifted row before the upload. A concurrent
                // solo retry still uses the original upload ID and slot.
                for (i, claim) in claims.iter_mut().enumerate() {
                    let Row::Pending(receipt) = &mut claim.receipt else {
                        return Err(Error::InvalidReceipt);
                    };
                    receipt.member.as_mut().ok_or(Error::InvalidReceipt)?.index = i as u32;
                }
                if !update_claims(self, &mut claims).await? {
                    return Ok(None);
                }
            }
        }
        if claims.is_empty() {
            return Ok(positions.into_iter().collect());
        }

        // For wide batches the keyed gate keeps each cached primary fixed
        // from before the manifest read until its claim. A direct write
        // proves absence at that read: pages survive retirement and every
        // removal advances the counter. Fragment creation guards the slot.
        if !direct {
            stale |= self.refresh_claim(&mut manager).await?;
        }
        if self.receipt_index().await? != checked
            && retire_archived_claims(self, &claims, &mut positions).await?
        {
            // A fully archived retry is done. Mixed batches still have
            // pending claims and must reconcile them individually.
            return Ok(positions.into_iter().collect());
        }
        let records: Vec<_> = claims.iter().map(|c| entries[c.key.input].1).collect();
        // Moving the batch changes only its slot and upload identity.
        let shards = claims
            .iter()
            .fold(0, |mask, c| mask | (1u64 << hot::shard(&c.key.key_hash)));
        let mut attempts = 0;
        let view = loop {
            let conflict = if stale {
                stale = false;
                Some(manager.latest())
            } else {
                match self
                    .publish_once(&mut manager, &group, &records, shards, attempts)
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
        let completed_tail = view.witness.clone();
        self.observe_keyed_publication(view);
        self.finish_claim(started, attempts);

        let complete_together = shared && attempts == 0;
        let end = group.position + claims.len();
        for (index, claim) in claims.iter_mut().enumerate() {
            let at = group.position + index;
            positions[claim.key.input] = Some(at);
            if !complete_together {
                claim.receipt = Row::Committed(claim.key.payload.clone(), at);
            }
        }
        // The manifest is durable. Hand the next slot to a peer while
        // committing these receipts. An overlapping retry can help.
        let commit = async {
            if complete_together {
                self.complete_group(
                    &group,
                    claims
                        .iter()
                        .map(|c| (c.key.key_hash.as_str(), c.key.payload.as_str())),
                )
                .await?;
                // Release the page references before updating the cache.
                drop(claims);
                self.keyed().hot.complete_group(&group.upload_id);
            } else if !update_claims(self, &mut claims).await? {
                return Ok(None);
            }
            manager.record_completed_tail(completed_tail);
            Ok(positions.into_iter().collect())
        };
        let (result, ()) = tokio::join!(commit, turn.release(self));
        if wide && turn.alone && attempts == 0 && matches!(result, Ok(Some(_))) {
            self.hints().admission.solo_tail = Some(end);
        }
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
            None => self.new_manifest_publisher.open_publisher().await?.latest(),
        };
        if group.position < latest.manifest.oldest_position()
            || group.position >= latest.manifest.next_position()
        {
            return Ok(None);
        }
        // Only a different published upload fences both the batch and
        // every independent retry. Otherwise reconcile keys separately.
        let (slot, current) = match self.read_slot(&latest.manifest, group).await {
            Err(Error::IdempotencyExpired | Error::CorruptManifest(_)) => return Ok(None),
            result => result?,
        };
        let winner = slot.upload_id;
        if winner == group.upload_id
            || claims
                .iter()
                .any(|c| matches!(&c.receipt, Row::Pending(r) if r.upload_id == winner))
        {
            return Ok(None);
        }
        drop(slot);
        // Verify the immutable winner before joining the queue. Peers
        // can read it concurrently without holding up later publishers.
        let current = match turn
            .join_with(self, 1, || self.new_manifest_publisher.open_publisher())
            .await
        {
            Some(read) => read?.latest(),
            None => current,
        };
        let moved = Receipt::pending(String::new(), &current.manifest, claims.len())?;
        // A partial move is recoverable one key at a time. Never upload
        // the new batch unless every conditional update succeeded.
        for (index, claim) in claims.iter_mut().enumerate() {
            claim.receipt = Row::Pending(claim.key.member(&moved, index as u32, false));
        }
        if !update_claims(self, claims).await? {
            return Ok(None);
        }
        Ok(Some((manager.fork_at(current)?, moved)))
    }
}
