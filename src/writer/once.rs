//! Keyed appends use a dedicated fragment. A conditional receipt fixes both the
//! candidate slot and its exact bytes *before* any upload. A delayed request
//! can only target that slot, even if its caller is cancelled or restarted.

use std::sync::Arc;

use aws_lc_rs::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::interfaces::{ManifestManagerFactory, ManifestPublisher};
use crate::storage::{ETag, PutMode, Storage, StorageError};
use crate::{
    now_micros, prefixed_fragment_path, unprefixed_fragment_path, Error, FragmentSeqNo, Limits,
    LogPosition, Manifest, ManifestAndWitness, ManifestManager, S3LogWriter, Setsum,
};

fn hash(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut hex = String::with_capacity(64);
    for byte in digest(&SHA256, bytes).as_ref() {
        write!(hex, "{byte:02x}").unwrap();
    }
    hex
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    payload: String,
    position: LogPosition,
    slot: FragmentSeqNo,
    timestamp: u64,
    upload_id: [u8; 16],
    committed: bool,
}

impl Receipt {
    fn pending(payload: String, manifest: &Manifest) -> Result<Self, Error> {
        let slot = manifest.next_fragment_seq_no().ok_or(Error::LogFull)?;
        slot.successor().ok_or(Error::LogFull)?;
        let position = manifest.next_write_timestamp();
        if position == LogPosition::MAX {
            return Err(Error::LogFull);
        }
        Ok(Self {
            payload,
            position,
            slot,
            timestamp: now_micros(),
            upload_id: *Uuid::new_v4().as_bytes(),
            committed: false,
        })
    }

    async fn load(storage: &Storage, path: &str) -> Result<Option<(Self, ETag)>, Error> {
        match storage.get_with_e_tag(path).await {
            Ok((data, Some(tag))) => {
                let (body, crc) = data.split_last_chunk::<4>().ok_or(Error::InvalidReceipt)?;
                if crc32fast::hash(body) != u32::from_be_bytes(*crc) {
                    return Err(Error::InvalidReceipt);
                }
                let receipt = serde_json::from_slice(body).map_err(|_| Error::InvalidReceipt)?;
                Ok(Some((receipt, tag)))
            }
            Ok((_, None)) => Err(Error::InvalidReceipt),
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(e) => Err(Arc::new(e).into()),
        }
    }

    // A competing caller (or a previous attempt whose response was lost)
    // already updated the receipt. Reload before doing any more work.
    async fn save(
        &self,
        storage: &Storage,
        path: &str,
        mode: PutMode,
    ) -> Result<Option<ETag>, Error> {
        let mut bytes = serde_json::to_vec(self).map_err(|_| Error::InvalidReceipt)?;
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        match storage.put_bytes(path, bytes, mode.into()).await {
            Ok(Some(tag)) => Ok(Some(tag)),
            Ok(None) => Err(Error::InvalidReceipt),
            Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => Ok(None),
            Err(e) => Err(Arc::new(e).into()),
        }
    }
}

impl S3LogWriter {
    /// Append once per nonempty key within this log prefix. Repeating the key
    /// and bytes returns the original position, even across writers and restarts.
    /// Different bytes return [Error::IdempotencyConflict].
    ///
    /// Each key uses one persistent receipt and its own fragment. GC retains
    /// completed receipts. If an unresolved slot has already been collected,
    /// [Error::IdempotencyExpired] prevents an unsafe retry. After an I/O or
    /// contention error retry with the **same key and bytes**.
    pub async fn append_once(&self, key: &str, data: Vec<u8>) -> Result<LogPosition, Error> {
        if key.is_empty() {
            return Err(Error::EmptyIdempotencyKey);
        }
        let factory = &self.new_manifest_publisher;
        let storage = &factory.storage;
        let path = format!("{}/idempotency/v1/{}", factory.prefix, hash(key.as_bytes()));
        let payload = hash(&data);

        // Bound contention. Any caller with the same input can continue a
        // pending operation, including after a crash between any two awaits.
        for _ in 0..16 {
            let existing = Receipt::load(storage, &path).await?;
            if let Some((receipt, _)) = &existing {
                if receipt.payload != payload {
                    return Err(Error::IdempotencyConflict);
                }
                if receipt.committed {
                    return Ok(receipt.position);
                }
            }

            let publisher = factory.open_publisher().await?;
            let manifest = publisher.manifest_and_witness().await?.manifest;
            let (mut receipt, tag) = if let Some(existing) = existing {
                existing
            } else {
                let new = Receipt::pending(payload.clone(), &manifest)?;
                let Some(tag) = new.save(storage, &path, PutMode::Create).await? else {
                    continue;
                };
                (new, tag)
            };
            let slot = receipt.slot;
            let position = receipt.position;
            if position < manifest.oldest_timestamp() {
                return Err(Error::IdempotencyExpired);
            }
            let (bytes, sum) = crate::fragment::encode_with_id(
                position,
                std::slice::from_ref(&data),
                receipt.timestamp,
                receipt.upload_id,
            )?;
            let published = if position < manifest.next_write_timestamp() {
                let (matches, current) = self.identify_slot(&manifest, &receipt, &bytes).await?;
                if !matches {
                    // Only a different, published fragment can fence all late
                    // PUTs to this slot. CAS moves the claim to the new tail.
                    Receipt::pending(payload.clone(), &current.manifest)?
                        .save(storage, &path, tag.update())
                        .await?;
                    continue;
                }
                current
            } else {
                if position != manifest.next_write_timestamp()
                    || Some(slot) != manifest.next_fragment_seq_no()
                {
                    return Err(Error::InvalidReceipt);
                }
                let Some(view) = self.publish_once(publisher, &receipt, bytes, sum).await? else {
                    continue;
                };
                view
            };
            let writer = self.inner.lock().unwrap().writer.clone();
            if let Some(writer) = writer {
                writer.manifest_manager.observe_publication(published);
            }
            receipt.committed = true;
            if receipt.save(storage, &path, tag.update()).await?.is_some() {
                return Ok(position);
            }
        }
        Err(Error::LogContentionFailure)
    }

    async fn identify_slot(
        &self,
        manifest: &Manifest,
        receipt: &Receipt,
        bytes: &[u8],
    ) -> Result<(bool, ManifestAndWitness), Error> {
        let slot = receipt.slot;
        let position = receipt.position;
        // Publication won the race, possibly via orphan recovery.
        // Compare the entire object, including its upload identity.
        let reader = self.stream_reader();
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
        let actual = reader.read_bytes(fragment).await?;
        let decoded = crate::fragment::decode(&actual, Some(position), true)?;
        if decoded.setsum != fragment.setsum {
            return Err(Error::CorruptFragment(
                "receipt slot checksum mismatch".into(),
            ));
        }
        // A stale PUT can recreate a retired key. Check retention
        // *after* reading the bytes before trusting their upload ID.
        let current = reader
            .manifest_and_witness()
            .await?
            .ok_or(Error::UninitializedLog)?;
        if position < current.manifest.oldest_timestamp() {
            return Err(Error::IdempotencyExpired);
        }
        Ok((actual.as_slice() == bytes, current))
    }

    async fn publish_once(
        &self,
        mut publisher: ManifestManager,
        receipt: &Receipt,
        bytes: Vec<u8>,
        sum: Setsum,
    ) -> Result<Option<ManifestAndWitness>, Error> {
        let factory = &self.new_manifest_publisher;
        let storage = &factory.storage;
        let slot = receipt.slot;
        let position = receipt.position;
        let len = bytes.len() as u64;
        let fragment = prefixed_fragment_path(&factory.prefix, slot);
        match storage
            .create_fragment(&fragment, bytes, self.fragment_attributes.clone())
            .await
        {
            Ok(()) => (),
            Err(Error::LogContentionRetry) => {
                // Help publish an orphan before deciding who owns this slot.
                match publisher.recover().await {
                    Ok(()) | Err(Error::LogContentionRetry) => return Ok(None),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
        factory.mark_dirty.mark_dirty(position, 1).await?;
        match publisher
            .publish_fragment(
                &(slot, position),
                &unprefixed_fragment_path(slot),
                1,
                len,
                sum,
                Some(position),
            )
            .await
        {
            Ok(_) => (),
            Err(
                Error::LogContentionRetry
                | Error::LogContentionDurable
                | Error::LogContentionFailure,
            ) => return Ok(None),
            Err(e) => return Err(e),
        }
        Ok(Some(publisher.latest()))
    }
}
