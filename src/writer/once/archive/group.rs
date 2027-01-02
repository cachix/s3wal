//! One immutable completion for a keyed fragment published at its original slot.
//! The upload ID binds the receipt to the pending members. Rows are in
//! fragment order, so the member index identifies both its digests and offset.
use super::{
    cached, decode_hex, is_missing, Entries, Error, LogPosition, PutMode, S3LogWriter, Storage,
};
use crate::writer::once::Receipt;
use bytes::Bytes;
use std::sync::Arc;

const MAGIC: &[u8; 5] = b"S3WG\x01";
// Part of the on-disk S3WG v1 format, independent of archive page tuning.
pub(in crate::writer::once) const MAX_GROUP_MEMBERS: usize = 4096;
const _: () = assert!(MAX_GROUP_MEMBERS <= super::GROUP);
const HEADER: usize = MAGIC.len() + 16 + 8;
const WIDTH: usize = 64;
type Row = [u8; WIDTH];
const ROOT: &str = "idempotency/groups";

pub(crate) fn valid_group(name: &str) -> bool {
    decode_hex::<16>(name).is_some()
}

fn path(prefix: &str, id: &[u8; 16]) -> String {
    format!("{prefix}/{ROOT}/{}", hex::encode(id))
}

fn digest(s: &str) -> Result<[u8; 32], Error> {
    decode_hex(s).ok_or(Error::InvalidReceipt)
}

fn encode<'a>(
    id: &[u8; 16],
    start: LogPosition,
    rows: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
) -> Result<Bytes, Error> {
    if !(1..=MAX_GROUP_MEMBERS).contains(&rows.len()) {
        return Err(Error::InvalidReceipt);
    }
    let mut bytes = Vec::with_capacity(HEADER + rows.len() * WIDTH + 4);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(id);
    bytes.extend_from_slice(&start.offset().to_be_bytes());
    for (key, payload) in rows {
        bytes.extend_from_slice(&digest(key)?);
        bytes.extend_from_slice(&digest(payload)?);
    }
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
    Ok(bytes.into())
}

pub(super) struct Group {
    start: LogPosition,
    body: Arc<Vec<u8>>,
}

impl Group {
    fn decode(id: &[u8; 16], body: Arc<Vec<u8>>) -> Result<Self, Error> {
        let (bytes, crc) = body.split_last_chunk::<4>().ok_or(Error::InvalidReceipt)?;
        let (header, data) = bytes
            .split_first_chunk::<HEADER>()
            .ok_or(Error::InvalidReceipt)?;
        let (rows, extra) = data.as_chunks::<WIDTH>();
        let start = u64::from_be_bytes(header[HEADER - 8..].try_into().unwrap());
        if !header.starts_with(MAGIC)
            || &header[MAGIC.len()..HEADER - 8] != id
            || !(1..=MAX_GROUP_MEMBERS).contains(&rows.len())
            || !extra.is_empty()
            || start.checked_add(rows.len() as u64).is_none()
            || crc32fast::hash(bytes) != u32::from_be_bytes(*crc)
        {
            return Err(Error::InvalidReceipt);
        }
        Ok(Self {
            start: LogPosition::from_offset(start),
            body,
        })
    }

    fn rows(&self) -> &[Row] {
        self.body[HEADER..self.body.len() - 4]
            .as_chunks::<WIDTH>()
            .0
    }

    async fn load(store: &Storage, path: &str, id: &[u8; 16]) -> Result<Self, Error> {
        Self::decode(id, store.get(path).await.map_err(Arc::new)?)
    }

    fn entries(&self) -> Result<Entries, Error> {
        let mut entries = Entries::new();
        for (i, row) in self.rows().iter().enumerate() {
            let at = (hex::encode(&row[32..]), self.start + i);
            if entries.insert(hex::encode(&row[..32]), at).is_some() {
                return Err(Error::InvalidReceipt);
            }
        }
        Ok(entries)
    }
}

impl S3LogWriter {
    pub(in crate::writer::once) async fn complete_group<'a>(
        &self,
        group: &Receipt,
        rows: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
    ) -> Result<(), Error> {
        let factory = &self.new_manifest_publisher;
        let path = path(&factory.prefix, &group.upload_id);
        let bytes = encode(&group.upload_id, group.position, rows)?;
        if let Err(err) = factory
            .storage
            .put_bytes(&path, bytes.clone(), PutMode::Create.into())
            .await
        {
            // A lost response can turn a successful create into a conflict.
            // Accept only our exact body. A concurrent compactor may already
            // have deleted it, in which case a normal retry finds the archive.
            match factory.storage.get(&path).await {
                Ok(found) if found.as_slice() == bytes.as_ref() => (),
                Ok(_) => return Err(Error::InvalidReceipt),
                Err(_) => return Err(Arc::new(err).into()),
            }
        }
        Ok(())
    }

    pub(in crate::writer::once) async fn group_position(
        &self,
        key: &str,
        payload: &str,
        receipt: &Receipt,
    ) -> Result<Option<LogPosition>, Error> {
        let factory = &self.new_manifest_publisher;
        self.keyed()
            .archive
            .group_position::<4>(&factory.storage, &factory.prefix, key, payload, receipt)
            .await
            .map(|found| found.map(|(at, _)| at))
    }
}

impl super::Archive {
    pub(in crate::writer::once) async fn group_position<const CAPACITY: usize>(
        &self,
        store: &Storage,
        prefix: &str,
        key: &str,
        payload: &str,
        receipt: &Receipt,
    ) -> Result<Option<(LogPosition, LogPosition)>, Error> {
        let Some(member) = receipt.member.as_ref().filter(|m| m.shared) else {
            return Ok(None);
        };
        let path = path(prefix, &member.upload_id);
        let result = cached(
            &self.groups,
            &path,
            CAPACITY,
            Group::load(store, &path, &member.upload_id),
        )
        .await;
        if is_missing(&result) {
            return Ok(None);
        }
        let group = result?;
        let i = member.index as usize;
        let row = group.rows().get(i).ok_or(Error::InvalidReceipt)?;
        if group.start != receipt.position
            || row[..32] != digest(key)?
            || row[32..] != digest(&receipt.payload)?
        {
            return Err(Error::InvalidReceipt);
        }
        if payload != receipt.payload {
            return Err(Error::IdempotencyConflict);
        }
        Ok(Some((group.start + i, group.start + group.rows().len())))
    }
}

// Stream independent completions before scanning claim pages. A second
// compactor may have archived and removed any listed object. Bound both
// the number of paths and the number of entries, even for overlapping keys.
// Keep the final partial group to publish together with the first hot pages.
pub(super) async fn collect(
    store: &Storage,
    prefix: &str,
    archive: &super::Archive,
) -> Result<(Entries, Vec<String>), Error> {
    use super::{merge_entries, publish, remove, Change, GROUP};
    use futures::TryStreamExt;

    let root = format!("{prefix}/{ROOT}/");
    let mut listing = store.stream_keys(&root).map_err(Arc::new)?;
    let mut entries = Entries::new();
    let mut paths = Vec::new();
    while let Some(path) = listing.try_next().await.map_err(Arc::new)? {
        let id = path
            .strip_prefix(&root)
            .and_then(decode_hex)
            .ok_or(Error::InvalidReceipt)?;
        let result = Group::load(store, &path, &id).await;
        if is_missing(&result) {
            continue;
        }
        let group = result?;
        if entries.len() + group.rows().len() > GROUP || paths.len() == GROUP {
            publish(store, prefix, Change::Compact(&entries, archive)).await?;
            remove(store, &paths).await?;
            entries.clear();
            paths.clear();
        }
        merge_entries(&mut entries, group.entries()?)?;
        paths.push(path);
    }
    Ok((entries, paths))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::once::archive::{compact_receipts, Archive, PAGE};

    #[test]
    fn shared_receipt_encoding_matches_frozen_v1_bytes() {
        use crate::writer::hash;
        let id = decode_hex("535f05ca30bd4667ac7442c32857498b").unwrap();
        let expected = include_bytes!(
            "../../../../tests/fixtures/groups/idempotency/groups/535f05ca30bd4667ac7442c32857498b"
        );
        let rows: Vec<_> = (0..17u8)
            .map(|i| (hash(format!("group-{i}").as_bytes()), hash(&[i])))
            .collect();
        let members = rows
            .iter()
            .map(|(key, payload)| (key.as_str(), payload.as_str()));
        assert_eq!(
            encode(&id, LogPosition::from_offset(1), members)
                .unwrap()
                .as_ref(),
            expected
        );
    }

    #[test]
    fn verify_group_identity_integrity_and_offset_range() {
        let id = [1; 16];
        let key = "ab".repeat(32);
        let row = (key.as_str(), key.as_str());
        let start = LogPosition::from_offset(17);
        let body = encode(&id, start, [row].into_iter()).unwrap();
        let decode = |id, bytes: Bytes| Group::decode(&id, Arc::new(bytes.to_vec()));
        assert!(decode([2; 16], body.clone()).is_err());
        let mut damaged = body.to_vec();
        damaged[HEADER] ^= 1;
        assert!(decode(id, damaged.into()).is_err());
        for len in [0, HEADER, body.len() - 1] {
            assert!(decode(id, body.slice(..len)).is_err());
        }
        let duplicate = encode(&id, start, [row, row].into_iter()).unwrap();
        assert!(decode(id, duplicate).unwrap().entries().is_err());
        let overflow = encode(&id, LogPosition::MAX, [row].into_iter()).unwrap();
        assert!(decode(id, overflow).is_err());
        assert!(encode(&id, start, std::iter::repeat_n(row, MAX_GROUP_MEMBERS + 1)).is_err());
        assert_eq!(decode(id, body).unwrap().entries().unwrap()[&key].1, start);
    }

    #[tokio::test]
    async fn bounded_batches_can_resume_after_the_first_archive_publication() {
        let store = Storage::in_memory();
        let manifest = crate::Manifest::new_empty("test");
        store
            .put_bytes(
                &crate::manifest::manifest_path("log"),
                manifest.encode().unwrap(),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        let payload = "12".repeat(32);
        let key = |n: usize| format!("{n:064x}");
        // Two full completions exactly fill a compaction group. The third
        // forces publication before scanning the claim pages.
        for (i, count) in [PAGE, PAGE, 17].into_iter().enumerate() {
            let id = [i as u8; 16];
            let keys: Vec<_> = (0..count).map(|k| key(i * PAGE + k)).collect();
            let start = LogPosition::from_offset((i * PAGE + 1) as u64);
            let bytes = encode(
                &id,
                start,
                keys.iter().map(|k| (k.as_str(), payload.as_str())),
            )
            .unwrap();
            store
                .put_bytes(&path("log", &id), bytes, PutMode::Create.into())
                .await
                .unwrap();
        }
        let (_, remaining) = collect(&store, "log", &Archive::default()).await.unwrap();
        assert_eq!(remaining.len(), 1);
        let root = format!("log/{ROOT}");
        assert_eq!(store.list_prefix(&root).await.unwrap(), remaining);
        // No claim rows remain in this fixture. A later call must still
        // publish the last completion before deleting it.
        assert_eq!(compact_receipts(&store, "log").await.unwrap(), 0);
        assert!(store.list_prefix(&root).await.unwrap().is_empty());
        let archive = Archive::default();
        for n in [0, PAGE - 1, PAGE, 2 * PAGE - 1, 2 * PAGE, 2 * PAGE + 16] {
            assert_eq!(
                archive
                    .lookup(&store, "log", &key(n), &payload)
                    .await
                    .unwrap(),
                Some(LogPosition::from_offset(n as u64 + 1))
            );
        }
    }
}
