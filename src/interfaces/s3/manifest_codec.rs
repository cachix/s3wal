//! The mutable root is rewritten on every publication. Store each range's
//! end once and derive its start, sequence number and canonical object path.
//! Snapshot objects stay independently readable JSON.
use super::{
    validate_paths, Error, Fragment, FragmentSeqNo, LogPosition, Manifest, Setsum, SnapshotPointer,
};
use crate::ReceiptCoverage;

const LEGACY: &[u8] = b"S3WM\x05";
const ROOT: &[u8] = b"S3WM\x06";
const RESERVATION: &[u8] = b"S3WI\x05";
const OFFSET: u8 = 1;
const SEQUENCE: u8 = 2;
const GC: u8 = 4;
const ARCHIVE: u8 = 8;
// Bits 4 and 5 are zero in v5. Encode the two common extremes inline.
const NO_SHARDS: u8 = 16;
const ALL_SHARDS: u8 = 32;
const SHARD_MASK: u8 = NO_SHARDS | ALL_SHARDS;
const TAIL_ONLY: u8 = 64;
const FRAGMENT: usize = 8 + 8 + 32;
const SNAPSHOT: usize = FRAGMENT + 1;

pub(super) fn reservation() -> Vec<u8> {
    [RESERVATION, uuid::Uuid::new_v4().as_bytes()].concat()
}

fn corrupt(reason: &str) -> Error {
    Error::CorruptManifest(reason.into())
}

fn check_layout(manifest: &Manifest) -> Result<(), Error> {
    manifest.scrub().map_err(|e| corrupt(&e.to_string()))?;
    Ok(())
}

fn count(value: usize) -> Result<[u8; 4], Error> {
    Ok(u32::try_from(value)
        .map_err(|_| Error::LogFull)?
        .to_be_bytes())
}

fn put_range(out: &mut Vec<u8>, limit: LogPosition, bytes: u64, sum: Setsum) {
    out.extend(limit.offset().to_be_bytes());
    out.extend(bytes.to_be_bytes());
    out.extend(sum.digest());
}

impl Manifest {
    /// Encode the binary root stored at `manifest/MANIFEST`.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        // Never silently repair a malformed in-memory descriptor by omitting
        // a field that the reader will derive.
        check_layout(self)?;
        validate_paths(&self.snapshots, &self.fragments)?;
        let mut out = Vec::with_capacity(
            128 + self.writer.len()
                + SNAPSHOT * self.snapshots.len()
                + FRAGMENT * self.fragments.len(),
        );
        out.extend(if self.receipt_coverage != ReceiptCoverage::Legacy {
            ROOT
        } else {
            LEGACY
        });
        let (coverage, mask) = match self.receipt_coverage {
            ReceiptCoverage::Legacy => (0, None),
            ReceiptCoverage::Clean => (NO_SHARDS, None),
            ReceiptCoverage::Range(mask) | ReceiptCoverage::Tail(mask) => {
                let tail = matches!(self.receipt_coverage, ReceiptCoverage::Tail(_));
                if mask == 0 || (tail && self.fragments.is_empty()) {
                    return Err(corrupt("invalid receipt coverage"));
                }
                let bits = if mask == u64::MAX {
                    ALL_SHARDS
                } else {
                    SHARD_MASK
                };
                (
                    bits | (u8::from(tail) * TAIL_ONLY),
                    (mask != u64::MAX).then_some(mask),
                )
            }
        };
        let flags = (u8::from(self.initial_offset.is_some()) * OFFSET)
            | (u8::from(self.initial_seq_no.is_some()) * SEQUENCE)
            | (u8::from(self.gc_plan_digest.is_some()) * GC)
            | (u8::from(self.receipt_archive.is_some()) * ARCHIVE)
            | coverage;
        out.push(flags);
        out.extend(count(self.writer.len())?);
        out.extend(count(self.snapshots.len())?);
        out.extend(count(self.fragments.len())?);
        out.extend(self.acc_bytes.to_be_bytes());
        out.extend(self.setsum.digest());
        out.extend(self.collected.digest());
        if let Some(at) = self.initial_offset {
            out.extend(at.offset().to_be_bytes());
        }
        if let Some(seq) = self.initial_seq_no {
            out.extend(seq.as_u64().to_be_bytes());
        }
        for hash in [&self.gc_plan_digest, &self.receipt_archive]
            .into_iter()
            .flatten()
        {
            if !crate::writer::valid_hash(hash) {
                return Err(corrupt("invalid manifest digest"));
            }
            out.extend(hex::decode(hash).map_err(|_| corrupt("invalid manifest digest"))?);
        }
        if let Some(shards) = mask {
            out.extend(shards.to_be_bytes());
        }
        out.extend(self.writer.as_bytes());
        if let Some(first) = self.fragments.first() {
            out.extend(first.seq_no.as_u64().to_be_bytes());
        }
        for snapshot in &self.snapshots {
            out.push(snapshot.depth);
            put_range(
                &mut out,
                snapshot.limit,
                snapshot.num_bytes,
                snapshot.setsum,
            );
        }
        for fragment in &self.fragments {
            put_range(
                &mut out,
                fragment.limit,
                fragment.num_bytes,
                fragment.setsum,
            );
        }
        out.extend(crc32fast::hash(&out).to_be_bytes());
        Ok(out)
    }

    /// Check the version, checksum and logical layout of a stored root.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.starts_with(RESERVATION) && bytes.len() == RESERVATION.len() + 16 {
            return Err(Error::InitializationIncomplete);
        }
        let (body, crc) = bytes
            .split_last_chunk::<4>()
            .ok_or_else(|| corrupt("short manifest"))?;
        let legacy = body.starts_with(LEGACY);
        let mut input = body
            .strip_prefix(if legacy { LEGACY } else { ROOT })
            .ok_or_else(|| corrupt("unsupported manifest format"))?;
        if crc32fast::hash(body) != u32::from_be_bytes(*crc) {
            return Err(corrupt("manifest checksum mismatch"));
        }
        let [flags] = take(&mut input)?;
        let coverage = flags & SHARD_MASK;
        if flags & !(OFFSET | SEQUENCE | GC | ARCHIVE | SHARD_MASK | TAIL_ONLY) != 0
            || (flags & TAIL_ONLY != 0 && coverage & ALL_SHARDS == 0)
            || legacy != (coverage == 0)
        {
            return Err(corrupt("invalid manifest flags"));
        }
        let name_len = u32::from_be_bytes(take(&mut input)?) as usize;
        let ns = u32::from_be_bytes(take(&mut input)?) as usize;
        let nf = u32::from_be_bytes(take(&mut input)?) as usize;
        let acc_bytes = number(&mut input)?;
        let setsum = Setsum::from_digest(take(&mut input)?);
        let collected = Setsum::from_digest(take(&mut input)?);
        let initial_offset = (flags & OFFSET != 0)
            .then(|| number(&mut input))
            .transpose()?
            .map(LogPosition::from_offset);
        let initial_seq_no = (flags & SEQUENCE != 0)
            .then(|| number(&mut input))
            .transpose()?
            .map(FragmentSeqNo::from_u64);
        let gc_plan_digest = (flags & GC != 0)
            .then(|| take::<32>(&mut input))
            .transpose()?
            .map(hex::encode);
        let receipt_archive = (flags & ARCHIVE != 0)
            .then(|| take::<32>(&mut input))
            .transpose()?
            .map(hex::encode);
        let receipt_coverage = match coverage {
            0 => ReceiptCoverage::Legacy,
            NO_SHARDS => ReceiptCoverage::Clean,
            _ => {
                let mask = if coverage == ALL_SHARDS {
                    u64::MAX
                } else {
                    let shards = number(&mut input)?;
                    if matches!(shards, 0 | u64::MAX) {
                        return Err(corrupt("noncanonical receipt shard mask"));
                    }
                    shards
                };
                if flags & TAIL_ONLY != 0 {
                    if nf == 0 {
                        return Err(corrupt("missing receipt tail"));
                    }
                    ReceiptCoverage::Tail(mask)
                } else {
                    ReceiptCoverage::Range(mask)
                }
            }
        };
        let (name, mut input) = input
            .split_at_checked(name_len)
            .ok_or_else(|| corrupt("short writer name"))?;
        let writer = std::str::from_utf8(name)
            .map_err(|_| corrupt("invalid writer name"))?
            .to_owned();
        let first = if nf == 0 { 0 } else { number(&mut input)? };
        // Both counts are u32. Compute the exact size in u64 before allocating
        // or iterating, including on 32-bit hosts.
        if ns as u64 * SNAPSHOT as u64 + nf as u64 * FRAGMENT as u64 != input.len() as u64 {
            return Err(corrupt("invalid manifest entry counts"));
        }
        let mut start = initial_offset.unwrap_or(LogPosition::from_offset(1));
        let mut snapshots = Vec::with_capacity(ns);
        for _ in 0..ns {
            let [depth] = take(&mut input)?;
            let (limit, num_bytes, setsum) = range(&mut input)?;
            snapshots.push(SnapshotPointer {
                path_to_snapshot: crate::unprefixed_snapshot_path(setsum),
                depth,
                start,
                limit,
                num_bytes,
                setsum,
            });
            start = limit;
        }
        let mut fragments = Vec::with_capacity(nf);
        for index in 0..nf {
            let seq_no = FragmentSeqNo::from_u64(
                first
                    .checked_add(index as u64)
                    .ok_or_else(|| corrupt("fragment sequence overflow"))?,
            );
            let (limit, num_bytes, setsum) = range(&mut input)?;
            fragments.push(Fragment {
                path: crate::unprefixed_fragment_path(seq_no),
                seq_no,
                start,
                limit,
                num_bytes,
                setsum,
            });
            start = limit;
        }
        let root = Self {
            gc_plan_digest,
            receipt_archive,
            receipt_coverage,
            setsum,
            collected,
            acc_bytes,
            writer,
            snapshots,
            fragments,
            initial_offset,
            initial_seq_no,
        };
        check_layout(&root)?;
        Ok(root)
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Error> {
    let (value, rest) = input
        .split_first_chunk()
        .ok_or_else(|| corrupt("truncated manifest"))?;
    *input = rest;
    Ok(*value)
}

fn number(input: &mut &[u8]) -> Result<u64, Error> {
    Ok(u64::from_be_bytes(take(input)?))
}

fn range(input: &mut &[u8]) -> Result<(LogPosition, u64, Setsum), Error> {
    Ok((
        LogPosition::from_offset(number(input)?),
        number(input)?,
        Setsum::from_digest(take(input)?),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{open, Storage};
    use object_store::memory::InMemory;
    use std::sync::Arc;

    const MANIFEST: &str = "log/manifest/MANIFEST";

    #[test]
    fn coverage_size_and_round_trip() {
        let mut root = Manifest::new_empty("λογ 🚀");
        let baseline = root.encode().unwrap().len();
        for (coverage, extra) in [
            (ReceiptCoverage::Legacy, 0),
            (ReceiptCoverage::Clean, 0),
            (ReceiptCoverage::Range(1), 8),
            (ReceiptCoverage::Range(u64::MAX), 0),
        ] {
            root.receipt_coverage = coverage;
            let bytes = root.encode().unwrap();
            assert_eq!(bytes.len(), baseline + extra);
            assert_eq!(Manifest::decode(&bytes).unwrap(), root);
        }
    }

    #[tokio::test]
    async fn v6_uses_one_shard_mask_across_appends_and_keeps_v2_fragments() {
        use aws_lc_rs::digest::{digest, SHA256};
        let store = Arc::new(InMemory::new());
        let storage = Storage::new(store.clone());
        let log = open(store, "log").await.unwrap();
        log.append(vec![0]).await.unwrap();
        log.append_many_once("pair", vec![vec![1], vec![2]])
            .await
            .unwrap();
        for width in [1, 128] {
            let batch: Vec<_> = (0..width)
                .map(|i| (format!("{width}/{i}"), vec![3]))
                .collect();
            let keys: Vec<_> = batch.iter().map(|(key, _)| key.clone()).collect();
            log.append_keyed(batch).await.unwrap();
            let bytes = storage.get(MANIFEST).await.unwrap();
            assert!(bytes.starts_with(b"S3WM\x06"));
            let mut root = Manifest::decode(&bytes).unwrap();
            let mask = keys.iter().fold(0, |mask, key| {
                mask | (1u64 << (digest(&SHA256, key.as_bytes()).as_ref()[0] >> 2))
            });
            assert_eq!(root.receipt_coverage, ReceiptCoverage::Tail(mask));
            assert_eq!(root.encode().unwrap(), *bytes);
            root.receipt_coverage = ReceiptCoverage::Legacy;
            assert_eq!(root.encode().unwrap().len() + 8, bytes.len());
            for f in &root.fragments {
                let data = storage.get(&format!("log/{}", f.path)).await.unwrap();
                assert_eq!(&data[..8], b"S3WAL\0\0\x02");
            }
            let mut body = bytes[..bytes.len() - 4].to_vec();
            body[5] &= 0x0f;
            body.extend(crc32fast::hash(&body).to_be_bytes());
            assert!(matches!(
                Manifest::decode(&body),
                Err(Error::CorruptManifest(_))
            ));
        }
    }
}
