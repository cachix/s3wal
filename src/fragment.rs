//! Version 2 fragments use big-endian integers and a CRC32 trailer.
//! The upload ID identifies a particular conditional PUT. It is covered by
//! the CRC but excluded from the logical checksum so copies retain their setsum.

use aws_lc_rs::digest::{Context, SHA256};
use bytes::{Buf, BufMut};
use uuid::Uuid;

use crate::{Error, LogPosition, Setsum};

const MAGIC: &[u8; 8] = b"S3WAL\0\0\x02";
const HEADER_SIZE: usize = MAGIC.len() + 16 + 8 + 8 + 4;

fn checksum(sum: &mut Setsum, position: LogPosition, timestamp: u64, body: &[u8]) {
    let mut hash = Context::new(&SHA256);
    hash.update(&position.offset().to_be_bytes());
    hash.update(&timestamp.to_be_bytes());
    hash.update(body);
    let digest = hash
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 is 32 bytes");
    *sum += record_setsum(digest);
}

fn record_setsum(digest: [u8; 32]) -> Setsum {
    // from_digest loads raw words. Adding to zero reduces them modulo
    // Setsum's column primes before adding to a potentially nonzero sum.
    Setsum::default() + Setsum::from_digest(digest)
}

pub(crate) fn encode(
    start: LogPosition,
    messages: &[Vec<u8>],
    timestamp: u64,
) -> Result<(Vec<u8>, Setsum), Error> {
    encode_with_id(start, messages, timestamp, *Uuid::new_v4().as_bytes())
}

pub(crate) fn encode_with_id(
    start: LogPosition,
    messages: &[impl AsRef<[u8]>],
    timestamp: u64,
    upload_id: [u8; 16],
) -> Result<(Vec<u8>, Setsum), Error> {
    let count =
        u32::try_from(messages.len()).map_err(|_| Error::Overflow("record count".into()))?;
    if count == 0 {
        return Err(Error::CorruptFragment("empty fragment".into()));
    }
    start
        .offset()
        .checked_add(u64::from(count))
        .ok_or(Error::LogFull)?;
    let length = messages.iter().try_fold(HEADER_SIZE + 4, |size, record| {
        let n = record.as_ref().len();
        u32::try_from(n).map_err(|_| Error::Overflow("record length".into()))?;
        size.checked_add(4)
            .and_then(|s| s.checked_add(n))
            .ok_or_else(|| Error::Overflow("fragment length".into()))
    })?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(length)
        .map_err(|_| Error::Overflow("fragment capacity".into()))?;
    buffer.extend_from_slice(MAGIC);
    buffer.extend_from_slice(&upload_id);
    buffer.put_u64(start.offset());
    buffer.put_u64(timestamp);
    buffer.put_u32(count);
    let mut sum = Setsum::default();
    for (index, body) in messages.iter().enumerate() {
        let body = body.as_ref();
        let size =
            u32::try_from(body.len()).map_err(|_| Error::Overflow("record length".into()))?;
        buffer.put_u32(size);
        buffer.extend_from_slice(body);
        checksum(&mut sum, start + index, timestamp, body);
    }
    buffer.put_u32(crc32fast::hash(&buffer));
    Ok((buffer, sum))
}

pub(crate) struct Decoded {
    pub upload_id: [u8; 16],
    pub records: Vec<(LogPosition, Vec<u8>)>,
    pub timestamp: u64,
    pub setsum: Setsum,
}

pub(crate) fn decode(
    bytes: &[u8],
    expected_start: Option<LogPosition>,
    compute_setsum: bool,
) -> Result<Decoded, Error> {
    if bytes.len() < HEADER_SIZE + 4 || !bytes.starts_with(MAGIC) {
        return Err(Error::CorruptFragment(
            "invalid fragment header or version".into(),
        ));
    }
    let (mut data, mut trailer) = bytes.split_at(bytes.len() - 4);
    if crc32fast::hash(data) != trailer.get_u32() {
        return Err(Error::CorruptFragment("CRC32 mismatch".into()));
    }
    data.advance(MAGIC.len());
    let mut upload_id = [0; 16];
    data.copy_to_slice(&mut upload_id);
    let start = LogPosition::from_offset(data.get_u64());
    let timestamp = data.get_u64();
    let count = data.get_u32() as usize;
    if expected_start.is_some_and(|expected| start != expected)
        || start.offset().checked_add(count as u64).is_none()
        || count == 0
        || count > data.len() / 4
    {
        return Err(Error::CorruptFragment("invalid record range".into()));
    }
    let mut setsum = Setsum::default();
    let mut records = Vec::new();
    for index in 0..count {
        if data.len() < 4 {
            return Err(Error::CorruptFragment("missing record length".into()));
        }
        let size = data.get_u32() as usize;
        if size > data.len() {
            return Err(Error::CorruptFragment("truncated record".into()));
        }
        let (body, remaining) = data.split_at(size);
        data = remaining;
        let position = start + index;
        if compute_setsum {
            checksum(&mut setsum, position, timestamp, body);
        }
        records.push((position, body.to_vec()));
    }
    if !data.is_empty() {
        return Err(Error::CorruptFragment("trailing bytes".into()));
    }
    Ok(Decoded {
        upload_id,
        records,
        timestamp,
        setsum,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_matches_the_frozen_v2_fragment_byte_for_byte() {
        let expected = include_bytes!(
            "../tests/fixtures/v2/log/Bucket=0000000000000000/FragmentSeqNo=0000000000000002.s3wal"
        );
        let upload_id = [
            160, 42, 139, 111, 128, 187, 73, 88, 183, 83, 158, 110, 238, 93, 105, 89,
        ];
        let (encoded, sum) = encode_with_id(
            LogPosition::from_offset(3),
            &[&b""[..], &[0, 255, 1], b"wal"],
            1_797_480_554_251_958,
            upload_id,
        )
        .unwrap();
        assert_eq!(&encoded, expected);
        assert_eq!(
            sum.hexdigest(),
            "5a049b51816ba62a416706837cf83bad1ee866052fd108cdb1ce919f54d67fb7"
        );
    }

    #[test]
    fn checksum_is_stable_across_batch_boundaries_and_gc() {
        let start = LogPosition::from_offset(42);
        let messages = [b"one".to_vec(), vec![], b"three".to_vec()];
        let (bytes, all) = encode(start, &messages, 99).unwrap();
        // Sum of the three SHA-256 digests, with big-endian offset and timestamp.
        assert_eq!(
            all.hexdigest(),
            "9872c385780e841a419fe131cf71c4b915267e8d96f6221ec60fca891c4de65a"
        );
        assert_eq!(decode(&bytes, None, true).unwrap().setsum, all);
        let (_, first) = encode(start, &messages[..1], 99).unwrap();
        let (_, rest) = encode(start + 1u64, &messages[1..], 99).unwrap();
        assert_eq!(first + rest, all);
        assert_eq!(all - first, rest);
        assert_ne!(all, encode(start + 1u64, &messages, 99).unwrap().1);
        assert_ne!(all, encode(start, &messages, 100).unwrap().1);
    }

    #[test]
    fn high_digest_words_are_reduced_before_accumulation() {
        // Exercise the rare case where every word exceeds its column prime.
        let sum = record_setsum([0xff; 32]);
        assert_eq!(sum - sum, Setsum::default());
        assert_eq!((sum + sum) - sum, sum);
    }

    #[test]
    fn upload_identity_is_distinct_from_content() {
        let start = LogPosition::from_offset(42);
        let messages = vec![vec![], vec![0, 255], vec![7; 1 << 20]];
        let (bytes, sum) = encode(start, &messages, 99).unwrap();
        let (copy, copy_sum) = encode(start, &messages, 99).unwrap();
        assert_ne!(bytes, copy);
        assert_eq!(sum, copy_sum);
        let decoded = decode(&bytes, Some(start), true).unwrap();
        assert_eq!(decoded.timestamp, 99);
        assert_eq!(decoded.setsum, sum);
        for (i, body) in messages.into_iter().enumerate() {
            assert_eq!(decoded.records[i], (start + i, body));
        }
        let fast = decode(&bytes, None, false).unwrap();
        assert_eq!(fast.records, decoded.records);
        assert_eq!(fast.setsum, Setsum::default());
        assert!(decode(&bytes, Some(LogPosition::MIN), false).is_err());
    }

    #[test]
    fn rejects_damaged_and_malformed_fragments_even_in_fast_mode() {
        let start = LogPosition::MIN;
        let (bytes, _) = encode(start, &[vec![0; 4]], 99).unwrap();
        for n in 0..bytes.len() {
            assert!(decode(&bytes[..n], None, false).is_err());
            let mut damaged = bytes.clone();
            damaged[n] ^= 1;
            assert!(decode(&damaged, None, false).is_err());
        }
        for (offset, replacement) in [
            (7, vec![1]),
            (24, vec![255; 8]),
            (40, vec![255; 4]),
            (44, vec![255; 4]),
            (44, vec![0; 4]),
        ] {
            let mut malformed = bytes[..bytes.len() - 4].to_vec();
            malformed[offset..offset + replacement.len()].copy_from_slice(&replacement);
            malformed.put_u32(crc32fast::hash(&malformed));
            assert!(decode(&malformed, None, false).is_err());
        }
        assert!(encode(start, &[], 0).is_err());
        assert!(matches!(
            encode(LogPosition::MAX, &[vec![]], 0),
            Err(Error::LogFull)
        ));
    }
}
