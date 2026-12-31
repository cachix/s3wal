//! Verify each immutable object's digest before decoding its packed contents.
use super::super::BATCH;
use super::{
    block_size, runs::Run, Children, Directory, Entries, Error, Filter, Index, Link, LogPosition,
    Merge, PageKind, Tree, Uuid, DEPTH, PAGE,
};
use std::sync::Arc;

const DIRECTORY: &[u8] = b"S3WD\x03";
const PAGE_V1: &[u8] = b"S3WP\x01";
const HEADER: usize = PAGE_V1.len() + 16; // Fresh nonce on each proposal.
                                          // Key digest, payload digest, single/batch flag, big-endian log offset.
const WIDTH: usize = 32 + 32 + 1 + 8;
pub(super) type Row = [u8; WIDTH];

pub(super) struct Page(Arc<Vec<u8>>);

fn rows(bytes: &[u8]) -> &[Row] {
    bytes[HEADER..].as_chunks::<WIDTH>().0
}

fn value(row: &Row) -> (String, LogPosition) {
    let digest = hex::encode(&row[32..64]);
    let payload = if row[64] == 1 {
        format!("{BATCH}{digest}")
    } else {
        digest
    };
    (payload, position(row))
}

fn position(row: &Row) -> LogPosition {
    LogPosition::from_offset(u64::from_be_bytes(row[65..].try_into().unwrap()))
}

impl Page {
    pub(super) fn decode(bytes: Arc<Vec<u8>>) -> Result<Self, Error> {
        if !bytes.starts_with(PAGE_V1) {
            return Err(Error::InvalidReceipt);
        }
        let body = bytes.get(HEADER..).ok_or(Error::InvalidReceipt)?;
        let (rows, extra) = body.as_chunks::<WIDTH>();
        if rows.is_empty()
            || rows.len() > PAGE
            || !extra.is_empty()
            || rows.iter().any(|row| row[64] > 1)
            || rows.windows(2).any(|pair| pair[0][..32] >= pair[1][..32])
        {
            return Err(Error::InvalidReceipt);
        }
        Ok(Self(bytes))
    }

    pub(super) fn ends_at(&self, end: &str) -> bool {
        rows(&self.0)
            .last()
            .is_some_and(|row| digest(end).is_ok_and(|key| row[..32] == key))
    }

    pub(super) fn find(&self, key: &str, payload: &str) -> Result<Option<LogPosition>, Error> {
        let key = digest(key)?;
        let rows = rows(&self.0);
        let Ok(i) = rows.binary_search_by(|row| row[..32].cmp(&key)) else {
            return Ok(None);
        };
        let row = &rows[i];
        let batch = payload.strip_prefix(BATCH);
        if row[64] != u8::from(batch.is_some()) || row[32..64] != digest(batch.unwrap_or(payload))?
        {
            return Err(Error::IdempotencyConflict);
        }
        Ok(Some(position(row)))
    }

    pub(super) fn into_entries(self) -> Entries {
        rows(&self.0)
            .iter()
            .map(|row| (hex::encode(&row[..32]), value(row)))
            .collect()
    }
}

fn digest(s: &str) -> Result<[u8; 32], Error> {
    super::decode_hex(s).ok_or(Error::InvalidReceipt)
}

fn encode_row(key: &str, payload: &str, at: LogPosition) -> Result<Row, Error> {
    let batch = payload.strip_prefix(BATCH);
    let mut row = [0; WIDTH];
    row[..32].copy_from_slice(&digest(key)?);
    row[32..64].copy_from_slice(&digest(batch.unwrap_or(payload))?);
    row[64] = u8::from(batch.is_some());
    row[65..].copy_from_slice(&at.offset().to_be_bytes());
    Ok(row)
}

fn header(count: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER + count * WIDTH);
    bytes.extend_from_slice(PAGE_V1);
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    bytes
}

fn encode_page(entries: &Entries) -> Result<Vec<u8>, Error> {
    let mut bytes = header(entries.len());
    for (key, (payload, position)) in entries {
        bytes.extend_from_slice(&encode_row(key, payload, *position)?);
    }
    Ok(bytes)
}

// Both inputs are ordered by digest. Copy contiguous spans of verified
// rows without expanding each historical key and payload into hex strings.
fn merge_rows(mut old: &[Row], incoming: Entries) -> Result<Vec<Row>, Error> {
    let mut out = Vec::with_capacity(old.len() + incoming.len());
    for (key, (payload, at)) in incoming {
        let row = encode_row(&key, &payload, at)?;
        let i = old.partition_point(|r| r[..32] < row[..32]);
        out.extend_from_slice(&old[..i]);
        old = &old[i..];
        if let Some((first, rest)) = old.split_first() {
            if first[..32] == row[..32] {
                if first != &row {
                    return Err(Error::InvalidReceipt);
                }
                old = rest;
            }
        }
        out.push(row);
    }
    out.extend_from_slice(old);
    Ok(out)
}

// Skip the range-selecting prefix, matching Link::possible.
fn packed_filter(page: &[Row], bits_per_key: usize) -> Filter {
    let mut bits = vec![0; (page.len() * bits_per_key).div_ceil(8)];
    for row in page {
        for word in row[4..32].as_chunks::<4>().0 {
            let bit = u32::from_be_bytes(*word) as usize % (bits.len() * 8);
            bits[bit / 8] |= 1 << (bit % 8);
        }
    }
    Filter::Bloom { bits }
}

// The root and non-root directories share one encoding. Only a root can
// carry runs. Keep routing links fixed-width and filters next to leaf links.
fn write_directory(bytes: &mut Vec<u8>, dir: &Directory) -> Result<(), Error> {
    bytes.push(dir.level);
    bytes.push(u8::try_from(dir.children.len()).map_err(|_| Error::InvalidReceipt)?);
    for (end, link) in &dir.children {
        bytes.extend_from_slice(&digest(end)?);
        bytes.extend_from_slice(&digest(&link.id)?);
        let (tag, filter) = match &link.filter {
            Filter::Route => continue,
            Filter::Bloom { bits } => (0, bits),
            Filter::Xor { xor8 } => (1, xor8),
        };
        bytes.push(tag);
        let len = u16::try_from(filter.len()).map_err(|_| Error::InvalidReceipt)?;
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(filter);
    }
    Ok(())
}

fn encode_index(index: &Index) -> Result<Vec<u8>, Error> {
    index.validate()?;
    let mut bytes = DIRECTORY.to_vec();
    // Concurrent proposals must get distinct names even with identical contents.
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    write_directory(&mut bytes, &index.base)?;
    bytes.push(u8::try_from(index.runs.len()).map_err(|_| Error::InvalidReceipt)?);
    for run in &index.runs {
        let count = u16::try_from(run.count).map_err(|_| Error::InvalidReceipt)?;
        bytes.extend_from_slice(&count.to_be_bytes());
        bytes.push(u8::from(run.pending));
        write_directory(&mut bytes, &run.directory)?;
    }
    Ok(bytes)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Error> {
    let (value, rest) = input.split_first_chunk().ok_or(Error::InvalidReceipt)?;
    *input = rest;
    Ok(*value)
}

fn read_directory(input: &mut &[u8]) -> Result<Directory, Error> {
    let [level, count] = take(input)?;
    if level > DEPTH || !(1..=Directory::limit(level)).contains(&usize::from(count)) {
        return Err(Error::InvalidReceipt);
    }
    let mut children = Children::new();
    for _ in 0..count {
        let end = hex::encode(take::<32>(input)?);
        if children
            .last_key_value()
            .is_some_and(|(prev, _)| prev >= &end)
        {
            return Err(Error::InvalidReceipt);
        }
        let id = hex::encode(take::<32>(input)?);
        let filter = if level == 0 {
            let [tag] = take(input)?;
            let len = usize::from(u16::from_be_bytes(take(input)?));
            let data = input.split_off(..len).ok_or(Error::InvalidReceipt)?;
            match tag {
                0 if (1..=(PAGE * super::BASE_BITS).div_ceil(8)).contains(&len) => Filter::Bloom {
                    bits: data.to_vec(),
                },
                1 if len == super::xor8::SIZE => Filter::Xor {
                    xor8: data.to_vec(),
                },
                _ => return Err(Error::InvalidReceipt),
            }
        } else {
            Filter::Route
        };
        children.insert(end, Link { id, filter });
    }
    Ok(Directory { level, children })
}

pub(super) fn decode_index(bytes: &[u8]) -> Result<Index, Error> {
    let mut input = bytes.strip_prefix(DIRECTORY).ok_or(Error::InvalidReceipt)?;
    let _nonce = take::<16>(&mut input)?;
    let base = read_directory(&mut input)?;
    let [count] = take(&mut input)?;
    if usize::from(count) > super::runs::MAX_RUNS {
        return Err(Error::InvalidReceipt);
    }
    let mut runs = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let count = usize::from(u16::from_be_bytes(take(&mut input)?));
        let pending = match take(&mut input)? {
            [0] => false,
            [1] => true,
            _ => return Err(Error::InvalidReceipt),
        };
        let directory = read_directory(&mut input)?;
        runs.push(Run {
            count,
            pending,
            directory,
        });
    }
    if !input.is_empty() {
        return Err(Error::InvalidReceipt);
    }
    let index = Index { base, runs };
    index.validate()?;
    Ok(index)
}

impl Tree<'_> {
    pub(super) async fn leaf(&self, id: &str) -> Result<Page, Error> {
        Page::decode(self.verified(id).await?)
    }
}

impl Merge<'_> {
    async fn put_page(&mut self, bytes: Vec<u8>, kind: PageKind) -> Result<Link, Error> {
        #[cfg(test)]
        let kind = match (self.layout, kind) {
            (super::Layout::Uniform, _) | (super::Layout::Bloom, PageKind::Run) => PageKind::Root,
            _ => kind,
        };
        let page = rows(&bytes);
        let filter = match kind {
            PageKind::Run if page.len() == PAGE => {
                super::xor8::build(page).unwrap_or_else(|| packed_filter(page, super::ROOT_BITS))
            }
            PageKind::Run | PageKind::Root => packed_filter(page, super::ROOT_BITS),
            PageKind::Base => packed_filter(page, super::BASE_BITS),
        };
        let id = self.put(bytes).await?;
        Ok(Link { id, filter })
    }

    pub(super) async fn write_page(
        &mut self,
        entries: &Entries,
        kind: PageKind,
    ) -> Result<Link, Error> {
        self.put_page(encode_page(entries)?, kind).await
    }

    pub(super) async fn rewrite_page(
        &mut self,
        page: Page,
        incoming: Entries,
        kind: PageKind,
    ) -> Result<Children, Error> {
        let merged = merge_rows(rows(&page.0), incoming)?;
        let mut remaining = merged.as_slice();
        let mut children = Children::new();
        while !remaining.is_empty() {
            let (block, rest) = remaining.split_at(block_size(remaining.len(), PAGE));
            let end = hex::encode(&block.last().unwrap()[..32]);
            let mut bytes = header(block.len());
            bytes.extend_from_slice(block.as_flattened());
            children.insert(end, self.put_page(bytes, kind).await?);
            remaining = rest;
        }
        Ok(children)
    }

    pub(super) async fn write_index(&mut self, index: Index) -> Result<String, Error> {
        self.put(encode_index(&index)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::once::hash;

    #[test]
    fn smallest_archive_has_one_packed_row_and_one_filtered_link() {
        let entries = Entries::from([(hash(b"key"), (hash(b"value"), LogPosition::MIN))]);
        let page = encode_page(&entries).unwrap();
        assert_eq!(page.len(), HEADER + WIDTH);
        let link = Link {
            id: hash(&page),
            filter: packed_filter(rows(&page), super::super::ROOT_BITS),
        };
        let index = Index::tree(Directory {
            level: 0,
            children: Children::from([(hash(b"key"), link)]),
        });
        let bytes = encode_index(&index).unwrap();
        let tag = HEADER + 2 + 64;
        // Bloom tag, two-byte bitmap length, bitmap and zero runs.
        assert_eq!(bytes.len(), tag + 6);
        assert_eq!(&bytes[tag..tag + 3], &[0, 0, 2]);
        assert!(decode_index(&bytes)
            .unwrap()
            .base
            .child(&hash(b"key"))
            .unwrap()
            .possible(&hash(b"key")));
        for invalid in [[0, 0, 0], [1, 0, 2], [2, 0, 2], [0, 255, 255]] {
            let mut bad = bytes.clone();
            bad[tag..tag + 3].copy_from_slice(&invalid);
            assert!(matches!(decode_index(&bad), Err(Error::InvalidReceipt)));
        }
    }

    #[test]
    fn reject_invalid_routing_levels_lengths_and_key_order() {
        let mut bytes = DIRECTORY.to_vec();
        bytes.extend_from_slice(&[0; 16]);
        bytes.extend_from_slice(&[1, 2]);
        bytes.extend_from_slice(&[0; 64]);
        bytes.extend_from_slice(&[1; 64]);
        bytes.push(0);
        let index = decode_index(&bytes).unwrap();
        assert_eq!(encode_index(&index).unwrap()[HEADER..], bytes[HEADER..]);
        for len in 0..bytes.len() {
            assert!(matches!(
                decode_index(&bytes[..len]),
                Err(Error::InvalidReceipt)
            ));
        }
        for (i, value) in [
            (0, 0),
            (4, 1),
            (4, 2),
            (HEADER, 0),
            (HEADER, DEPTH + 1),
            (HEADER + 1, 0),
            (HEADER + 1, 65),
            (HEADER + 2, 2),
        ] {
            let mut invalid = bytes.clone();
            invalid[i] = value;
            assert!(matches!(decode_index(&invalid), Err(Error::InvalidReceipt)));
        }
        bytes[HEADER + 2 + 64..HEADER + 2 + 96].fill(0);
        assert!(matches!(decode_index(&bytes), Err(Error::InvalidReceipt)));
    }

    #[tokio::test]
    async fn routing_version_preserves_runs_and_rejects_trailing_data() {
        let store = crate::Storage::in_memory();
        let mut merge = Merge::new(&store, "log");
        let item = (hash(b"x"), LogPosition::MIN);
        let leaves = merge
            .pages(Entries::from([("ff".repeat(32), item.clone())]))
            .await
            .unwrap();
        let children = merge.directories(0, leaves).await.unwrap();
        let base = merge
            .write_index(Index::tree(Directory { level: 1, children }))
            .await
            .unwrap();
        let id = merge
            .build(Some(base), Entries::from([("00".repeat(32), item)]))
            .await
            .unwrap();
        let bytes = merge.tree.verified(&id).await.unwrap();
        assert!(bytes.starts_with(DIRECTORY));
        assert_eq!(merge.tree.index(&id).await.unwrap().runs.len(), 1);
        assert!(matches!(
            Directory::decode(&bytes),
            Err(Error::InvalidReceipt)
        ));
        let mut bad = bytes.as_ref().clone();
        bad.push(0);
        assert!(matches!(decode_index(&bad), Err(Error::InvalidReceipt)));
    }

    #[test]
    fn fixed_rows_preserve_the_batch_tag_and_every_offset_bit() {
        let single = hash(b"payload");
        let batch = format!("{BATCH}{single}");
        let a = "00".repeat(32);
        let b = "ff".repeat(32);
        let entries = Entries::from([
            (a.clone(), (single.clone(), LogPosition::MIN)),
            (b.clone(), (batch.clone(), LogPosition::MAX)),
        ]);
        let bytes = encode_page(&entries).unwrap();
        assert_eq!(bytes.len(), HEADER + 2 * WIDTH);
        assert_ne!(bytes, encode_page(&entries).unwrap());
        let page = Page::decode(Arc::new(bytes)).unwrap();
        assert_eq!(page.find(&a, &single).unwrap(), Some(LogPosition::MIN));
        assert_eq!(page.find(&b, &batch).unwrap(), Some(LogPosition::MAX));
        assert_eq!(page.find(&hash(b"absent"), &batch).unwrap(), None);
        assert!(matches!(
            page.find(&a, &batch),
            Err(Error::IdempotencyConflict)
        ));
        assert!(matches!(
            page.find(&b, &single),
            Err(Error::IdempotencyConflict)
        ));
        assert_eq!(page.into_entries(), entries);
    }

    #[test]
    fn reject_invalid_rows_before_binary_search() {
        let item = (hash(b"x"), LogPosition::MIN);
        let entries = Entries::from([(hash(b"a"), item.clone()), (hash(b"b"), item)]);
        let bytes = encode_page(&entries).unwrap();
        let reject = |bytes| {
            assert!(matches!(
                Page::decode(Arc::new(bytes)),
                Err(Error::InvalidReceipt)
            ))
        };
        for len in [0, PAGE_V1.len(), HEADER, bytes.len() - 1] {
            reject(bytes[..len].to_vec());
        }
        let mut bad = bytes.clone();
        bad[HEADER + 64] = 2;
        reject(bad);
        let mut duplicate = bytes.clone();
        duplicate.copy_within(HEADER..HEADER + WIDTH, HEADER + WIDTH);
        reject(duplicate);
        let mut reversed = bytes;
        reversed[HEADER..].rotate_left(WIDTH);
        reject(reversed);
    }
}
