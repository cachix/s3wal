//! A winning claim precedes its upload and stays on its page until completed
//! or archived. A claim arriving after the GC scan can only lose an already
//! published slot. Sealed pages never reopen, so exact GETs down the tree
//! cover every winner without depending on a consistent paginated listing.
use super::{archive, hot, load_slot, payload_hash, Receipt, Row, CLAIM_ATTEMPTS};
use crate::{Error, FragmentSeqNo, LogPosition, LogReader, Manifest, ReceiptCoverage, Storage};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

pub(crate) async fn complete_before_retirement(
    store: &Arc<Storage>,
    prefix: &str,
    base: &Manifest,
    until: LogPosition,
    coverage: ReceiptCoverage,
) -> Result<(), Error> {
    let (mask, from) = match coverage {
        ReceiptCoverage::Legacy | ReceiptCoverage::Clean => return Ok(()),
        ReceiptCoverage::Range(mask) => (mask, base.oldest_position()),
        ReceiptCoverage::Tail(mask) => {
            let tail = base
                .fragments
                .last()
                .ok_or_else(|| Error::CorruptManifest("missing receipt tail".into()))?;
            if until <= tail.start {
                return Ok(());
            }
            (mask, tail.start)
        }
    };
    let mut scan = Scan {
        store,
        prefix,
        base,
        from,
        until,
        reader: LogReader::open_classic(Default::default(), store.clone(), prefix.into()).await?,
        hot: Default::default(),
        archive: Default::default(),
        slots: Default::default(),
    };
    let mut paths: Vec<_> = (0..64)
        .filter(|i| mask & (1u64 << i) != 0)
        .map(|i| format!("{prefix}/{}/{i:02x}", hot::ROOT))
        .collect();
    // Wide batches often share a primary. Probe one page for immutable
    // groups before issuing parallel GETs. A miss still visits every path.
    let mut width = if paths.len() >= super::batch::SHARED_MIN_PAGES {
        1
    } else {
        16
    };
    while !paths.is_empty() {
        let batch = paths.split_off(paths.len().saturating_sub(width));
        width = 16;
        let pages =
            futures::future::try_join_all(batch.iter().map(|p| hot::Page::load(store, p))).await?;
        for page in pages.into_iter().flatten() {
            if page.body.sealed {
                paths.extend((0..4).map(|child| format!("{}{child}", page.path)));
            }
            if scan.complete(page).await? {
                return Ok(());
            }
        }
    }
    Ok(())
}

struct Scan<'a> {
    store: &'a Storage,
    prefix: &'a str,
    base: &'a Manifest,
    from: LogPosition,
    until: LogPosition,
    reader: LogReader,
    hot: hot::Hot,
    archive: archive::Archive,
    slots: Slots,
}

// Key order interleaves uploads across pages. Keep the evidence needed
// to validate each member without retaining payloads or trusting key order.
// 32 full shared groups occupy 8 MiB plus headers. Budget another 4 MiB
// for member digests, allowing a single larger upload to stand alone.
const CACHE_ENTRIES: usize = 32;
const MAX_DIGESTS: usize = CACHE_ENTRIES * archive::MAX_GROUP_MEMBERS;

struct VerifiedSlot {
    slot: FragmentSeqNo,
    start: LogPosition,
    upload_id: [u8; 16],
    timestamp: u64,
    payload: String,
    members: Box<[[u8; 32]]>,
}

impl VerifiedSlot {
    // The first row can be a loser. Preserve enough evidence for both
    // an atomic retry and independent members of the actual winner.
    fn new(r: &Receipt, decoded: crate::fragment::Decoded) -> Result<Self, Error> {
        use aws_lc_rs::digest::{digest, SHA256};
        let payload = payload_hash(decoded.records.iter().map(|(_, data)| data.as_slice()))?;
        let members = decoded
            .records
            .into_iter()
            .map(|(_, data)| {
                digest(&SHA256, &data)
                    .as_ref()
                    .try_into()
                    .expect("SHA256 has 32 bytes")
            })
            .collect();
        Ok(Self {
            slot: r.slot,
            start: r.position,
            upload_id: decoded.upload_id,
            timestamp: decoded.timestamp,
            payload,
            members,
        })
    }

    fn winner(&self, r: &Receipt) -> Result<Option<LogPosition>, Error> {
        r.winner(
            self.upload_id,
            self.timestamp,
            || self.payload == r.payload,
            |i| self.members.get(i).map(|digest| super::hex(digest)),
        )
    }
}

#[derive(Default)]
struct Slots {
    recent: VecDeque<VerifiedSlot>,
    digests: usize,
}

impl Slots {
    fn get(&self, r: &Receipt) -> Option<&VerifiedSlot> {
        self.recent
            .iter()
            .rev()
            .find(|s| s.slot == r.slot && s.start == r.position)
    }

    fn insert(&mut self, slot: VerifiedSlot) -> &VerifiedSlot {
        while self.recent.len() >= CACHE_ENTRIES || self.digests + slot.members.len() > MAX_DIGESTS
        {
            let Some(old) = self.recent.pop_front() else {
                break;
            };
            self.digests -= old.members.len();
        }
        self.digests += slot.members.len();
        self.recent.push_back(slot);
        self.recent.back().unwrap()
    }
}

impl Scan<'_> {
    // True only when verified groups cover the entire outstanding range.
    async fn complete(&mut self, mut page: Arc<hot::Page>) -> Result<bool, Error> {
        for _ in 0..CLAIM_ATTEMPTS {
            let mut winners = Vec::new();
            // Bound this optimization to one page, even on a long log.
            let mut groups = BTreeMap::new();
            for (key, row) in &page.body.rows {
                let Row::Pending(r) = row else { continue };
                if r.position < self.from || r.position >= self.until {
                    continue;
                }
                let verified = if let Some(cached) = self.slots.get(r) {
                    cached
                } else {
                    if let Some((_, end)) = self
                        .archive
                        .group_position::<CACHE_ENTRIES>(
                            self.store,
                            self.prefix,
                            key,
                            &r.payload,
                            r,
                        )
                        .await?
                    {
                        groups.insert(r.position, end);
                        continue;
                    }
                    let (slot, _) = load_slot(&self.reader, self.base, r).await?;
                    let slot = slot.ok_or(Error::LogContentionFailure)?;
                    self.slots.insert(VerifiedSlot::new(r, slot)?)
                };
                if let Some(position) = verified.winner(r)? {
                    winners.push((
                        key.as_str(),
                        row,
                        Row::Committed(r.payload.clone(), position),
                    ));
                }
            }
            if winners.is_empty() {
                // A missing link may be an uncompleted winner on another
                // shard. Never infer coverage from the outer bounds alone.
                let mut next = self.from;
                while let Some(end) = groups.remove(&next) {
                    next = end;
                }
                return Ok(next == self.until);
            }
            let updates: Vec<_> = winners
                .iter()
                .map(|(key, row, done)| (*key, *row, done))
                .collect();
            if self
                .hot
                .update(self.store, &page, &updates)
                .await?
                .iter()
                .all(Option::is_some)
            {
                return Ok(false);
            }
            // A peer changed a target row. Reconcile against its new state.
            page = hot::Page::load(self.store, &page.path)
                .await?
                .ok_or(Error::InvalidReceipt)?;
        }
        Err(Error::LogContentionRetry)
    }
}
