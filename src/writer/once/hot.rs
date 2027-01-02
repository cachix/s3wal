//! Mutable receipt pages. A key belongs to the first unsealed page on its
//! digest path, or to an earlier page that already contains it. Sealing is
//! permanent, so a delayed create can never take a second path to a key.
use super::{archive::valid_hash, Receipt, BATCH, CLAIM_ATTEMPTS};
use crate::storage::{ETag, PutMode, Storage, StorageError};
use crate::{Error, LogPosition};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(super) const CAPACITY: usize = 128;
// Two hex digits for the first six bits, then one base-four digit per pair.
const MAX_LEN: usize = 2 + (256 - 6) / 2;
pub(super) const ROOT: &str = "idempotency/claims";

pub(crate) fn valid_page(name: &str) -> bool {
    let bytes = name.as_bytes();
    (2..=MAX_LEN).contains(&bytes.len())
        && matches!(bytes[0], b'0'..=b'3')
        && matches!(bytes[1], b'0'..=b'9' | b'a'..=b'f')
        && bytes[2..].iter().all(|b| (b'0'..=b'3').contains(b))
}

pub(super) fn shard(key: &str) -> u8 {
    u8::from_str_radix(&key[..2], 16).unwrap() >> 2
}

// Keep overflow pages dense even if a batch barely exceeds primary capacity.
// The first child uses the low two bits of the first digest byte.
fn child(key: &str, parent_len: usize) -> char {
    let bit = 6 + 2 * (parent_len - 2);
    let nibble = char::from(key.as_bytes()[bit / 4]).to_digit(16).unwrap() as u8;
    let pair = (nibble >> (2 - bit % 4)) & 3;
    char::from(b'0' + pair)
}

fn name(key: &str, len: usize) -> String {
    let mut id = format!("{:02x}", shard(key));
    id.extend((2..len).map(|depth| child(key, depth)));
    id
}

// Publication makes the slot, upload identities and provisional index
// unnecessary. Keep only the retry answer when rewriting the page.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Row {
    Pending(Receipt),
    Committed(String, LogPosition),
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Rows {
    pub(super) sealed: bool,
    // Removing a row must never restore a cached page's content-based ETag.
    #[serde(default, skip_serializing_if = "is_zero")]
    retirements: u64,
    pub(super) rows: BTreeMap<String, Row>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Rows {
    // A neighbor can change the page ETag before our next PUT carries
    // the shorter, committed rows. With no retirements, the same key
    // cannot have been removed and claimed again in the meantime.
    fn reuse_completions(&mut self, cached: &Self) {
        if self.retirements != cached.retirements {
            return;
        }
        for (key, row) in &mut self.rows {
            let Row::Pending(claim) = row else { continue };
            let Some(member) = claim.member.as_ref().filter(|m| m.shared) else {
                continue;
            };
            let Some(Row::Committed(payload, at)) = cached.rows.get(key) else {
                continue;
            };
            if &claim.payload == payload
                && claim.position.offset().checked_add(u64::from(member.index)) == Some(at.offset())
            {
                *row = Row::Committed(std::mem::take(&mut claim.payload), *at);
            }
        }
    }

    pub(super) fn decode(id: &str, bytes: &[u8]) -> Result<Self, Error> {
        let (body, crc) = bytes.split_last_chunk::<4>().ok_or(Error::InvalidReceipt)?;
        if crc32fast::hash(body) != u32::from_be_bytes(*crc) || !valid_page(id) {
            return Err(Error::InvalidReceipt);
        }
        let rows: Self = serde_json::from_slice(body).map_err(|_| Error::InvalidReceipt)?;
        if rows.rows.len() > CAPACITY
            || (rows.sealed && id.len() == MAX_LEN)
            || rows.rows.iter().any(|(key, row)| {
                let payload = match row {
                    Row::Pending(claim) => &claim.payload,
                    Row::Committed(payload, _) => payload,
                };
                !valid_hash(key)
                    || name(key, id.len()) != id
                    || !valid_hash(payload.strip_prefix(BATCH).unwrap_or(payload))
            })
        {
            return Err(Error::InvalidReceipt);
        }
        Ok(rows)
    }
}

#[test]
fn reuse_only_matching_shared_members_before_retirement() {
    let payload = super::hash(b"payload");
    let manifest = crate::Manifest::new_empty("test");
    let mut claim = Receipt::pending(payload.clone(), &manifest, 2).unwrap();
    claim.member = Some(super::Member {
        upload_id: [1; 16],
        index: 1,
        shared: true,
    });
    let mut cached = Rows::default();
    let at = claim.position + 1usize;
    cached
        .rows
        .insert("key".into(), Row::Committed(payload, at));
    let reused = |key: &str, claim: &Receipt, retirements| {
        let mut current = Rows {
            retirements,
            ..Rows::default()
        };
        current.rows.insert(key.into(), Row::Pending(claim.clone()));
        current.reuse_completions(&cached);
        current.rows[key] == cached.rows["key"]
    };
    assert!(reused("key", &claim, 0));
    assert!(!reused("other", &claim, 0));
    assert!(!reused("key", &claim, 1));
    let mut changed = claim.clone();
    changed.payload = super::hash(b"other");
    assert!(!reused("key", &changed, 0));
    changed = claim.clone();
    changed.member.as_mut().unwrap().index = 0;
    assert!(!reused("key", &changed, 0));
    changed = claim.clone();
    changed.position = LogPosition::MAX;
    assert!(!reused("key", &changed, 0));
    claim.member.as_mut().unwrap().shared = false;
    assert!(!reused("key", &claim, 0));
    claim.member = None;
    assert!(!reused("key", &claim, 0));
}

#[test]
fn overflow_uses_every_remaining_digest_bit_in_order() {
    // 0x7e selects shard 31 and child 2. 0x1b routes to 0, 1, 2, 3.
    let key = format!("7e1b{}ff", "00".repeat(29));
    let deepest = name(&key, MAX_LEN);
    assert_eq!(deepest, format!("1f20123{}3333", "0".repeat(116)));
    assert!(valid_page(&deepest));
    assert!(!valid_page(&format!("{deepest}0")));
    assert!(!valid_page("1f4"));
    for len in 2..MAX_LEN {
        assert_eq!(name(&key, len), deepest[..len]);
    }
}

#[test]
fn check_page_integrity_and_routing_before_using_any_row() {
    let encode = |rows: &Rows| {
        let mut bytes = serde_json::to_vec(rows).unwrap();
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        bytes
    };
    let key = "0".repeat(64);
    let mut rows = Rows::default();
    rows.rows.insert(
        key.clone(),
        Row::Committed(super::hash(b"payload"), LogPosition::MIN),
    );
    let mut bytes = encode(&rows);
    assert!(Rows::decode("00", &bytes).is_ok());
    for wrong in ["01", "001", "40", "00F", "0", ""] {
        assert!(matches!(
            Rows::decode(wrong, &bytes),
            Err(Error::InvalidReceipt)
        ));
    }
    bytes[0] ^= 1;
    assert!(matches!(
        Rows::decode("00", &bytes),
        Err(Error::InvalidReceipt)
    ));
    rows.rows
        .insert(key, Row::Committed("bad".to_owned(), LogPosition::MIN));
    assert!(matches!(
        Rows::decode("00", &encode(&rows)),
        Err(Error::InvalidReceipt)
    ));
}

pub(super) struct Page {
    pub(super) path: String,
    tag: ETag,
    pub(super) body: Rows,
}

impl Page {
    pub(super) async fn load(store: &Storage, path: &str) -> Result<Option<Arc<Self>>, Error> {
        Self::refresh(store, path, None).await
    }

    // A cached page is usable for a read only after the store confirms its
    // ETag. A changed page comes back in the same request.
    async fn refresh(
        store: &Storage,
        path: &str,
        cached: Option<Arc<Self>>,
    ) -> Result<Option<Arc<Self>>, Error> {
        let id = path.rsplit('/').next().unwrap();
        if !valid_page(id) {
            return Err(Error::InvalidReceipt);
        }
        let result = match &cached {
            Some(page) => store.get_if_modified(path, &page.tag).await,
            None => store.get_with_e_tag(path).await.map(Some),
        };
        match result {
            Ok(None) => Ok(cached),
            Ok(Some((data, Some(tag)))) => {
                let mut body = Rows::decode(id, &data)?;
                if let Some(page) = cached {
                    body.reuse_completions(&page.body);
                }
                Ok(Some(Arc::new(Self {
                    path: path.to_owned(),
                    tag,
                    body,
                })))
            }
            Ok(Some((_, None))) => Err(Error::InvalidReceipt),
            Err(StorageError::NotFound { .. }) => Ok(None),
            Err(e) => Err(Arc::new(e).into()),
        }
    }

    async fn save(
        store: &Storage,
        path: &str,
        body: Rows,
        tag: Option<&ETag>,
    ) -> Result<Option<Arc<Self>>, Error> {
        let mut bytes = serde_json::to_vec(&body).map_err(|_| Error::InvalidReceipt)?;
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_be_bytes());
        let mode = tag.map_or(PutMode::Create, ETag::update);
        match store.put_bytes(path, bytes, mode.into()).await {
            Ok(Some(tag)) => Ok(Some(Arc::new(Self {
                path: path.to_owned(),
                tag,
                body,
            }))),
            Ok(None) => Err(Error::InvalidReceipt),
            Err(StorageError::AlreadyExists { .. } | StorageError::Precondition { .. }) => Ok(None),
            Err(e) => Err(Arc::new(e).into()),
        }
    }

    pub(super) async fn unchanged(&self, store: &Storage, key: &str) -> Result<bool, Error> {
        match store.confirm_same(&self.path, &self.tag).await {
            Ok(true) => Ok(true),
            Ok(false) => Ok(Self::load(store, &self.path)
                .await?
                .is_some_and(|p| p.body.rows.get(key) == self.body.rows.get(key))),
            Err(StorageError::NotFound { .. }) => Ok(false),
            Err(e) => Err(Arc::new(e).into()),
        }
    }

    // Only delete rows proven to be archived. Preserve pending neighbors
    // and concurrent inserts, even when the last visible row was retired.
    pub(super) async fn retire(
        self: &Arc<Self>,
        store: &Storage,
        keys: &[String],
    ) -> Result<Arc<Self>, Error> {
        let mut current = self.clone();
        for _ in 0..CLAIM_ATTEMPTS {
            let mut body = current.body.clone();
            for key in keys {
                body.rows.remove(key);
            }
            if body.rows.len() == current.body.rows.len() {
                return Ok(current);
            }
            body.retirements = body
                .retirements
                .checked_add(1)
                .ok_or(Error::InvalidReceipt)?;
            if let Some(saved) = Self::save(store, &self.path, body, Some(&current.tag)).await? {
                return Ok(saved);
            }
            current = Self::load(store, &self.path)
                .await?
                .ok_or(Error::InvalidReceipt)?;
        }
        Err(Error::LogContentionRetry)
    }
}

// Keep the 64 primaries and at most 256 empty first-level children.
// An ETag lets us reuse a retired page without a failed create and GET.
// A cache hit alone never establishes whether a claim exists.
#[derive(Default)]
pub(in crate::writer) struct Hot(Mutex<BTreeMap<String, Arc<Page>>>);

pub(super) struct Claimed {
    pub(super) pages: Vec<Arc<Page>>,
    pub(super) primary: PrimaryClaim,
}

#[derive(PartialEq, Eq)]
pub(super) enum PrimaryClaim {
    // One create or update against the previously cached primary.
    Direct,
    // All proposed rows were inserted together after a page read.
    Reloaded,
    // At least one key already existed or needed an overflow page.
    Incomplete,
}

impl Hot {
    // The durable group gives these rows their final answers. Keep the
    // original ETag so the next successful page CAS can write the shorter
    // rows along with a new claim. Never modify a shared page snapshot.
    pub(super) fn complete_group(&self, id: &[u8; 16]) {
        for page in self.0.lock().unwrap().values_mut() {
            let Some(page) = Arc::get_mut(page) else {
                continue;
            };
            for row in page.body.rows.values_mut() {
                let Row::Pending(r) = row else { continue };
                if let Some(m) = r.member.as_ref().filter(|m| m.shared && &m.upload_id == id) {
                    *row = Row::Committed(
                        std::mem::take(&mut r.payload),
                        r.position + m.index as usize,
                    );
                }
            }
        }
    }

    fn cached(&self, id: &str) -> Option<Arc<Page>> {
        if id.len() > 3 {
            return None;
        }
        self.0.lock().unwrap().get(id).cloned()
    }

    pub(super) fn remember(&self, page: &Arc<Page>) {
        let id = page.path.rsplit('/').next().unwrap();
        if id.len() == 2 || (id.len() == 3 && page.body.rows.is_empty()) {
            self.0.lock().unwrap().insert(id.to_owned(), page.clone());
        } else if id.len() == 3 {
            self.0.lock().unwrap().remove(id);
        }
    }

    pub(super) async fn find(
        &self,
        store: &Storage,
        prefix: &str,
        key: &str,
    ) -> Result<Option<(Row, Arc<Page>)>, Error> {
        let pages = self.read(store, prefix, &[key]).await?;
        Ok(pages
            .into_iter()
            .next()
            .flatten()
            .map(|p| (p.body.rows[key].clone(), p)))
    }

    // One read per page even when a batch retries all of its members.
    pub(super) async fn read(
        &self,
        store: &Storage,
        prefix: &str,
        keys: &[&str],
    ) -> Result<Vec<Option<Arc<Page>>>, Error> {
        let mut pages = BTreeMap::new();
        let mut result = Vec::with_capacity(keys.len());
        for &key in keys {
            let mut found = None;
            for len in 2..=MAX_LEN {
                let id = name(key, len);
                let page = match pages.entry(id) {
                    std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::btree_map::Entry::Vacant(e) => {
                        let path = format!("{prefix}/{ROOT}/{}", e.key());
                        let page = Page::refresh(store, &path, self.cached(e.key())).await?;
                        if let Some(page) = &page {
                            self.remember(page);
                        }
                        e.insert(page)
                    }
                };
                let Some(page) = page else { break };
                if page.body.rows.contains_key(key) {
                    found = Some(page.clone());
                    break;
                }
                if !page.body.sealed {
                    break;
                }
            }
            result.push(found);
        }
        Ok(result)
    }

    // All keys here share a primary shard. Keep the results in input order.
    pub(super) async fn claim(
        &self,
        store: &Storage,
        prefix: &str,
        rows: &[(&str, &Row)],
        refresh_primary: bool,
    ) -> Result<Claimed, Error> {
        let mut primary = PrimaryClaim::Incomplete;
        let mut result = vec![None; rows.len()];
        let mut todo = vec![(2, (0..rows.len()).collect::<Vec<_>>())];
        while let Some((len, indices)) = todo.pop() {
            let first = rows[indices[0]].0;
            let id = name(first, len);
            let path = format!("{prefix}/{ROOT}/{id}");
            let mut current = self.cached(&id);
            // A cached collision could have been retired. A sealed page
            // missing these keys can still route them without another GET.
            let read_first =
                refresh_primary && len == 2 && !current.as_ref().is_some_and(|p| p.body.sealed);
            let refresh = read_first
                || current
                    .as_ref()
                    .is_some_and(|p| indices.iter().any(|&i| p.body.rows.contains_key(rows[i].0)));
            if refresh {
                current = Page::refresh(store, &path, current).await?;
            }
            for attempt in 0..=CLAIM_ATTEMPTS {
                if attempt == CLAIM_ATTEMPTS {
                    return Err(Error::LogContentionRetry);
                }
                let mut body = current.as_ref().map(|p| p.body.clone()).unwrap_or_default();
                let mut inserted = Vec::new();
                let mut next = BTreeMap::<char, Vec<usize>>::new();
                for &i in &indices {
                    let (key, row) = rows[i];
                    if body.rows.contains_key(key) {
                        result[i] = current.clone();
                        continue;
                    }
                    if body.sealed || body.rows.len() == CAPACITY {
                        body.sealed = true;
                        next.entry(child(key, len)).or_default().push(i);
                    } else {
                        body.rows.insert(key.to_owned(), row.clone());
                        inserted.push(i);
                    }
                }
                let page = if inserted.is_empty()
                    && current
                        .as_ref()
                        .is_some_and(|p| p.body.sealed == body.sealed)
                {
                    current.unwrap()
                } else if let Some(saved) =
                    Page::save(store, &path, body, current.as_ref().map(|p| &p.tag)).await?
                {
                    saved
                } else {
                    current = Page::refresh(store, &path, current).await?;
                    continue;
                };
                self.remember(&page);
                if len == 2 && inserted.len() == rows.len() {
                    // A page read after the manifest cannot prove absence
                    // at the earlier read, even if the first PUT succeeds.
                    primary = if !refresh && attempt == 0 {
                        PrimaryClaim::Direct
                    } else {
                        PrimaryClaim::Reloaded
                    };
                }
                for i in inserted {
                    result[i] = Some(page.clone());
                }
                todo.extend(next.into_values().map(|v| (len + 1, v)));
                break;
            }
        }
        let pages = result
            .into_iter()
            .map(|p| p.ok_or(Error::InvalidReceipt))
            .collect::<Result<_, _>>()?;
        Ok(Claimed { pages, primary })
    }

    // Rebase a failed CAS only for rows that still match the exact claim
    // previously observed. Other members can still finish after a peer
    // moved, completed or archived one key.
    pub(super) async fn update(
        &self,
        store: &Storage,
        expected: &Arc<Page>,
        rows: &[(&str, &Row, &Row)],
    ) -> Result<Vec<Option<Arc<Page>>>, Error> {
        let mut current = expected.clone();
        for _ in 0..CLAIM_ATTEMPTS {
            let mut body = current.body.clone();
            let mut changed = Vec::new();
            for (i, &(key, prior, row)) in rows.iter().enumerate() {
                if let Some(existing) = body.rows.get_mut(key) {
                    if existing == prior {
                        *existing = row.clone();
                        changed.push(i);
                    }
                }
            }
            let mut result = vec![None; rows.len()];
            if changed.is_empty() {
                return Ok(result);
            }
            if let Some(saved) = Page::save(store, &current.path, body, Some(&current.tag)).await? {
                self.remember(&saved);
                for i in changed {
                    result[i] = Some(saved.clone());
                }
                return Ok(result);
            }
            current = Page::load(store, &current.path)
                .await?
                .ok_or(Error::InvalidReceipt)?;
        }
        Err(Error::LogContentionRetry)
    }
}
