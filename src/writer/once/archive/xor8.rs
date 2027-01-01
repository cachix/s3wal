//! Static XOR filters for full run pages. A key selects one slot per lane.
//! The XOR of those three bytes must equal an independent fingerprint.
use super::{packed::Row, Filter, PAGE};

// Wire format: three equal lanes, about 1.25 bytes per 4096-key page entry.
// Skip the leading digest word used for routing. Words 1..4 select slots
// and byte 16 supplies the fingerprint. All words are big endian.
const LANE: usize = 1707;
pub(super) const SIZE: usize = 3 * LANE;

fn slots(words: [u32; 3]) -> [usize; 3] {
    std::array::from_fn(|i| i * LANE + words[i] as usize % LANE)
}

fn indices(row: &Row) -> [usize; 3] {
    let words = row[4..16].as_chunks::<4>().0;
    slots(std::array::from_fn(|i| u32::from_be_bytes(words[i])))
}

pub(super) fn possible(filter: &[u8], key: &str) -> bool {
    let [a, b, c] = slots(std::array::from_fn(|i| super::filter_word(key, i + 1)));
    let [fingerprint] = super::decode_hex(&key[32..34]).unwrap();
    filter[a] ^ filter[b] ^ filter[c] == fingerprint
}

pub(super) fn build(page: &[Row]) -> Option<Filter> {
    debug_assert_eq!(page.len(), PAGE);
    // Each slot tracks its degree and the XOR of row numbers. When just
    // one row remains, that XOR identifies it without an adjacency list.
    let mut slots = vec![(0u16, 0u16); SIZE];
    for (i, row) in page.iter().enumerate() {
        for slot in indices(row) {
            slots[slot].0 += 1;
            slots[slot].1 ^= i as u16;
        }
    }
    let mut ready = Vec::with_capacity(SIZE);
    for (slot, &(degree, _)) in slots.iter().enumerate() {
        if degree == 1 {
            ready.push(slot as u16);
        }
    }
    let mut order = Vec::with_capacity(PAGE);
    while let Some(slot) = ready.pop() {
        let (1, row) = slots[slot as usize] else {
            continue;
        };
        order.push((slot, row));
        for other in indices(&page[row as usize]) {
            let (degree, remaining) = &mut slots[other];
            *degree -= 1;
            *remaining ^= row;
            if *degree == 1 {
                ready.push(other as u16);
            }
        }
    }
    // A cycle or colliding triples can stall peeling. Never publish a
    // partial filter. The caller falls back to the original Bloom format.
    if order.len() != page.len() {
        return None;
    }
    let mut xor8 = vec![0; SIZE];
    for (slot, row) in order.into_iter().rev() {
        let row = &page[row as usize];
        let [a, b, c] = indices(row);
        // This slot is still zero and no later assignment can change it.
        xor8[slot as usize] = row[16] ^ xor8[a] ^ xor8[b] ^ xor8[c];
    }
    Some(Filter::Xor { xor8 })
}

#[test]
fn stored_slots_and_fingerprint_are_stable() {
    // Independent of the builder. The three words reduce to 0, 1 and 2.
    let mut bytes = vec![0; 5121];
    bytes[0] = 0x12;
    bytes[1708] = 0x45;
    bytes[3416] = 0xa5;
    let key = "ffffffff000006ab000006ac00000d58f2000000000000000000000000000000";
    assert!(possible(&bytes, key));
    bytes[3416] ^= 1;
    assert!(!possible(&bytes, key));
}
