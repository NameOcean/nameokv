//! Cursor iteration for the SCAN family.
//!
//! Elements are visited in order of a hash seeded once per process, and a
//! cursor is the lowest hash not visited yet. Because a cursor names a point
//! in hash space rather than a slot in a table, it stays valid however the
//! collection grows, shrinks or rehashes between calls: an element that
//! exists for the whole scan keeps its hash, and the scan passes every hash
//! once. That is the guarantee clients rely on: every such element is
//! returned at least once. Elements added or removed during the scan may or
//! may not be returned.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::{Arc, OnceLock};

/// The scan hash of `bytes`. Seeded randomly per process so clients can't
/// pile keys into one range.
pub fn hash(bytes: &[u8]) -> u64 {
    static SEED: OnceLock<RandomState> = OnceLock::new();
    SEED.get_or_init(RandomState::new).hash_one(bytes)
}

/// A random 64-bit number (not cryptographic).
pub fn random_u64() -> u64 {
    RandomState::new().hash_one(std::time::Instant::now())
}

/// Collections at most this big are returned in one call, as the reference
/// server does for its compact encodings.
const SMALL: usize = 128;

/// One call of an unindexed scan: walks all of `items` and keeps those in
/// the hash range starting at `cursor`. The range is sized so a scan takes
/// about 32 calls (or fewer, bigger ones for a large `count`). Returns the
/// kept items and the next cursor (0 when the scan is complete).
pub fn scan_range<T>(
    items: impl Iterator<Item = T>,
    hash_of: impl Fn(&T) -> u64,
    len: usize,
    cursor: u64,
    count: usize,
) -> (Vec<T>, u64) {
    let batch = count.max(len / 32).max(SMALL);
    let ranges = (len / batch).max(1).next_power_of_two() as u64;
    let shift = 64 - ranges.trailing_zeros();
    // End of the range holding `cursor`; ranges are hash prefixes, so this
    // works even if `len` (and so the range size) changed since the cursor
    // was issued.
    let end = if shift == 64 {
        None
    } else {
        ((cursor >> shift) + 1)
            .checked_shl(shift)
            .filter(|&e| e != 0)
    };
    let kept = items
        .filter(|item| {
            let h = hash_of(item);
            h >= cursor && end.is_none_or(|end| h < end)
        })
        .collect();
    (kept, end.unwrap_or(0))
}

/// The bucket of hash `h` among `2^bits`.
fn slot_of(h: u64, bits: u32) -> usize {
    if bits == 0 {
        0
    } else {
        (h >> (64 - bits)) as usize
    }
}

/// Hash-prefix buckets over a set of keys, so a keyspace SCAN does work in
/// proportion to COUNT rather than to the number of keys. Bucket `i` of
/// `2^bits` holds the keys whose hash starts with `i`; doubling splits each
/// bucket in two and halving merges pairs, so bucket boundaries are always
/// valid cursors.
#[derive(Clone, Default)]
pub struct ScanIndex {
    bits: u32,
    slots: Vec<Vec<(u64, Arc<[u8]>)>>,
    len: usize,
}

impl ScanIndex {
    fn slot_start(&self, slot: usize) -> u64 {
        // Only called for slot >= 1, so bits >= 1.
        (slot as u64) << (64 - self.bits)
    }

    pub fn insert(&mut self, h: u64, key: Arc<[u8]>) {
        if self.slots.is_empty() {
            self.slots.push(Vec::new());
        }
        let slot = slot_of(h, self.bits);
        self.slots[slot].push((h, key));
        self.len += 1;
        if self.len > 2 * self.slots.len() {
            self.resize(self.bits + 1);
        }
    }

    pub fn remove(&mut self, h: u64, key: &[u8]) {
        if self.slots.is_empty() {
            return;
        }
        let slot = slot_of(h, self.bits);
        let bucket = &mut self.slots[slot];
        if let Some(i) = bucket.iter().position(|(kh, k)| *kh == h && **k == *key) {
            bucket.swap_remove(i);
            self.len -= 1;
            if self.bits > 4 && self.len * 8 < self.slots.len() {
                self.resize(self.bits - 1);
            }
        }
    }

    fn resize(&mut self, bits: u32) {
        let mut slots = vec![Vec::new(); 1 << bits];
        for (h, key) in self.slots.drain(..).flatten() {
            let slot = slot_of(h, bits);
            slots[slot].push((h, key));
        }
        self.bits = bits;
        self.slots = slots;
    }

    pub fn clear(&mut self) {
        *self = ScanIndex::default();
    }

    /// Visits buckets from `cursor` until at least `count` keys were seen,
    /// calling `f` for each. Returns the next cursor (0 when done).
    pub fn scan(&self, cursor: u64, count: usize, mut f: impl FnMut(&Arc<[u8]>)) -> u64 {
        if self.slots.is_empty() {
            return 0;
        }
        let mut slot = slot_of(cursor, self.bits);
        let mut seen = 0;
        loop {
            // A cursor issued before a shrink may point inside a bucket.
            for (h, key) in &self.slots[slot] {
                if *h >= cursor {
                    f(key);
                    seen += 1;
                }
            }
            slot += 1;
            if slot == self.slots.len() {
                return 0;
            }
            if seen >= count {
                return self.slot_start(slot);
            }
        }
    }

    /// A key picked using the random number `r`, or `None` if empty.
    pub fn random(&self, r: u64) -> Option<&Arc<[u8]>> {
        if self.len == 0 {
            return None;
        }
        let n = self.slots.len();
        let start = (r as usize) % n;
        (0..n)
            .map(|i| &self.slots[(start + i) % n])
            .find(|b| !b.is_empty())
            .map(|b| &b[((r >> 32) as usize) % b.len()].1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn key(i: usize) -> Arc<[u8]> {
        Arc::from(format!("key:{i}").into_bytes())
    }

    fn full_scan(idx: &ScanIndex, count: usize) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let mut cursor = 0;
        loop {
            cursor = idx.scan(cursor, count, |k| out.push(k.to_vec()));
            if cursor == 0 {
                return out;
            }
        }
    }

    #[test]
    fn scans_everything_exactly_once() {
        let mut idx = ScanIndex::default();
        for i in 0..10_000 {
            idx.insert(hash(&key(i)), key(i));
        }
        let all = full_scan(&idx, 10);
        assert_eq!(all.len(), 10_000);
        assert_eq!(all.iter().collect::<HashSet<_>>().len(), 10_000);
    }

    /// Keys present for the whole scan are returned even while the index
    /// grows and shrinks between calls.
    #[test]
    fn survives_resizing_mid_scan() {
        let mut idx = ScanIndex::default();
        for i in 0..1000 {
            idx.insert(hash(&key(i)), key(i));
        }
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut round = 0;
        loop {
            cursor = idx.scan(cursor, 7, |k| {
                seen.insert(k.to_vec());
            });
            round += 1;
            // Grow a lot, then shrink back, while scanning.
            if round == 3 {
                for i in 1000..50_000 {
                    idx.insert(hash(&key(i)), key(i));
                }
            }
            if round == 6 {
                for i in 1000..50_000 {
                    idx.remove(hash(&key(i)), &key(i));
                }
            }
            if cursor == 0 {
                break;
            }
        }
        for i in 0..1000 {
            assert!(seen.contains(&key(i).to_vec()), "missed key:{i}");
        }
    }

    #[test]
    fn range_scan_covers_everything_as_size_changes() {
        let items: Vec<Vec<u8>> = (0..5000).map(|i| key(i).to_vec()).collect();
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut len = items.len();
        loop {
            let (got, next) = scan_range(items.iter(), |k| hash(k), len, cursor, 10);
            seen.extend(got.into_iter().cloned());
            cursor = next;
            // Pretend the collection's size swings around between calls.
            len = if len > 4000 { 300 } else { 90_000 };
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(seen.len(), items.len());
    }

    #[test]
    fn small_collections_come_back_in_one_call() {
        let items: Vec<Vec<u8>> = (0..100).map(|i| key(i).to_vec()).collect();
        let (got, next) = scan_range(items.iter(), |k| hash(k), items.len(), 0, 10);
        assert_eq!((got.len(), next), (100, 0));
    }

    #[test]
    fn random_finds_keys() {
        let mut idx = ScanIndex::default();
        assert!(idx.random(1).is_none());
        idx.insert(hash(b"only"), Arc::from(&b"only"[..]));
        for r in [0, 1, u64::MAX] {
            assert_eq!(&**idx.random(r).unwrap(), b"only");
        }
    }
}
