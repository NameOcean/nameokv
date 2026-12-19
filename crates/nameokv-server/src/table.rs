//! A hash table that keeps its slots in hash order, for the keyspace,
//! hashes, sets and the sorted-set index.
//!
//! Entries live densely in fixed-size chunks; a slot array of
//! `(32-bit hash, entry index)` finds them. A slot's home is the hash
//! scaled to the array (`h * homes >> 32`, so any size works and arrays
//! grow by half, not double), collisions go to the next free slot
//! (linear probing, no wrap-around), and slots stay sorted by hash. That order gives what a
//! general-purpose map can't:
//!
//! - SCAN in O(COUNT): a cursor is a point in hash space and its home slot
//!   is where to resume. Growing or shrinking keeps the order, so cursors
//!   stay valid.
//! - Resizing without pauses. A resize moves slots to the new array a few
//!   homes per write, in hash order, so one hash boundary says which array
//!   holds a key, and a scan reads the new array up to the boundary and the
//!   old one after it. The entries never move (chunks don't reallocate).
//! - A random entry is one index into the dense entries.
//!
//! Up to [`LINEAR_MAX`] entries there are no slots at all: lookups compare
//! keys in order, which is faster and smaller for the many tiny hashes and
//! sets a keyspace usually holds.

use std::sync::Arc;

/// Entries up to this many are found by comparing keys, without slots.
const LINEAR_MAX: usize = 8;
/// Collections up to this size are scanned in one call, as the reference
/// server does for its compact encodings.
const SCAN_ALL: usize = 128;
/// Entries per chunk.
const CHUNK: usize = 1024;
/// Slot arrays up to this many homes are resized in one go.
const SYNC_RESIZE: usize = 1 << 12;
/// Slots added at a time past the last home, when a run of slots
/// overflows the array's end (usually by one or two).
const TAIL: usize = 8;
/// Old homes moved per write while a resize is in progress.
const MIGRATE_STEP: usize = 16;

/// The table hash of a key: the top half of the scan hash.
fn hash32(key: &[u8]) -> u32 {
    (crate::scan::hash(key) >> 32) as u32
}

/// Something with a key (a set member, a hash field, a keyspace key).
pub trait Keyed {
    fn key(&self) -> &[u8];
}

impl Keyed for Vec<u8> {
    fn key(&self) -> &[u8] {
        self
    }
}

impl<V> Keyed for (Vec<u8>, V) {
    fn key(&self) -> &[u8] {
        &self.0
    }
}

impl<V> Keyed for (crate::key::Key, V) {
    fn key(&self) -> &[u8] {
        &self.0
    }
}

impl<V> Keyed for (Arc<[u8]>, V) {
    fn key(&self) -> &[u8] {
        &self.0
    }
}

/// Entries in chunks of [`CHUNK`]: indexes are stable and growing never
/// copies more than one chunk. Each chunk grows like a `Vec` up to
/// [`CHUNK`], so small tables stay small and the last chunk of a big one
/// doesn't hold a full chunk's worth of room (a keyspace has 1024 tables,
/// one per stripe).
#[derive(Debug, Clone)]
struct Chunks<T> {
    chunks: Vec<Vec<T>>,
    len: usize,
}

impl<T> Default for Chunks<T> {
    fn default() -> Self {
        Chunks {
            chunks: Vec::new(),
            len: 0,
        }
    }
}

impl<T> Chunks<T> {
    fn get(&self, i: usize) -> &T {
        &self.chunks[i / CHUNK][i % CHUNK]
    }

    fn get_mut(&mut self, i: usize) -> &mut T {
        &mut self.chunks[i / CHUNK][i % CHUNK]
    }

    fn push(&mut self, item: T) {
        if self.len % CHUNK == 0 {
            self.chunks.push(Vec::new());
        }
        self.chunks.last_mut().expect("a chunk").push(item);
        self.len += 1;
    }

    fn pop(&mut self) -> T {
        let last = self.chunks.last_mut().expect("not empty");
        let item = last.pop().expect("chunks are never empty");
        if last.is_empty() {
            self.chunks.pop();
        }
        self.len -= 1;
        item
    }

    /// Removes entry `i`, moving the last one into its place.
    fn swap_remove(&mut self, i: usize) -> T {
        let last = self.pop();
        if i == self.len {
            last
        } else {
            std::mem::replace(self.get_mut(i), last)
        }
    }

    /// Removes entry `i` keeping the order (one chunk only).
    fn remove_ordered(&mut self, i: usize) -> T {
        debug_assert!(self.len <= CHUNK);
        let item = self.chunks[0].remove(i);
        if self.chunks[0].is_empty() {
            self.chunks.clear();
        }
        self.len -= 1;
        item
    }

    fn iter(&self) -> Iter<'_, T> {
        self.chunks.iter().flatten()
    }

    fn bytes(&self) -> usize {
        self.chunks.iter().map(Vec::capacity).sum::<usize>() * size_of::<T>()
            + self.chunks.capacity() * size_of::<Vec<T>>()
    }
}

/// Iterator over a table's entries (storage order).
pub type Iter<'a, T> = std::iter::Flatten<std::slice::Iter<'a, Vec<T>>>;

/// A slot: hash in the top 32 bits, entry index + 1 in the low 32 (0 =
/// empty). Sorting slots sorts by hash, and a zeroed array is empty.
type Slot = u64;

fn slot(h: u32, idx: usize) -> Slot {
    (h as u64) << 32 | (idx as u64 + 1)
}

fn slot_hash(s: Slot) -> u32 {
    (s >> 32) as u32
}

fn slot_idx(s: Slot) -> usize {
    (s as u32) as usize - 1
}

fn is_free(s: Slot) -> bool {
    s as u32 == 0
}

/// `homes` home slots plus any overflow at the end, sorted by hash.
#[derive(Debug, Clone, Default)]
struct Slots {
    s: Vec<Slot>,
    homes: usize,
}

impl Slots {
    fn new(homes: usize) -> Slots {
        Slots {
            s: vec![0; homes],
            homes,
        }
    }

    fn homes(&self) -> usize {
        self.homes
    }

    /// Appends past the last home. A plain `push` on a full array would
    /// double its capacity for a slot or two: across many tables (a
    /// keyspace of 1024 stripes) that cost ~4 bytes per key.
    fn push(&mut self, s: Slot) {
        if self.s.len() == self.s.capacity() {
            self.s.reserve_exact(TAIL);
        }
        self.s.push(s);
    }

    fn home(&self, h: u32) -> usize {
        ((h as u64 * self.homes as u64) >> 32) as usize
    }

    /// The position of the slot with hash `h` whose entry `is` the one.
    fn find(&self, h: u32, is: impl Fn(usize) -> bool) -> Option<usize> {
        let mut i = self.home(h);
        while let Some(&s) = self.s.get(i) {
            if is_free(s) || slot_hash(s) > h {
                return None;
            }
            if slot_hash(s) == h && is(slot_idx(s)) {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// The position of a slot with a hash in `lo..=hi` whose entry `is`
    /// the one.
    fn find_in(&self, lo: u32, hi: u32, is: impl Fn(usize) -> bool) -> Option<usize> {
        let last_home = self.home(hi);
        let mut i = self.home(lo);
        while let Some(&s) = self.s.get(i) {
            if is_free(s) || slot_hash(s) > hi {
                // Free homes may come before `hi`'s home, not after it.
                if i >= last_home {
                    return None;
                }
            } else if slot_hash(s) >= lo && is(slot_idx(s)) {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// Puts a slot in hash order, shifting the run after it.
    fn place(&mut self, new: Slot) {
        let h = slot_hash(new);
        let mut i = self.home(h);
        while i < self.s.len() && !is_free(self.s[i]) && slot_hash(self.s[i]) <= h {
            i += 1;
        }
        if i == self.s.len() {
            self.push(new);
            return;
        }
        if is_free(self.s[i]) {
            self.s[i] = new;
            return;
        }
        let gap = (i + 1..self.s.len())
            .find(|&j| is_free(self.s[j]))
            .unwrap_or_else(|| {
                self.push(0);
                self.s.len() - 1
            });
        self.s.copy_within(i..gap, i + 1);
        self.s[i] = new;
    }

    /// Clears position `at`, pulling displaced slots after it one step
    /// towards home (so lookups never meet a hole).
    fn remove_at(&mut self, at: usize) {
        let mut j = at + 1;
        while j < self.s.len() && !is_free(self.s[j]) && self.home(slot_hash(self.s[j])) < j {
            self.s[j - 1] = self.s[j];
            j += 1;
        }
        self.s[j - 1] = 0;
        while self.s.len() > self.homes() && self.s.last() == Some(&0) {
            self.s.pop();
        }
    }

    /// Points the slot of entry `from` (hash `h`) at `to`.
    fn repoint(&mut self, h: u32, from: usize, to: usize) {
        let at = self.find(h, |i| i == from).expect("slot of a live entry");
        self.s[at] = slot(h, to);
    }

    /// Occupied slots in order, from position `start`, with hash at least
    /// `from`.
    fn from(&self, from: u32) -> impl Iterator<Item = Slot> + '_ {
        self.s[self.home(from).min(self.s.len())..]
            .iter()
            .copied()
            .filter(move |&s| !is_free(s) && slot_hash(s) >= from)
    }

    /// Builds slots for already sorted ones.
    fn build(homes: usize, sorted: impl Iterator<Item = Slot>) -> Slots {
        let mut t = Slots::new(homes);
        let mut next = 0;
        for s in sorted {
            // Hash order keeps homes non-decreasing, so each slot goes at
            // its home or right after the previous one.
            let at = t.home(slot_hash(s)).max(next);
            if at == t.s.len() {
                t.push(s);
            } else {
                t.s[at] = s;
            }
            next = at + 1;
        }
        t
    }
}

/// A resize in progress: slots still in the old array.
#[derive(Debug, Clone)]
struct Old {
    slots: Slots,
    /// Old homes below this have moved to the new array.
    next_home: usize,
}

impl Old {
    /// Hashes below this live in the new array: those whose old home is
    /// below `next_home` (`h * homes < next_home << 32`).
    fn boundary(&self) -> u64 {
        let homes = self.slots.homes as u64;
        ((self.next_home as u64) << 32).div_ceil(homes)
    }
}

#[derive(Debug, Clone)]
pub struct Table<T> {
    entries: Chunks<T>,
    /// The slot array (the new one during a resize); empty while the
    /// table is small.
    slots: Slots,
    old: Option<Box<Old>>,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Table {
            entries: Chunks::default(),
            slots: Slots::default(),
            old: None,
        }
    }
}

impl<T: Keyed> Table<T> {
    pub fn with_capacity(_n: usize) -> Self {
        Table::default()
    }

    pub fn len(&self) -> usize {
        self.entries.len
    }

    pub fn is_empty(&self) -> bool {
        self.entries.len == 0
    }

    pub fn iter(&self) -> Iter<'_, T> {
        self.entries.iter()
    }

    /// Entries in storage order. Changing a key through this breaks the
    /// table; it's for values.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.entries.chunks.iter_mut().flatten()
    }

    fn linear(&self) -> bool {
        self.slots.s.is_empty()
    }

    /// The slot array holding hash `h`.
    fn side(&self, h: u32) -> &Slots {
        match &self.old {
            Some(old) if h as u64 >= old.boundary() => &old.slots,
            _ => &self.slots,
        }
    }

    fn side_mut(&mut self, h: u32) -> &mut Slots {
        match &mut self.old {
            Some(old) if h as u64 >= old.boundary() => &mut old.slots,
            _ => &mut self.slots,
        }
    }

    fn find(&self, key: &[u8]) -> Option<usize> {
        if self.linear() {
            return self.entries.iter().position(|e| e.key() == key);
        }
        let h = hash32(key);
        let side = self.side(h);
        let at = side.find(h, |i| self.entries.get(i).key() == key)?;
        Some(slot_idx(side.s[at]))
    }

    /// The index of an entry whose [`crate::scan::hash`] starts with the
    /// top `bits` bits of `prefix` and that `is` accepts, found through
    /// the slots without the key (for an index that keeps hash prefixes
    /// instead of keys; `bits` at most 32). `is` also sees other entries
    /// (every entry of a small table), so it checks the hash itself.
    pub fn index_by_hash(&self, prefix: u64, bits: u32, is: impl Fn(&T) -> bool) -> Option<usize> {
        if self.linear() {
            return self.entries.iter().position(is);
        }
        let lo = ((prefix >> 32) as u32) & u32::MAX.checked_shl(32 - bits).unwrap_or(0);
        let hi = lo | u32::MAX.checked_shr(bits).unwrap_or(0);
        let is = |i: usize| is(self.entries.get(i));
        let mut sides = [Some(self.side(lo)), None];
        if !std::ptr::eq(self.side(lo), self.side(hi)) {
            sides[1] = Some(self.side(hi));
        }
        sides
            .into_iter()
            .flatten()
            .find_map(|side| side.find_in(lo, hi, is).map(|at| slot_idx(side.s[at])))
    }

    pub fn get(&self, key: &[u8]) -> Option<&T> {
        self.find(key).map(|i| self.entries.get(i))
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut T> {
        self.find(key).map(|i| self.entries.get_mut(i))
    }

    /// Where `key`'s entry is, for [`Table::at_mut`]: one lookup for code
    /// that decides between reading an entry and removing it.
    pub fn index_of(&self, key: &[u8]) -> Option<usize> {
        self.find(key)
    }

    /// The entry at an index from [`Table::index_of`], valid until the
    /// table next changes.
    pub fn at_mut(&mut self, i: usize) -> &mut T {
        self.entries.get_mut(i)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.find(key).is_some()
    }

    /// Moves up to `homes` old homes to the new array.
    fn migrate(&mut self, homes: usize) {
        let Some(old) = &mut self.old else { return };
        for _ in 0..homes {
            let m = old.next_home;
            if m >= old.slots.homes() {
                self.old = None;
                return;
            }
            // Lower homes are gone and removal shifts back, so every slot
            // of home `m` comes to position `m` in turn.
            while let Some(&s) = old.slots.s.get(m).filter(|&&s| !is_free(s)) {
                old.slots.remove_at(m);
                self.slots.place(s);
            }
            old.next_home += 1;
        }
    }

    /// Starts moving to `homes` homes (at once for small arrays).
    fn resize(&mut self, homes: usize) {
        self.migrate(usize::MAX);
        let old = std::mem::replace(&mut self.slots, Slots::new(homes));
        self.old = Some(Box::new(Old {
            slots: old,
            next_home: 0,
        }));
        let step = if homes <= SYNC_RESIZE {
            usize::MAX
        } else {
            MIGRATE_STEP
        };
        self.migrate(step);
    }

    /// Builds slots from scratch (or drops them for a small table).
    fn rebuild(&mut self) {
        self.old = None;
        self.slots = Slots::default();
        if self.entries.len <= LINEAR_MAX {
            return;
        }
        let mut sorted: Vec<Slot> = self
            .entries
            .iter()
            .enumerate()
            .map(|(i, e)| slot(hash32(e.key()), i))
            .collect();
        sorted.sort_unstable();
        self.slots = Slots::build(Self::homes_for(self.entries.len), sorted.into_iter());
    }

    /// Homes for `n` entries: at most 3/4 full, and room to grow by a
    /// third before the next resize (as after growing by half).
    fn homes_for(n: usize) -> usize {
        (n * 4 / 3 + 1) * 3 / 2
    }

    /// Adds an entry whose key isn't in the table.
    pub(crate) fn push_new(&mut self, item: T) {
        let idx = self.entries.len;
        let h = (!self.linear()).then(|| hash32(item.key()));
        self.entries.push(item);
        let Some(h) = h else {
            if self.entries.len > LINEAR_MAX {
                self.rebuild();
            }
            return;
        };
        self.migrate(MIGRATE_STEP);
        self.side_mut(h).place(slot(h, idx));
        // Full past 3/4: half again as many homes, so a table is 1/2 to
        // 3/4 full (doubling left it 3/8 to 3/4, ~3 bytes a key more).
        if self.entries.len * 4 > 3 * self.slots.homes() {
            self.resize(self.slots.homes() * 3 / 2 + 1);
        }
    }

    /// Inserts `item`, returning the entry it replaced (same key).
    pub fn insert(&mut self, item: T) -> Option<T> {
        match self.find(item.key()) {
            Some(i) => Some(std::mem::replace(self.entries.get_mut(i), item)),
            None => {
                self.push_new(item);
                None
            }
        }
    }

    /// Inserts `item` if its key is new; returns whether it was.
    pub fn insert_new(&mut self, item: T) -> bool {
        if self.contains(item.key()) {
            return false;
        }
        self.push_new(item);
        true
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<T> {
        if self.linear() {
            let idx = self.entries.iter().position(|e| e.key() == key)?;
            return Some(self.entries.remove_ordered(idx));
        }
        self.migrate(MIGRATE_STEP);
        let h = hash32(key);
        let entries = &self.entries;
        let side = match &self.old {
            Some(old) if h as u64 >= old.boundary() => &old.slots,
            _ => &self.slots,
        };
        let at = side.find(h, |i| entries.get(i).key() == key)?;
        let idx = slot_idx(side.s[at]);
        self.side_mut(h).remove_at(at);
        let item = if self.entries.len <= SCAN_ALL {
            // Small: close the hole in order (keeps insertion order, like
            // the reference server's compact encodings).
            for s in self
                .slots
                .s
                .iter_mut()
                .chain(self.old.iter_mut().flat_map(|o| o.slots.s.iter_mut()))
            {
                if !is_free(*s) && slot_idx(*s) > idx {
                    *s -= 1;
                }
            }
            self.entries.remove_ordered(idx)
        } else {
            let last = self.entries.len - 1;
            if idx != last {
                let lh = hash32(self.entries.get(last).key());
                self.side_mut(lh).repoint(lh, last, idx);
            }
            self.entries.swap_remove(idx)
        };
        let n = self.entries.len;
        if n <= LINEAR_MAX / 2 {
            self.old = None;
            self.slots = Slots::default();
        } else if n * 8 < self.slots.homes() && self.slots.homes() > 16 {
            self.resize(self.slots.homes() / 2);
        }
        Some(item)
    }

    pub fn retain(&mut self, mut f: impl FnMut(&T) -> bool) {
        let before = self.entries.len;
        let mut kept = Chunks::default();
        for e in std::mem::take(&mut self.entries)
            .chunks
            .into_iter()
            .flatten()
        {
            if f(&e) {
                kept.push(e);
            }
        }
        self.entries = kept;
        if self.entries.len != before {
            self.rebuild();
        }
    }

    pub fn clear(&mut self) {
        *self = Table::default();
    }

    /// Bytes held by the entry chunks and slot arrays (not what entries
    /// point to).
    pub fn table_bytes(&self) -> usize {
        let slots = self.slots.s.capacity() + self.old.as_ref().map_or(0, |o| o.slots.s.capacity());
        self.entries.bytes() + slots * size_of::<Slot>()
    }

    /// Entry `i` of `0..len`, in the table's (arbitrary) storage order:
    /// for random picks.
    pub fn at(&self, i: usize) -> &T {
        self.entries.get(i)
    }

    /// A random entry, given a random number.
    pub fn random(&self, r: u64) -> Option<&T> {
        if self.is_empty() {
            return None;
        }
        Some(self.entries.get((r % self.len() as u64) as usize))
    }

    /// One SCAN call: entries with hash at least `cursor`, in hash order,
    /// about `count` of them, and the cursor to continue from (0 when
    /// done). Pages a table of any size, as the reference server pages its
    /// hashtable encoding; only the packed encodings (handled by the
    /// callers before a table is reached) come back whole. A tiny linear
    /// table still comes back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<&T>, u64) {
        self.scan_paged(cursor, count)
    }

    /// [`scan`](Self::scan); the name the keyspace's SCAN uses.
    pub fn scan_paged(&self, cursor: u64, count: usize) -> (Vec<&T>, u64) {
        if self.linear() {
            return (self.iter().collect(), 0);
        }
        let Ok(from) = u32::try_from(cursor) else {
            return (Vec::new(), 0);
        };
        // New array up to the resize boundary, then the old one.
        let boundary = self.old.as_ref().map_or(u64::MAX, |o| o.boundary());
        let new = self
            .slots
            .from(from)
            .take_while(|&s| (slot_hash(s) as u64) < boundary);
        let rest = self.old.iter().flat_map(|o| {
            let start = from.max(u32::try_from(boundary).unwrap_or(u32::MAX));
            o.slots
                .from(start)
                .filter(move |&s| slot_hash(s) as u64 >= boundary)
        });
        let mut out = Vec::new();
        let mut last = None;
        for s in new.chain(rest) {
            let h = slot_hash(s);
            // Never split equal hashes between calls.
            if out.len() >= count.max(1) && last != Some(h) {
                return (out, h as u64);
            }
            last = Some(h);
            out.push(self.entries.get(slot_idx(s)));
        }
        (out, 0)
    }

    /// Checks the invariants (tests).
    #[cfg(test)]
    fn check(&self) {
        if self.linear() {
            assert!(self.len() <= LINEAR_MAX);
            assert!(self.old.is_none());
            return;
        }
        let mut seen = vec![false; self.len()];
        let boundary = self.old.as_ref().map_or(u64::MAX, |o| o.boundary());
        let mut sides = vec![(&self.slots, true)];
        if let Some(o) = &self.old {
            sides.push((&o.slots, false));
        }
        for (side, is_new) in sides {
            let mut prev: Option<u32> = None;
            for (i, &s) in side.s.iter().enumerate() {
                if is_free(s) {
                    continue;
                }
                let h = slot_hash(s);
                assert_eq!(h, hash32(self.entries.get(slot_idx(s)).key()));
                assert_eq!((h as u64) < boundary, is_new, "slot on the wrong side");
                assert!(prev.is_none_or(|p| p <= h), "slots out of order");
                prev = Some(h);
                let home = side.home(h);
                assert!(home <= i);
                assert!(side.s[home..i].iter().all(|&s| !is_free(s)));
                assert!(!seen[slot_idx(s)]);
                seen[slot_idx(s)] = true;
            }
        }
        assert!(seen.iter().all(|&x| x));
    }
}

impl<T: Keyed> FromIterator<T> for Table<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut t = Table::default();
        t.extend(iter);
        t
    }
}

impl<T: Keyed> Extend<T> for Table<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        for item in iter {
            self.insert(item);
        }
    }
}

impl<T> IntoIterator for Table<T> {
    type Item = T;
    type IntoIter = std::iter::Flatten<std::vec::IntoIter<Vec<T>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.chunks.into_iter().flatten()
    }
}

impl<'a, T> IntoIterator for &'a Table<T> {
    type Item = &'a T;
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.chunks.iter().flatten()
    }
}

impl<T: Keyed + PartialEq> PartialEq for Table<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|e| other.get(e.key()) == Some(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    /// A run of slots past the last home adds a few slots, not a second
    /// array's worth (a `Vec` doubling on a full array did that to about a
    /// third of the tables).
    #[test]
    fn overflowing_the_last_home_adds_a_tail_only() {
        let mut overflowed = 0;
        for t in 0..300 {
            let mut table: Table<(Vec<u8>, u32)> = Table::default();
            // Sizes from ~1/2 to 3/4 full, so some tables are nearly full.
            for i in 0..2000 + 7 * t as u32 {
                table.insert((format!("t{t}-k{i}").into_bytes(), i));
            }
            let homes = table.slots.homes();
            overflowed += usize::from(table.slots.s.len() > homes);
            assert!(
                table.slots.s.capacity() <= homes + 4 * TAIL,
                "{} slots of capacity for {homes} homes",
                table.slots.s.capacity()
            );
        }
        assert!(overflowed > 0, "no table ran past its last home");
    }

    #[test]
    fn behaves_like_a_map() {
        let mut t: Table<(Vec<u8>, u32)> = Table::default();
        let mut model: HashMap<Vec<u8>, u32> = HashMap::new();
        let mut x = 0x2545f4914f6cdd1du64;
        let mut migrating = 0;
        for step in 0..300_000u32 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // Grow past the in-one-go resize size, then shrink to nothing.
            let span = if step < 180_000 {
                20_000
            } else {
                300_000 - step as u64
            };
            let k = format!("k{}", x % span.max(1)).into_bytes();
            if x % 3 == 0 || step >= 180_000 {
                assert_eq!(t.remove(&k).map(|e| e.1), model.remove(&k));
            } else {
                assert_eq!(
                    t.insert((k.clone(), step)).map(|e| e.1),
                    model.insert(k, step)
                );
            }
            migrating += t.old.is_some() as u32;
            if step % 7_919 == 0 || (t.old.is_some() && step % 97 == 0) {
                t.check();
                assert_eq!(t.len(), model.len());
                for (k, v) in &model {
                    assert_eq!(t.get(k).map(|e| e.1), Some(*v));
                }
            }
        }
        t.check();
        assert!(migrating > 0, "the test never saw a resize in progress");
    }

    #[test]
    fn scan_visits_survivors_across_resizes() {
        let mut t: Table<Vec<u8>> = (0..20_000).map(|i| format!("m{i}").into_bytes()).collect();
        t.check();
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut calls = 0;
        loop {
            let (got, next) = t.scan(cursor, 10);
            seen.extend(got.into_iter().cloned());
            calls += 1;
            // Churn between calls: grow past a resize, then shrink.
            if calls % 50 == 0 && calls < 1000 {
                for j in 0..8_000 {
                    t.insert(format!("x{calls}-{j}").into_bytes());
                }
            } else if calls % 50 == 25 {
                let doomed: Vec<Vec<u8>> = t
                    .iter()
                    .filter(|k| k.starts_with(b"x"))
                    .take(9_000)
                    .cloned()
                    .collect();
                for k in doomed {
                    t.remove(&k);
                }
            }
            if calls % 10 == 0 {
                t.check();
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        t.check();
        for i in 0..20_000 {
            assert!(seen.contains(format!("m{i}").as_bytes()), "m{i} missed");
        }
        assert!(
            calls > 1000,
            "a call returns about COUNT entries ({calls} calls)"
        );
    }

    #[test]
    fn small_tables_have_no_slots() {
        let mut t: Table<Vec<u8>> = Table::default();
        for i in 0..LINEAR_MAX {
            t.insert(vec![i as u8]);
        }
        assert!(t.linear());
        t.insert(vec![99]);
        assert!(!t.linear());
        t.check();
        for i in 0..6 {
            t.remove(&[i as u8]);
        }
        assert!(t.linear());
        assert_eq!(t.scan(0, 1).0.len(), 3);
        // Removal keeps insertion order while small.
        let order: Vec<u8> = t.iter().map(|k| k[0]).collect();
        assert_eq!(order, [6, 7, 99]);
    }
}
