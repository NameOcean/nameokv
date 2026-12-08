//! A hash table that keeps its slots in hash order, for hashes, sets and
//! the sorted-set index.
//!
//! Entries live densely in a `Vec`; a slot array of `(hash, entry index)`
//! finds them. A slot's home is the top bits of the hash, collisions go to
//! the next free slot (linear probing, no wrap-around), and slots stay
//! sorted by hash. That order gives three things a general-purpose map
//! can't:
//!
//! - SCAN in O(COUNT): a cursor is a point in hash space (see
//!   [`crate::scan`]), and its home slot is where to resume. Growing or
//!   shrinking the table keeps the order, so cursors stay valid.
//! - A lookup stops at the first slot with a bigger hash.
//! - A random entry is one index into the dense entries.
//!
//! Up to [`LINEAR_MAX`] entries there are no slots at all: lookups compare
//! keys in order, which is faster and smaller for the many tiny hashes and
//! sets a keyspace usually holds.

use std::sync::Arc;

use crate::scan::hash;

/// Entries up to this many are found by comparing keys, without slots.
const LINEAR_MAX: usize = 8;
/// Collections up to this size are scanned in one call, as the reference
/// server does for its compact encodings.
const SCAN_ALL: usize = 128;
const EMPTY: u32 = u32::MAX;

/// Something with a key (a set member, a hash field).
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

impl<V> Keyed for (Arc<[u8]>, V) {
    fn key(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone, Copy)]
struct Slot {
    hash: u64,
    /// Index into `entries`, or `EMPTY`.
    idx: u32,
}

const FREE: Slot = Slot {
    hash: 0,
    idx: EMPTY,
};

#[derive(Debug, Clone)]
pub struct Table<T> {
    entries: Vec<T>,
    /// `2^bits` home slots plus any overflow at the end; empty while the
    /// table is small.
    slots: Vec<Slot>,
    bits: u32,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Table {
            entries: Vec::new(),
            slots: Vec::new(),
            bits: 0,
        }
    }
}

impl<T: Keyed> Table<T> {
    pub fn with_capacity(n: usize) -> Self {
        Table {
            entries: Vec::with_capacity(n),
            ..Table::default()
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.entries.iter()
    }

    /// Entries in no particular order. Changing a key through this breaks
    /// the table; it's for values.
    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, T> {
        self.entries.iter_mut()
    }

    fn home(&self, h: u64) -> usize {
        if self.bits == 0 {
            0
        } else {
            (h >> (64 - self.bits)) as usize
        }
    }

    /// The slot holding `key` (hash `h`).
    fn find_slot(&self, h: u64, key: &[u8]) -> Option<usize> {
        let mut i = self.home(h);
        while let Some(s) = self.slots.get(i) {
            if s.idx == EMPTY || s.hash > h {
                return None;
            }
            if s.hash == h && self.entries[s.idx as usize].key() == key {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn find(&self, key: &[u8]) -> Option<usize> {
        if self.slots.is_empty() {
            self.entries.iter().position(|e| e.key() == key)
        } else {
            let i = self.find_slot(hash(key), key)?;
            Some(self.slots[i].idx as usize)
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&T> {
        self.find(key).map(|i| &self.entries[i])
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut T> {
        self.find(key).map(|i| &mut self.entries[i])
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.find(key).is_some()
    }

    /// Puts slot `(h, idx)` in hash order, shifting the run after it.
    fn place(&mut self, h: u64, idx: u32) {
        let mut i = self.home(h);
        while i < self.slots.len() && self.slots[i].idx != EMPTY && self.slots[i].hash <= h {
            i += 1;
        }
        let new = Slot { hash: h, idx };
        if i == self.slots.len() {
            self.slots.push(new);
            return;
        }
        if self.slots[i].idx == EMPTY {
            self.slots[i] = new;
            return;
        }
        let gap = (i + 1..self.slots.len())
            .find(|&j| self.slots[j].idx == EMPTY)
            .unwrap_or_else(|| {
                self.slots.push(FREE);
                self.slots.len() - 1
            });
        self.slots.copy_within(i..gap, i + 1);
        self.slots[i] = new;
    }

    /// Rebuilds the slots with `2^bits` homes (`bits == 0` with few
    /// entries: no slots).
    fn rebuild(&mut self, bits: u32, mut sorted: Vec<Slot>) {
        self.bits = bits;
        self.slots = Vec::new();
        if self.entries.len() <= LINEAR_MAX {
            return;
        }
        if sorted.is_empty() {
            sorted = self
                .entries
                .iter()
                .enumerate()
                .map(|(i, e)| Slot {
                    hash: hash(e.key()),
                    idx: i as u32,
                })
                .collect();
            sorted.sort_unstable_by_key(|s| s.hash);
        }
        let mut slots = vec![FREE; 1 << bits];
        let mut next = 0;
        for s in sorted {
            // Hash order keeps homes non-decreasing, so each slot goes at
            // its home or right after the previous one.
            let at = self.home(s.hash).max(next);
            if at == slots.len() {
                slots.push(s);
            } else {
                slots[at] = s;
            }
            next = at + 1;
        }
        self.slots = slots;
    }

    fn occupied(&self) -> Vec<Slot> {
        self.slots
            .iter()
            .copied()
            .filter(|s| s.idx != EMPTY)
            .collect()
    }

    /// Smallest `bits` with room for `n` entries at most 3/4 full.
    fn bits_for(n: usize) -> u32 {
        (n * 4 / 3 + 1).next_power_of_two().trailing_zeros()
    }

    /// Adds an entry whose key isn't in the table.
    pub(crate) fn push_new(&mut self, item: T) {
        let idx = self.entries.len() as u32;
        let key_hash =
            (!self.slots.is_empty() || self.entries.len() >= LINEAR_MAX).then(|| hash(item.key()));
        self.entries.push(item);
        let Some(h) = key_hash else { return };
        if self.slots.is_empty() {
            self.rebuild(Self::bits_for(self.entries.len()), Vec::new());
        } else if self.entries.len() * 4 > (3usize << self.bits) {
            let sorted = self.occupied();
            self.rebuild(self.bits + 1, sorted);
            self.place(h, idx);
        } else {
            self.place(h, idx);
        }
    }

    /// Inserts `item`, returning the entry it replaced (same key).
    pub fn insert(&mut self, item: T) -> Option<T> {
        match self.find(item.key()) {
            Some(i) => Some(std::mem::replace(&mut self.entries[i], item)),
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
        let idx = if self.slots.is_empty() {
            self.entries.iter().position(|e| e.key() == key)?
        } else {
            let at = self.find_slot(hash(key), key)?;
            let idx = self.slots[at].idx as usize;
            // Backward shift: pull displaced slots one step towards home.
            let mut j = at + 1;
            while j < self.slots.len()
                && self.slots[j].idx != EMPTY
                && self.home(self.slots[j].hash) < j
            {
                self.slots[j - 1] = self.slots[j];
                j += 1;
            }
            self.slots[j - 1] = FREE;
            let homes = 1usize << self.bits;
            while self.slots.len() > homes && self.slots.last().is_some_and(|s| s.idx == EMPTY) {
                self.slots.pop();
            }
            if self.entries.len() <= SCAN_ALL {
                // Small: close the hole in order (keeps insertion order,
                // like the reference server's compact encodings).
                for s in &mut self.slots {
                    if s.idx != EMPTY && s.idx as usize > idx {
                        s.idx -= 1;
                    }
                }
            } else {
                // The last entry moves into the hole: repoint its slot.
                let last = self.entries.len() - 1;
                if idx != last {
                    let h = hash(self.entries[last].key());
                    let mut i = self.home(h);
                    while self.slots[i].idx != last as u32 {
                        i += 1;
                    }
                    self.slots[i].idx = idx as u32;
                }
            }
            idx
        };
        let item = if self.entries.len() <= SCAN_ALL {
            self.entries.remove(idx)
        } else {
            self.entries.swap_remove(idx)
        };
        if self.entries.len() <= LINEAR_MAX / 2 {
            if !self.slots.is_empty() {
                self.slots = Vec::new();
                self.bits = 0;
            }
        } else if !self.slots.is_empty() && self.entries.len() * 8 < (1usize << self.bits) {
            let sorted = self.occupied();
            self.rebuild(self.bits - 1, sorted);
        }
        Some(item)
    }

    pub fn retain(&mut self, f: impl FnMut(&T) -> bool) {
        let before = self.entries.len();
        let mut f = f;
        self.entries.retain(|e| f(e));
        if self.entries.len() != before {
            self.rebuild(Self::bits_for(self.entries.len()), Vec::new());
        }
    }

    pub fn clear(&mut self) {
        *self = Table::default();
    }

    /// Bytes held by the entry and slot arrays (not what entries point to).
    pub fn table_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<T>() + self.slots.capacity() * size_of::<Slot>()
    }

    /// Entry `i` of `0..len`, in the table's (arbitrary) storage order:
    /// for random picks.
    pub fn at(&self, i: usize) -> &T {
        &self.entries[i]
    }

    /// A random entry, given a random number.
    pub fn random(&self, r: u64) -> Option<&T> {
        if self.entries.is_empty() {
            return None;
        }
        Some(&self.entries[(r % self.entries.len() as u64) as usize])
    }

    /// One SCAN call: entries with hash at least `cursor`, in hash order,
    /// about `count` of them, and the cursor to continue from (0 when
    /// done). Small tables come back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<&T>, u64) {
        if self.entries.len() <= SCAN_ALL || self.slots.is_empty() {
            return (self.entries.iter().collect(), 0);
        }
        let mut out = Vec::new();
        let mut last = None;
        let mut i = self.home(cursor);
        while let Some(s) = self.slots.get(i) {
            i += 1;
            if s.idx == EMPTY || s.hash < cursor {
                continue;
            }
            // Never split equal hashes between calls.
            if out.len() >= count.max(1) && last != Some(s.hash) {
                return (out, s.hash);
            }
            last = Some(s.hash);
            out.push(&self.entries[s.idx as usize]);
        }
        (out, 0)
    }

    /// Checks the invariants (tests).
    #[cfg(test)]
    fn check(&self) {
        if self.slots.is_empty() {
            assert!(self.entries.len() <= LINEAR_MAX);
            return;
        }
        let mut seen = vec![false; self.entries.len()];
        let mut prev: Option<u64> = None;
        for (i, s) in self.slots.iter().enumerate() {
            if s.idx == EMPTY {
                continue;
            }
            let e = &self.entries[s.idx as usize];
            assert_eq!(s.hash, hash(e.key()));
            assert!(prev.is_none_or(|p| p <= s.hash), "slots out of order");
            prev = Some(s.hash);
            let home = self.home(s.hash);
            assert!(home <= i);
            assert!(self.slots[home..i].iter().all(|s| s.idx != EMPTY));
            assert!(!seen[s.idx as usize]);
            seen[s.idx as usize] = true;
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
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.into_iter()
    }
}

impl<'a, T> IntoIterator for &'a Table<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

impl<T: Keyed> PartialEq for Table<T>
where
    T: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|e| other.get(e.key()) == Some(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn behaves_like_a_map() {
        let mut t: Table<(Vec<u8>, u32)> = Table::default();
        let mut model: HashMap<Vec<u8>, u32> = HashMap::new();
        let mut x = 0x2545f4914f6cdd1du64;
        for step in 0..200_000u32 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // Grow to a few thousand entries, then shrink to nothing.
            let span = if step < 120_000 {
                5_000
            } else {
                200_000 - step as u64
            };
            let k = format!("k{}", x % span.max(1)).into_bytes();
            if x % 3 == 0 || step >= 120_000 {
                assert_eq!(t.remove(&k).map(|e| e.1), model.remove(&k));
            } else {
                assert_eq!(
                    t.insert((k.clone(), step)).map(|e| e.1),
                    model.insert(k, step)
                );
            }
            if step % 4_999 == 0 {
                t.check();
                assert_eq!(t.len(), model.len());
                for (k, v) in &model {
                    assert_eq!(t.get(k).map(|e| e.1), Some(*v));
                }
            }
        }
        t.check();
    }

    #[test]
    fn scan_visits_survivors_across_resizes() {
        let mut t: Table<Vec<u8>> = (0..10_000).map(|i| format!("m{i}").into_bytes()).collect();
        t.check();
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut calls = 0;
        loop {
            let (got, next) = t.scan(cursor, 10);
            seen.extend(got.into_iter().cloned());
            calls += 1;
            // Churn between calls: the table grows, then shrinks.
            if calls % 3 == 0 {
                for j in 0..300 {
                    t.insert(format!("x{calls}-{j}").into_bytes());
                }
            } else if calls % 3 == 1 {
                let doomed: Vec<Vec<u8>> = t
                    .iter()
                    .filter(|k| k.starts_with(b"x"))
                    .take(400)
                    .cloned()
                    .collect();
                for k in doomed {
                    t.remove(&k);
                }
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        t.check();
        for i in 0..10_000 {
            assert!(seen.contains(format!("m{i}").as_bytes()), "m{i} missed");
        }
        assert!(
            calls > 500,
            "a call returns about COUNT entries ({calls} calls)"
        );
    }

    #[test]
    fn small_tables_have_no_slots() {
        let mut t: Table<Vec<u8>> = Table::default();
        for i in 0..LINEAR_MAX {
            t.insert(vec![i as u8]);
        }
        assert!(t.slots.is_empty());
        t.insert(vec![99]);
        assert!(!t.slots.is_empty());
        t.check();
        for i in 0..6 {
            t.remove(&[i as u8]);
        }
        assert!(t.slots.is_empty());
        assert_eq!(t.scan(0, 1).0.len(), 3);
    }
}

/// A hash field and its value.
pub type FieldRef<'a> = (&'a Vec<u8>, &'a Vec<u8>);

/// A hash value: fields to values.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Dict(Table<(Vec<u8>, Vec<u8>)>);

impl Dict {
    pub fn with_capacity(n: usize) -> Self {
        Dict(Table::with_capacity(n))
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn get(&self, field: &[u8]) -> Option<&Vec<u8>> {
        self.0.get(field).map(|e| &e.1)
    }
    pub fn get_mut(&mut self, field: &[u8]) -> Option<&mut Vec<u8>> {
        self.0.get_mut(field).map(|e| &mut e.1)
    }
    pub fn contains_key(&self, field: &[u8]) -> bool {
        self.0.contains(field)
    }
    /// Sets a field, returning its old value.
    pub fn insert(&mut self, field: Vec<u8>, value: Vec<u8>) -> Option<Vec<u8>> {
        if let Some(v) = self.get_mut(&field) {
            return Some(std::mem::replace(v, value));
        }
        self.0.push_new((field, value));
        None
    }
    pub fn remove(&mut self, field: &[u8]) -> Option<Vec<u8>> {
        self.0.remove(field).map(|e| e.1)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Vec<u8>)> {
        self.0.iter().map(|(f, v)| (f, v))
    }
    pub fn keys(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.0.iter().map(|(f, _)| f)
    }
    pub fn values(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.0.iter().map(|(_, v)| v)
    }
    pub fn retain(&mut self, mut f: impl FnMut(&Vec<u8>, &Vec<u8>) -> bool) {
        self.0.retain(|(k, v)| f(k, v));
    }
    pub fn table_bytes(&self) -> usize {
        self.0.table_bytes()
    }
    /// Field `i` of `0..len` in storage order, for random picks.
    pub fn at(&self, i: usize) -> (&Vec<u8>, &Vec<u8>) {
        let (f, v) = self.0.at(i);
        (f, v)
    }
    pub fn random(&self, r: u64) -> Option<(&Vec<u8>, &Vec<u8>)> {
        self.0.random(r).map(|(f, v)| (f, v))
    }
    /// One HSCAN call; see [`Table::scan`].
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<FieldRef<'_>>, u64) {
        let (items, next) = self.0.scan(cursor, count);
        (items.into_iter().map(|(f, v)| (f, v)).collect(), next)
    }
}

impl FromIterator<(Vec<u8>, Vec<u8>)> for Dict {
    fn from_iter<I: IntoIterator<Item = (Vec<u8>, Vec<u8>)>>(iter: I) -> Self {
        let mut d = Dict::default();
        d.extend(iter);
        d
    }
}

impl Extend<(Vec<u8>, Vec<u8>)> for Dict {
    fn extend<I: IntoIterator<Item = (Vec<u8>, Vec<u8>)>>(&mut self, iter: I) {
        for (f, v) in iter {
            self.insert(f, v);
        }
    }
}

impl<const N: usize> From<[(Vec<u8>, Vec<u8>); N]> for Dict {
    fn from(pairs: [(Vec<u8>, Vec<u8>); N]) -> Self {
        pairs.into_iter().collect()
    }
}

impl IntoIterator for Dict {
    type Item = (Vec<u8>, Vec<u8>);
    type IntoIter = std::vec::IntoIter<(Vec<u8>, Vec<u8>)>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// A set value.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Members(Table<Vec<u8>>);

impl Members {
    pub fn with_capacity(n: usize) -> Self {
        Members(Table::with_capacity(n))
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn contains(&self, member: &[u8]) -> bool {
        self.0.contains(member)
    }
    /// Adds a member; returns whether it was new.
    pub fn insert(&mut self, member: Vec<u8>) -> bool {
        self.0.insert_new(member)
    }
    pub fn remove(&mut self, member: &[u8]) -> bool {
        self.0.remove(member).is_some()
    }
    pub fn iter(&self) -> std::slice::Iter<'_, Vec<u8>> {
        self.0.iter()
    }
    pub fn retain(&mut self, f: impl FnMut(&Vec<u8>) -> bool) {
        self.0.retain(f);
    }
    pub fn table_bytes(&self) -> usize {
        self.0.table_bytes()
    }
    pub fn random(&self, r: u64) -> Option<&Vec<u8>> {
        self.0.random(r)
    }
    /// One SSCAN call; see [`Table::scan`].
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<&Vec<u8>>, u64) {
        self.0.scan(cursor, count)
    }
}

impl FromIterator<Vec<u8>> for Members {
    fn from_iter<I: IntoIterator<Item = Vec<u8>>>(iter: I) -> Self {
        let mut m = Members::default();
        m.extend(iter);
        m
    }
}

impl Extend<Vec<u8>> for Members {
    fn extend<I: IntoIterator<Item = Vec<u8>>>(&mut self, iter: I) {
        for m in iter {
            self.insert(m);
        }
    }
}

impl<const N: usize> From<[Vec<u8>; N]> for Members {
    fn from(members: [Vec<u8>; N]) -> Self {
        members.into_iter().collect()
    }
}

impl IntoIterator for Members {
    type Item = Vec<u8>;
    type IntoIter = std::vec::IntoIter<Vec<u8>>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Members {
    type Item = &'a Vec<u8>;
    type IntoIter = std::slice::Iter<'a, Vec<u8>>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
