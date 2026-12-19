use std::collections::{BTreeSet, HashMap, VecDeque};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use crate::sharded::{ReadGuard, ShardedRwLock, WriteGuard};
use std::time::{Duration, Instant};

use crate::block::Waiter;
use crate::config::Config;
use crate::dict::Dict;
use crate::glob::glob_match;
use crate::members::Members;
use crate::notify;
use crate::persist::Persistence;
use crate::pubsub::Hub;
use crate::scan;
use crate::stream::Stream;
use crate::table::Table;
use crate::zset::ZSet;

pub type Bytes = Vec<u8>;

#[derive(Debug, Clone)]
pub enum Value {
    Str(crate::key::Str),
    // The bigger collections are boxed so every key's map slot stays small
    // (most keys are strings).
    Hash(Dict),
    List(Box<VecDeque<Bytes>>),
    Set(Members),
    ZSet(ZSet),
    Stream(Box<Stream>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::Hash(_) => "hash",
            Value::List(_) => "list",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
            Value::Stream(_) => "stream",
        }
    }

    /// True for a collection with no elements. Such keys must not exist.
    pub fn is_empty_collection(&self) -> bool {
        match self {
            Value::Str(_) => false,
            Value::Hash(h) => h.is_empty(),
            Value::List(l) => l.is_empty(),
            Value::Set(s) => s.is_empty(),
            Value::ZSet(z) => z.is_empty(),
            // An empty stream still holds its last ID and its groups.
            Value::Stream(_) => false,
        }
    }

    /// Whether this is a hash with field deadlines.
    pub fn has_field_ttls(&self) -> bool {
        matches!(self, Value::Hash(h) if h.ttl_count() > 0)
    }

    /// The string's bytes as a `Vec`, to change in place (an inline
    /// string moves to a `Vec`).
    pub fn as_vec_mut(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Value::Str(v) => Some(v.vec_mut()),
            _ => None,
        }
    }

    pub fn as_str_mut(&mut self) -> Option<&mut crate::key::Str> {
        match self {
            Value::Str(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_hash_mut(&mut self) -> Option<&mut Dict> {
        match self {
            Value::Hash(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_list_mut(&mut self) -> Option<&mut VecDeque<Bytes>> {
        match self {
            Value::List(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_set_mut(&mut self) -> Option<&mut Members> {
        match self {
            Value::Set(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_stream_mut(&mut self) -> Option<&mut Stream> {
        match self {
            Value::Stream(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_zset_mut(&mut self) -> Option<&mut ZSet> {
        match self {
            Value::ZSet(v) => Some(v),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub value: Value,
    // Private so every TTL change goes through `Store`, which keeps the
    // expiry index in sync. Nanoseconds after `deadline_base()`, in 8
    // bytes instead of the 16 of an `Option<Instant>`.
    expires_at: Option<NonZeroU64>,
    /// LRU clock or LFU counter (see `evict`); 0 until stored.
    access: u32,
}

/// Bits of a key's hash in an expiry index item.
const ITEM_HASH_BITS: u32 = 24;
/// Bits of the deadline (ms since `deadline_base()`) in an expiry index
/// item: 34 years. Later deadlines all share the last value; they come
/// after every earlier one, which is all the index needs.
const ITEM_MS_BITS: u32 = 64 - ITEM_HASH_BITS;

/// An expiry index item: the packed deadline `at` in whole ms (an item
/// is swept once the clock is past its ms), then the top bits of the
/// key's hash.
fn expiry_item(at: NonZeroU64, key_hash: u64) -> u64 {
    (item_ms(at) << ITEM_HASH_BITS) | (key_hash >> (64 - ITEM_HASH_BITS))
}

fn item_ms(at: NonZeroU64) -> u64 {
    ((at.get() - 1) / 1_000_000).min((1 << ITEM_MS_BITS) - 1)
}

/// The zero point of stored deadlines: well before any deadline this
/// process sees (earlier ones are clamped to it, and are past anyway).
fn deadline_base() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(|| {
        let now = Instant::now();
        now.checked_sub(Duration::from_secs(86_400)).unwrap_or(now)
    })
}

fn pack_deadline(at: Option<Instant>) -> Option<NonZeroU64> {
    let nanos = at?.saturating_duration_since(deadline_base()).as_nanos();
    NonZeroU64::new(u64::try_from(nanos).unwrap_or(u64::MAX).saturating_add(1))
}

fn unpack_deadline(d: Option<NonZeroU64>) -> Option<Instant> {
    d.map(|n| deadline_base() + Duration::from_nanos(n.get() - 1))
}

impl Entry {
    pub fn new(value: Value) -> Self {
        Entry {
            value,
            expires_at: None,
            access: 0,
        }
    }

    pub fn with_expiry(value: Value, expires_at: Option<Instant>) -> Self {
        Entry {
            value,
            expires_at: pack_deadline(expires_at),
            access: 0,
        }
    }

    /// Starts the entry with a given access stamp (see `evict::restored`).
    pub fn with_access(mut self, stamp: u32) -> Self {
        self.access = stamp;
        self
    }

    /// The access stamp used by eviction and `OBJECT IDLETIME|FREQ`.
    pub fn access(&self) -> u32 {
        self.access
    }

    pub fn expires_at(&self) -> Option<Instant> {
        unpack_deadline(self.expires_at)
    }

    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at().is_some_and(|at| at <= now)
    }
}

/// One stripe of a database: the keys whose hash picks it (see
/// [`Store`]). Expired keys are removed lazily on access and by a
/// background sweeper that walks an index ordered by deadline.
// `repr(C)`, counters first: they share the cache line of the stripe's
// lock (see `Stripe`), which every command takes anyway.
#[derive(Default, Clone)]
#[repr(C)]
#[cfg_attr(target_os = "linux", repr(align(64)))]
pub struct Part {
    /// Reads of read-only commands that found their key, or didn't.
    pub hits: u64,
    pub misses: u64,
    /// Keys and entries, in a table whose hash order serves SCAN and
    /// RANDOMKEY directly.
    map: Table<(crate::key::Key, Entry)>,
    /// The keys that have a TTL, as [`expiry_item`]s: deadline in ms and
    /// the top bits of the key's hash in 8 bytes, without a copy of the
    /// key ([`Part::find_expiring`] finds a key again through the table).
    /// Keys whose items are equal share one element, which stays while
    /// any of them has that deadline.
    expiries: BTreeSet<u64>,
    /// Keys with a TTL (an item can stand for more than one).
    expiring: usize,
    /// Keys deleted because their TTL passed.
    pub expired: u64,
    /// Hashes with field deadlines: `(soonest deadline in Unix ms, key)`,
    /// one per key, and the deadline each key is filed under. Kept by
    /// [`Part::note_fields`]; the sweeper walks it in order.
    field_expiries: BTreeSet<(u64, Vec<u8>)>,
    field_expiry_of: HashMap<Vec<u8>, u64>,
}

impl std::fmt::Debug for Part {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Part")
            .field("keys", &self.map.len())
            .field("expiring", &self.expiries.len())
            .finish()
    }
}

impl Part {
    fn entry(&self, key: &[u8]) -> Option<&Entry> {
        self.map.get(key).map(|(_, e)| e)
    }

    fn entry_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.map.get_mut(key).map(|(_, e)| e)
    }

    /// Files `key` in the expiry index under the packed deadline `at`.
    fn file(&mut self, key: &[u8], at: Option<NonZeroU64>) {
        if let Some(at) = at {
            self.expiries
                .insert(expiry_item(at, crate::scan::hash(key)));
            self.expiring += 1;
        }
    }

    /// Takes `key`'s deadline `at` out of the index, once the key's entry
    /// is gone or has another deadline: the item goes unless another key
    /// shares it.
    fn unfile(&mut self, key: &[u8], at: Option<NonZeroU64>) {
        if let Some(at) = at {
            self.expiring -= 1;
            let item = expiry_item(at, crate::scan::hash(key));
            if self.find_expiring(item).is_none() {
                self.expiries.remove(&item);
            }
        }
    }

    /// The table index of a key an expiry index item stands for.
    fn find_expiring(&self, item: u64) -> Option<usize> {
        let ms = item >> ITEM_HASH_BITS;
        let bits = item << ITEM_MS_BITS;
        self.map.index_by_hash(bits, ITEM_HASH_BITS, |(k, e)| {
            e.expires_at.is_some_and(|at| item_ms(at) == ms)
                && crate::scan::hash(k) >> ITEM_MS_BITS == bits >> ITEM_MS_BITS
        })
    }

    /// A key an expiry index item stands for.
    fn expiring_key(&self, item: u64) -> Option<Vec<u8>> {
        self.find_expiring(item).map(|i| self.map.at(i).0.to_vec())
    }

    /// Returns the live entry for `key`, deleting it first if it has
    /// expired, and records the access for eviction.
    pub fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let flags = crate::stats::flags();
        let counting = flags & crate::stats::COUNT_READS != 0;
        // One lookup on the common path; the expired case looks up again.
        let Some(i) = self.map.index_of(key) else {
            self.miss(key, counting);
            return None;
        };
        // The clock only for a key with a TTL.
        if self.map.at_mut(i).1.expires_at.is_some()
            && self.map.at_mut(i).1.is_expired(crate::clock::now())
        {
            self.expire(key);
            self.miss(key, counting);
            return None;
        }
        self.hits += counting as u64;
        let entry = &mut self.map.at_mut(i).1;
        if flags & crate::stats::NO_TOUCH == 0 {
            // Stamps change every 100 ms at most: storing an unchanged one
            // would still take the entry's cache line from other cores.
            let stamp = crate::evict::on_access(entry.access, crate::evict::now());
            if stamp != entry.access {
                entry.access = stamp;
            }
        }
        Some(entry)
    }

    fn miss(&mut self, key: &[u8], counting: bool) {
        if counting {
            self.misses += 1;
            notify::event(notify::KEY_MISS, "keymiss", key);
        }
    }

    /// Deletes a key whose TTL has passed.
    fn expire(&mut self, key: &[u8]) {
        if let Some(e) = self.unlink(key) {
            self.unfile(key, e.expires_at);
        }
        self.expired += 1;
        notify::event(notify::EXPIRED, "expired", key);
    }

    /// Like `get`, without counting as an access (`OBJECT`).
    pub fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.live(key, Instant::now())
    }

    fn live(&mut self, key: &[u8], now: Instant) -> Option<&mut Entry> {
        if self.entry(key).is_some_and(|e| e.is_expired(now)) {
            self.expire(key);
            return None;
        }
        self.entry_mut(key)
    }

    /// The entry for `key`, even if expired, without side effects.
    pub fn peek(&self, key: &[u8]) -> Option<&Entry> {
        self.entry(key)
    }

    /// A key picked using the random number `r` (possibly expired).
    pub fn sample_key(&self, r: u64) -> Option<Vec<u8>> {
        self.map.random(r).map(|(k, _)| k.to_vec())
    }

    /// A key with a TTL, picked using the random number `r`: the first
    /// deadline at or after a random point between the soonest and the
    /// latest one.
    pub fn sample_volatile(&self, r: u64) -> Option<Vec<u8>> {
        let &first = self.expiries.first()?;
        let &last = self.expiries.last()?;
        let at = first + ((last - first) as f64 * ((r >> 11) as f64 / (1u64 << 53) as f64)) as u64;
        let item = self
            .expiries
            .range(at..)
            .next()
            .or_else(|| self.expiries.last())?;
        self.expiring_key(*item)
    }

    /// The key with the soonest deadline.
    pub fn soonest_expiry(&self) -> Option<(Instant, Vec<u8>)> {
        // Items in the same ms are in hash order: the soonest of them is
        // within that ms, close enough for `volatile-ttl`.
        let key = self.expiring_key(*self.expiries.first()?)?;
        Some((self.entry(&key)?.expires_at()?, key))
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Inserts or replaces `key`, including its TTL.
    pub fn set(&mut self, key: Vec<u8>, mut entry: Entry) {
        let fields = !self.field_expiry_of.is_empty() || entry.value.has_field_ttls();
        let fkey = fields.then(|| key.clone());
        let at = entry.expires_at;
        match self.map.index_of(&key).map(|i| &mut self.map.at_mut(i).1) {
            Some(old) => {
                entry.access =
                    crate::evict::on_store(entry.access, Some(old.access), crate::evict::now());
                let old_at = old.expires_at;
                *old = entry;
                // Overwriting a key that had expired: it was gone already.
                if unpack_deadline(old_at).is_some_and(|t| t <= crate::clock::now()) {
                    self.expired += 1;
                    notify::event(notify::EXPIRED, "expired", &key);
                    notify::event(notify::NEW, "new", &key);
                }
                if old_at != at {
                    self.unfile(&key, old_at);
                    self.file(&key, at);
                }
            }
            None => {
                entry.access = crate::evict::on_store(entry.access, None, crate::evict::now());
                notify::event(notify::NEW, "new", &key);
                self.file(&key, at);
                self.map.push_new((crate::key::Key::from(key), entry));
            }
        }
        if let Some(key) = fkey {
            self.note_fields(&key);
        }
    }

    /// Drops `key` from the map (not from `expiries`).
    fn unlink(&mut self, key: &[u8]) -> Option<Entry> {
        if !self.field_expiry_of.is_empty() {
            self.unfile_fields(key);
        }
        self.map.remove(key).map(|(_, e)| e)
    }

    fn unfile_fields(&mut self, key: &[u8]) {
        if let Some(at) = self.field_expiry_of.remove(key) {
            self.field_expiries.remove(&(at, key.to_vec()));
        }
    }

    /// Files `key` in the field-deadline index under its hash's soonest
    /// field deadline, or takes it out when it has none (no such key, not
    /// a hash, or no deadline left). Called after anything that may have
    /// changed a hash's field deadlines.
    pub fn note_fields(&mut self, key: &[u8]) {
        let soonest = match self.entry(key) {
            Some(Entry {
                value: Value::Hash(h),
                ..
            }) => h.min_ttl(),
            _ => None,
        };
        if self.field_expiry_of.get(key).copied() == soonest {
            return;
        }
        self.unfile_fields(key);
        if let Some(at) = soonest {
            self.field_expiry_of.insert(key.to_vec(), at);
            self.field_expiries.insert((at, key.to_vec()));
        }
    }

    /// Hashes that have fields with a deadline (`INFO keyspace`
    /// `subexpiry`).
    pub fn field_expiring_count(&self) -> usize {
        self.field_expiry_of.len()
    }

    /// Removes the fields whose deadline passed from up to `budget`
    /// hashes (`hexpired`, then `del` for a hash left empty); returns how
    /// many hashes it looked at.
    pub fn sweep_expired_fields(&mut self, budget: usize, now_ms: u64) -> usize {
        for done in 0..budget {
            match self.field_expiries.first() {
                Some((at, _)) if *at <= now_ms => {}
                _ => return done,
            }
            let (_, key) = self.field_expiries.pop_first().expect("checked");
            self.field_expiry_of.remove(&key);
            // A key whose own TTL passed goes as a whole.
            let Some(entry) = self.get_untouched(&key) else {
                continue;
            };
            if let Value::Hash(h) = &mut entry.value {
                if h.expire_fields(now_ms) > 0 {
                    notify::event(notify::HASH, "hexpired", &key);
                    if h.is_empty() {
                        self.remove(&key);
                        notify::event(notify::GENERIC, "del", &key);
                        continue;
                    }
                }
            }
            self.note_fields(&key);
        }
        budget
    }

    /// Sets or clears the TTL of a live key. Returns false if the key does
    /// not exist.
    pub fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool {
        let Some(entry) = self.get(key) else {
            return false;
        };
        let old_at = entry.expires_at;
        let at = pack_deadline(at);
        entry.expires_at = at;
        if old_at != at {
            self.unfile(key, old_at);
            self.file(key, at);
        }
        true
    }

    /// Removes a key. Returns true if a live key was removed.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        let Some(entry) = self.entry(key) else {
            return false;
        };
        let at = entry.expires_at;
        if at.is_none() {
            self.unlink(key);
            return true;
        }
        if entry.is_expired(crate::clock::now()) {
            self.expire(key);
            return false;
        }
        self.unlink(key);
        self.unfile(key, at);
        true
    }

    /// Removes and returns the live entry for `key`, TTL included.
    pub fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.get(key)?;
        let entry = self.unlink(key)?;
        self.unfile(key, entry.expires_at);
        Some(entry)
    }

    /// Deletes `key` if it holds a collection that has become empty (a
    /// `del` event, after the event of what emptied it).
    pub fn remove_if_empty(&mut self, key: &[u8]) {
        if self
            .entry(key)
            .is_some_and(|e| e.value.is_empty_collection())
        {
            self.remove(key);
            notify::event(notify::GENERIC, "del", key);
        }
    }

    /// Every key with its entry, including expired keys not yet swept.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], &Entry)> {
        self.map.iter().map(|(k, e)| (&**k, e))
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn expiring_count(&self) -> usize {
        self.expiring
    }

    /// Keys and keys with a TTL, leaving out those whose deadline had
    /// passed by the ms before `now` (expired, not swept yet). An item
    /// shared by several keys counts once: never fewer live keys than
    /// there are.
    pub fn live_counts(&self, now: Instant) -> (usize, usize) {
        let now = pack_deadline(Some(now)).map_or(0, item_ms);
        let dead = self
            .expiries
            .iter()
            .take_while(|item| *item >> ITEM_HASH_BITS < now)
            .count();
        (self.map.len() - dead, self.expiring - dead)
    }

    pub fn keys(&self, pattern: &[u8]) -> Vec<Vec<u8>> {
        let now = Instant::now();
        self.map
            .iter()
            .filter(|(k, e)| !e.is_expired(now) && glob_match(pattern, k))
            .map(|(k, _)| k.to_vec())
            .collect()
    }

    pub fn clear(&mut self) {
        self.map = Table::default();
        self.expiries.clear();
        self.expiring = 0;
        self.field_expiries.clear();
        self.field_expiry_of.clear();
    }

    /// One SCAN step from `cursor`: live keys from about `count` keys'
    /// worth of the index, and the next cursor. Expired keys found on the
    /// way are deleted.
    pub fn scan(&mut self, cursor: u64, count: usize) -> (Vec<Vec<u8>>, u64) {
        let (items, next) = self.map.scan_paged(cursor, count);
        let found: Vec<Vec<u8>> = items.into_iter().map(|(k, _)| k.to_vec()).collect();
        let now = Instant::now();
        let mut live = Vec::with_capacity(found.len());
        for key in found {
            if self.entry(&key).is_some_and(|e| e.is_expired(now)) {
                self.expire(&key);
            } else {
                live.push(key);
            }
        }
        (live, next)
    }

    /// A random live key, if there is one.
    pub fn random_key(&mut self) -> Option<Vec<u8>> {
        for _ in 0..100 {
            let key = self.map.random(scan::random_u64())?.0.to_vec();
            if self.get(&key).is_some() {
                return Some(key);
            }
        }
        // Mostly expired keys: fall back to a full walk.
        let now = Instant::now();
        self.map
            .iter()
            .find(|(_, e)| !e.is_expired(now))
            .map(|(k, _)| k.to_vec())
    }

    /// Removes up to `budget` keys whose deadline has passed; returns how
    /// many it removed.
    pub fn sweep_expired(&mut self, budget: usize) -> usize {
        // Items whose ms has passed: every key they stand for is expired.
        let now = pack_deadline(Some(Instant::now())).map_or(0, item_ms);
        let mut done = 0;
        while done < budget {
            match self.expiries.first() {
                Some(&item) if item >> ITEM_HASH_BITS < now => {}
                _ => return done,
            }
            let item = self.expiries.pop_first().expect("checked");
            while let Some(i) = self.find_expiring(item) {
                let key = self.map.at(i).0.to_vec();
                self.unlink(&key);
                self.expiring -= 1;
                self.expired += 1;
                notify::event(notify::EXPIRED, "expired", &key);
                done += 1;
            }
        }
        budget
    }
}

/// Stripes per database. A key's stripe comes from the low bits of its
/// hash; the tables inside place keys by the high bits, so each stripe's
/// table still sees evenly spread hashes.
pub const STRIPES: usize = 1024;

/// Stripes a [`StripeMask`] keeps in a sorted inline list before it
/// switches to a bitset.
const INLINE_STRIPES: usize = 15;

/// A set of stripes: the ones a command locks. Most commands touch one
/// stripe or a few, so up to [`INLINE_STRIPES`] are kept as a small sorted
/// list (no allocation, cheap to copy and walk); more switch to a bitset
/// of every stripe on the heap.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct StripeMask {
    n: u8,
    small: [u16; INLINE_STRIPES],
    big: Option<Box<[u64; STRIPES / 64]>>,
}

impl StripeMask {
    pub const EMPTY: StripeMask = StripeMask {
        n: 0,
        small: [0; INLINE_STRIPES],
        big: None,
    };

    /// Just stripe `i`.
    pub fn of(i: usize) -> StripeMask {
        let mut m = StripeMask::EMPTY;
        m.insert(i);
        m
    }

    /// The stripes of `keys`.
    pub fn of_keys<'k>(keys: impl IntoIterator<Item = &'k [u8]>) -> StripeMask {
        let mut m = StripeMask::EMPTY;
        for k in keys {
            m.insert(stripe_of(k));
        }
        m
    }

    fn inline(&self) -> &[u16] {
        &self.small[..self.n as usize]
    }

    pub fn insert(&mut self, i: usize) {
        if let Some(big) = &mut self.big {
            big[i / 64] |= 1 << (i % 64);
            return;
        }
        let at = match self.inline().binary_search(&(i as u16)) {
            Ok(_) => return,
            Err(at) => at,
        };
        let n = self.n as usize;
        if n == INLINE_STRIPES {
            let mut big = Box::new([0u64; STRIPES / 64]);
            for &j in self.inline() {
                big[j as usize / 64] |= 1 << (j % 64);
            }
            big[i / 64] |= 1 << (i % 64);
            self.big = Some(big);
            self.n = 0;
            return;
        }
        self.small.copy_within(at..n, at + 1);
        self.small[at] = i as u16;
        self.n += 1;
    }

    pub fn contains(&self, i: usize) -> bool {
        match &self.big {
            Some(big) => big[i / 64] & (1 << (i % 64)) != 0,
            None => self.inline().contains(&(i as u16)),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        match &self.big {
            Some(big) => big.iter().map(|w| w.count_ones() as usize).sum(),
            None => self.n as usize,
        }
    }

    /// The stripes in `self` but not in `other`.
    pub fn minus(&self, other: &StripeMask) -> StripeMask {
        let mut m = StripeMask::EMPTY;
        self.iter()
            .filter(|&i| !other.contains(i))
            .for_each(|i| m.insert(i));
        m
    }

    /// Adds the stripes of `other`.
    pub fn add(&mut self, other: &StripeMask) {
        other.iter().for_each(|i| self.insert(i));
    }

    /// The stripes below `top`.
    pub fn below(&self, top: usize) -> StripeMask {
        let mut m = StripeMask::EMPTY;
        self.iter()
            .take_while(|&i| i < top)
            .for_each(|i| m.insert(i));
        m
    }

    /// One past the highest stripe (0 if empty).
    pub fn top(&self) -> usize {
        match &self.big {
            Some(big) => big
                .iter()
                .enumerate()
                .rev()
                .find(|(_, w)| **w != 0)
                .map_or(0, |(i, w)| i * 64 + 64 - w.leading_zeros() as usize),
            None => self.inline().last().map_or(0, |&i| i as usize + 1),
        }
    }

    /// The stripes, lowest first.
    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        let small = self
            .big
            .is_none()
            .then(|| self.inline().iter().map(|&i| i as usize));
        let big = self.big.iter().flat_map(|big| {
            big.iter().enumerate().flat_map(|(w, &word)| {
                let mut bits = word;
                std::iter::from_fn(move || {
                    (bits != 0).then(|| {
                        let i = bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        w * 64 + i
                    })
                })
            })
        });
        small.into_iter().flatten().chain(big)
    }
}

/// The stripe `key` lives in.
#[inline]
pub fn stripe_of(key: &[u8]) -> usize {
    (scan::hash(key) as usize) & (STRIPES - 1)
}

/// One stripe: its keys, and the lock that commands running in parallel
/// (see [`Db::shared`]) take to use them.
///
/// The data is reached in two ways. Whoever holds the keyspace
/// exclusively ([`Db::lock`]) reaches every stripe directly, without
/// taking stripe locks: nobody else can be inside. Commands that hold the
/// keyspace shared reach only the stripes whose `lock` they hold, through
/// [`Store::lock_stripes`]. A `&Store` is only handed out to exclusive
/// holders and to owned copies (snapshots), which is what makes the
/// `&self` methods below sound.
///
/// Aligned to a cache line (Linux only: macOS's 16-byte mutex would make
/// it two) so neighbouring stripes, which other cores lock, never share
/// one with it. The part lives behind an `Arc` so a snapshot can share
/// it ([`Store::clone`]); `Part` is aligned the same way, which keeps its
/// counters off its neighbours' lines and off the `Arc`'s counts.
#[repr(C)]
#[cfg_attr(target_os = "linux", repr(align(64)))]
struct Stripe {
    lock: Mutex<()>,
    /// Set when a snapshot shares `part` ([`Store::clone`]): whoever
    /// changes the part next copies it first. While it is clear, `part`
    /// is the only reference to its data.
    shared: AtomicBool,
    part: std::cell::UnsafeCell<Arc<Part>>,
    /// Commands waiting for this stripe, for whoever holds it to run
    /// ([`Store::with_stripe`]); a stack, newest first.
    queue: AtomicPtr<Job>,
}

/// A command waiting for its stripe, on the waiting thread's stack: the
/// thread holding the stripe runs it, so one hot key's data stays on one
/// core while the waiters' wake-ups happen off the critical path (flat
/// combining). Holding the lock across a pipeline's commands, or
/// spinning on the lock, both made a hot key slower (2026-12-09).
struct Job {
    next: *mut Job,
    /// The command, its lifetime erased: its thread waits until `done`.
    run: *mut (dyn for<'v> FnMut(&mut StripeView<'v>) + Send),
    /// The command's panic, to resume on its own thread.
    panic: Option<Box<dyn std::any::Any + Send>>,
    done: AtomicBool,
    waiter: std::thread::Thread,
}

/// Spins (checking its job) before a waiter parks: long enough for a
/// combiner's round, short next to a wake-up.
const JOB_SPINS: u32 = 4000;
/// Rounds of the queue a combiner runs before letting go, so its own
/// connection isn't kept waiting forever.
const COMBINE_ROUNDS: usize = 16;

impl Stripe {
    /// The part to read. SAFETY: as for any access (see above).
    #[inline]
    unsafe fn part(&self) -> &Part {
        unsafe { &*self.part.get() }
    }

    /// The part to change, copied first if a snapshot shares it.
    ///
    /// SAFETY: the caller has this stripe to itself: the keyspace held
    /// exclusively, or this stripe's lock with the keyspace held shared,
    /// and no other reference into the part from this stripe alive.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn part_mut(&self) -> &mut Part {
        let arc = unsafe { &mut *self.part.get() };
        if self.shared.load(Ordering::Relaxed) {
            self.unshare(arc);
        }
        // SAFETY: with `shared` clear this Arc is the only one (snapshots
        // set it when they take a reference, `unshare` clears it once the
        // copy is ours), so nothing else reads or writes the data.
        unsafe { &mut *Arc::as_ptr(arc).cast_mut() }
    }

    #[cold]
    fn unshare(&self, arc: &mut Arc<Part>) {
        // Copies the part unless the snapshot has let go of it already.
        Arc::make_mut(arc);
        self.shared.store(false, Ordering::Relaxed);
    }
}

// SAFETY: see `Stripe`: the part is only reached under the keyspace lock
// held exclusively, or under this stripe's own lock with the keyspace held
// shared.
unsafe impl Sync for Stripe {}

/// One database (`SELECT n`): its keys spread over [`STRIPES`] stripes.
pub struct Store {
    stripes: Box<[Stripe]>,
}

impl Default for Store {
    /// Every stripe starts out sharing one empty part and gets its own on
    /// its first write: the many databases nobody uses cost 32 bytes a
    /// stripe.
    fn default() -> Self {
        let empty = Arc::new(Part::default());
        Store {
            stripes: (0..STRIPES)
                .map(|_| Stripe {
                    lock: Mutex::new(()),
                    queue: AtomicPtr::new(std::ptr::null_mut()),
                    shared: AtomicBool::new(true),
                    part: std::cell::UnsafeCell::new(Arc::clone(&empty)),
                })
                .collect(),
        }
    }
}

/// A copy-on-write snapshot: the copy shares every stripe's data, and
/// whichever side changes a stripe first copies it (one stripe, a 1024th
/// of the database, at a time). Like a `&Store`, cloning needs the
/// keyspace held exclusively (BGSAVE and AOF rewrites take their snapshot
/// that way), so no command is inside a stripe meanwhile.
impl Clone for Store {
    fn clone(&self) -> Self {
        Store {
            stripes: self
                .stripes
                .iter()
                .map(|s| {
                    s.shared.store(true, Ordering::Relaxed);
                    Stripe {
                        lock: Mutex::new(()),
                        queue: AtomicPtr::new(std::ptr::null_mut()),
                        shared: AtomicBool::new(true),
                        // SAFETY: see above.
                        part: std::cell::UnsafeCell::new(Arc::clone(unsafe { &*s.part.get() })),
                    }
                })
                .collect(),
        }
    }
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("keys", &self.len())
            .field("expiring", &self.expiring_count())
            .finish()
    }
}

impl Store {
    fn stripe_mut(&mut self, i: usize) -> &mut Part {
        // SAFETY: `&mut self`: the keyspace is held exclusively (or this
        // is an owned copy), and the borrow keeps it the only reference.
        unsafe { self.stripes[i].part_mut() }
    }

    fn part_mut(&mut self, key: &[u8]) -> &mut Part {
        self.stripe_mut(stripe_of(key))
    }

    fn part(&self, key: &[u8]) -> &Part {
        // SAFETY: see `Stripe`.
        unsafe { self.stripes[stripe_of(key)].part() }
    }

    pub fn parts(&self) -> impl Iterator<Item = &Part> {
        // SAFETY: see `Stripe`.
        self.stripes.iter().map(|s| unsafe { s.part() })
    }

    fn parts_mut(&mut self) -> impl Iterator<Item = &mut Part> {
        // SAFETY: as in `stripe_mut`, one stripe each.
        self.stripes.iter_mut().map(|s| unsafe { s.part_mut() })
    }

    /// Locks the stripes in `mask`, lowest first so two commands never
    /// wait on each other, for a command running with the keyspace held
    /// shared.
    pub fn lock_stripes(&self, mask: StripeMask) -> StripeView<'_> {
        let single = mask.len() == 1;
        let mut guards = Vec::new();
        let mut one = None;
        for i in mask.iter() {
            let g = self.stripes[i]
                .lock
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if single {
                one = Some(g);
            } else {
                guards.push(g);
            }
        }
        StripeView {
            store: self,
            mask,
            _one: one,
            _many: guards,
        }
    }

    /// Runs `f` with stripe `i` locked, for a command running with the
    /// keyspace held shared. If another thread holds the stripe, `f` waits
    /// in the stripe's queue and that thread runs it; whoever gets the
    /// stripe runs the queue before letting go. `f` may run on another
    /// thread, while this one waits.
    pub fn with_stripe<F: for<'v> FnMut(&mut StripeView<'v>) + Send>(&self, i: usize, mut f: F) {
        let stripe = &self.stripes[i];
        if let Some(mut view) = self.try_stripe(i) {
            f(&mut view);
            self.combine(i, view);
            return;
        }
        let run: &mut (dyn for<'v> FnMut(&mut StripeView<'v>) + Send) = &mut f;
        let mut job = Job {
            next: std::ptr::null_mut(),
            // SAFETY: only the lifetime changes; this function returns
            // only once the job is done, so `f` outlives every use.
            run: unsafe {
                std::mem::transmute::<_, *mut (dyn for<'v> FnMut(&mut StripeView<'v>) + Send)>(run)
            },
            panic: None,
            done: AtomicBool::new(false),
            waiter: std::thread::current(),
        };
        let job_ptr: *mut Job = &mut job;
        let mut head = stripe.queue.load(Ordering::Relaxed);
        loop {
            job.next = head;
            match stripe.queue.compare_exchange_weak(
                head,
                job_ptr,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(h) => head = h,
            }
        }
        // Pairs with the fence in `combine` after unlocking: either the
        // holder sees this job when it looks again, or the try below sees
        // the stripe free.
        std::sync::atomic::fence(Ordering::SeqCst);
        // Try the stripe right after queueing (see the fence), then now and
        // again: a holder that doesn't run queues (several stripes locked)
        // or stopped after `COMBINE_ROUNDS` leaves jobs behind.
        let mut try_now = true;
        let mut spins = 0;
        loop {
            // SAFETY: `job` stays put until done; combiners only set
            // `done` (Release) after writing `panic`.
            if unsafe { (*job_ptr).done.load(Ordering::Acquire) } {
                if let Some(p) = unsafe { (*job_ptr).panic.take() } {
                    std::panic::resume_unwind(p);
                }
                return;
            }
            if try_now {
                if let Some(view) = self.try_stripe(i) {
                    self.combine(i, view);
                    continue;
                }
            }
            if spins < JOB_SPINS {
                spins += 1;
                try_now = spins % 512 == 0;
                std::hint::spin_loop();
            } else {
                std::thread::park_timeout(Duration::from_micros(50));
                try_now = true;
            }
        }
    }

    fn try_stripe(&self, i: usize) -> Option<StripeView<'_>> {
        let g = match self.stripes[i].lock.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(StripeView {
            store: self,
            mask: StripeMask::of(i),
            _one: Some(g),
            _many: Vec::new(),
        })
    }

    /// Runs the jobs queued on stripe `i` (held through `view`), oldest
    /// first, then lets go of it; looks again after unlocking (see
    /// `with_stripe`).
    fn combine<'s>(&'s self, i: usize, mut view: StripeView<'s>) {
        let queue = &self.stripes[i].queue;
        loop {
            let mut emptied = false;
            for _ in 0..COMBINE_ROUNDS {
                // A plain load first: usually nothing is queued, and a
                // swap would write the stripe's line every command.
                let mut head = if queue.load(Ordering::Relaxed).is_null() {
                    std::ptr::null_mut()
                } else {
                    queue.swap(std::ptr::null_mut(), Ordering::Acquire)
                };
                if head.is_null() {
                    emptied = true;
                    break;
                }
                let mut list: *mut Job = std::ptr::null_mut();
                while !head.is_null() {
                    // SAFETY: queued jobs are alive until marked done.
                    let next = unsafe { (*head).next };
                    unsafe { (*head).next = list };
                    list = head;
                    head = next;
                }
                while !list.is_null() {
                    // SAFETY: as above; after `done` is set the job may be
                    // gone, so everything is read before.
                    let job = unsafe { &mut *list };
                    list = job.next;
                    let run = job.run;
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        // SAFETY: the job's thread waits for `done`.
                        unsafe { (*run)(&mut view) }
                    }));
                    job.panic = result.err();
                    let waiter = job.waiter.clone();
                    job.done.store(true, Ordering::Release);
                    waiter.unpark();
                }
            }
            drop(view);
            // Stopped at the round limit: let the waiters take a turn.
            if !emptied {
                return;
            }
            std::sync::atomic::fence(Ordering::SeqCst);
            if queue.load(Ordering::Relaxed).is_null() {
                return;
            }
            match self.try_stripe(i) {
                Some(v) => view = v,
                None => return,
            }
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.part_mut(key).get(key)
    }

    pub fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.part_mut(key).get_untouched(key)
    }

    pub fn peek(&self, key: &[u8]) -> Option<&Entry> {
        self.part(key).peek(key)
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.part_mut(key).contains(key)
    }

    pub fn set(&mut self, key: Vec<u8>, entry: Entry) {
        self.part_mut(&key).set(key, entry);
    }

    pub fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool {
        self.part_mut(key).set_expiry(key, at)
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        self.part_mut(key).remove(key)
    }

    pub fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.part_mut(key).take(key)
    }

    pub fn remove_if_empty(&mut self, key: &[u8]) {
        self.part_mut(key).remove_if_empty(key)
    }

    /// A stripe with `weight` above 0, picked using `r`: the first such
    /// stripe from a random one on. Keys spread evenly over the stripes,
    /// so this is close to weighting by `weight`, and it looks at one or
    /// a few stripes instead of all of them (it runs per eviction sample).
    fn weighted(&self, r: u64, weight: impl Fn(&Part) -> usize) -> Option<usize> {
        let start = (r % STRIPES as u64) as usize;
        (0..STRIPES)
            .map(|k| (start + k) % STRIPES)
            // SAFETY: see `Stripe`.
            .find(|&i| weight(unsafe { self.stripes[i].part() }) > 0)
    }

    /// A key picked using the random number `r` (possibly expired).
    pub fn sample_key(&self, r: u64) -> Option<Vec<u8>> {
        let i = self.weighted(r, Part::len)?;
        // Different bits of `r` for the pick inside the stripe.
        // SAFETY: see `Stripe`.
        unsafe { self.stripes[i].part() }.sample_key(r.rotate_left(29))
    }

    /// A key with a TTL, picked using the random number `r` (see
    /// [`Part::sample_volatile`]).
    pub fn sample_volatile(&self, r: u64) -> Option<Vec<u8>> {
        let i = self.weighted(r, Part::expiring_count)?;
        // SAFETY: see `Stripe`.
        unsafe { self.stripes[i].part() }.sample_volatile(r.rotate_left(29))
    }

    /// The key with the soonest deadline.
    pub fn soonest_expiry(&self) -> Option<(Instant, Vec<u8>)> {
        self.parts().filter_map(Part::soonest_expiry).min()
    }

    /// Every key with its entry, including expired keys not yet swept.
    pub fn entries(&self) -> impl Iterator<Item = (&[u8], &Entry)> {
        self.parts().flat_map(Part::entries)
    }

    pub fn len(&self) -> usize {
        self.parts().map(Part::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.parts().all(Part::is_empty)
    }

    pub fn expiring_count(&self) -> usize {
        self.parts().map(Part::expiring_count).sum()
    }

    pub fn keys(&self, pattern: &[u8]) -> Vec<Vec<u8>> {
        self.parts().flat_map(|p| p.keys(pattern)).collect()
    }

    pub fn clear(&mut self) {
        self.parts_mut().for_each(Part::clear);
    }

    /// One SCAN step from `cursor`: live keys from about `count` keys'
    /// worth of the index, and the next cursor (0 when done). The cursor is
    /// the stripe in the high 32 bits and that stripe's table cursor in the
    /// low 32 (stripes are visited in order).
    pub fn scan(&mut self, cursor: u64, count: usize) -> (Vec<Vec<u8>>, u64) {
        let mut i = (cursor >> 32) as usize;
        if i >= STRIPES {
            return (Vec::new(), 0);
        }
        let mut at = cursor & u64::from(u32::MAX);
        let count = count.max(1);
        let mut out = Vec::new();
        loop {
            let part = self.stripe_mut(i);
            let (keys, next) = part.scan(at, count.saturating_sub(out.len()).max(1));
            out.extend(keys);
            if next != 0 {
                return (out, ((i as u64) << 32) | next);
            }
            i += 1;
            if i == STRIPES {
                return (out, 0);
            }
            at = 0;
            if out.len() >= count {
                return (out, (i as u64) << 32);
            }
        }
    }

    /// A random live key, if there is one.
    pub fn random_key(&mut self) -> Option<Vec<u8>> {
        let start = self.weighted(scan::random_u64(), Part::len)?;
        (0..STRIPES).find_map(|k| self.stripe_mut((start + k) % STRIPES).random_key())
    }

    /// Removes up to `budget` keys whose deadline has passed.
    pub fn sweep_expired(&mut self, budget: usize) {
        let mut left = budget;
        for part in self.parts_mut() {
            if left == 0 {
                return;
            }
            if part.expiring_count() > 0 {
                left -= part.sweep_expired(left);
            }
        }
        let now_ms = crate::clock::unix_now().as_millis() as u64;
        let mut left = budget;
        for part in self.parts_mut() {
            if left == 0 {
                return;
            }
            if part.field_expiring_count() > 0 {
                left -= part.sweep_expired_fields(left, now_ms);
            }
        }
    }

    /// Hashes with field deadlines, in every stripe.
    pub fn field_expiring_count(&self) -> usize {
        self.parts().map(Part::field_expiring_count).sum()
    }

    /// See [`Part::note_fields`].
    pub fn note_fields(&mut self, key: &[u8]) {
        self.part_mut(key).note_fields(key)
    }

    /// Zeroes the hit, miss and expired counters (`CONFIG RESETSTAT`).
    pub fn reset_stats(&mut self) {
        for p in self.parts_mut() {
            (p.hits, p.misses, p.expired) = (0, 0, 0);
        }
        crate::dict::EXPIRED_FIELDS.store(0, Ordering::Relaxed);
    }

    /// Totals of the hit, miss and expired counters.
    pub fn read_stats(&self) -> (u64, u64, u64) {
        self.parts().fold((0, 0, 0), |(h, m, e), p| {
            (h + p.hits, m + p.misses, e + p.expired)
        })
    }
}

/// The stripes a command running with the keyspace held shared has locked
/// (see [`Store::lock_stripes`]). Commands see it, like a whole [`Store`],
/// through [`Keys`]; only the per-key methods may be used, and only on keys
/// in the locked stripes.
pub struct StripeView<'a> {
    store: &'a Store,
    mask: StripeMask,
    _one: Option<MutexGuard<'a, ()>>,
    _many: Vec<MutexGuard<'a, ()>>,
}

impl<'a> StripeView<'a> {
    /// The stripes held.
    pub fn mask(&self) -> &StripeMask {
        &self.mask
    }

    /// Also locks the stripes in `mask`, for a script that reached past
    /// its declared keys. Stripes above every held one are waited for (in
    /// order, as [`Store::lock_stripes`] does); lower ones are only tried,
    /// since waiting for them could deadlock with a holder that waits for
    /// one of ours. False if one of those was busy (the stripes taken so
    /// far stay held until the view is dropped).
    pub fn extend(&mut self, mask: StripeMask) -> bool {
        let new = mask.minus(&self.mask);
        if new.is_empty() {
            return true;
        }
        // Stripes below the highest held one may be held by a command
        // waiting for one of ours.
        let below = new.below(self.mask.top());
        for i in below.iter() {
            match self.store.stripes[i].lock.try_lock() {
                Ok(g) => self.hold(i, g),
                Err(std::sync::TryLockError::Poisoned(p)) => self.hold(i, p.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => return false,
            }
        }
        for i in new.minus(&below).iter() {
            let g = self.store.stripes[i]
                .lock
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            self.hold(i, g);
        }
        true
    }

    fn hold(&mut self, i: usize, g: MutexGuard<'a, ()>) {
        if let Some(one) = self._one.take() {
            self._many.push(one);
        }
        self._many.push(g);
        self.mask.insert(i);
    }

    fn part_mut(&mut self, key: &[u8]) -> &mut Part {
        let i = stripe_of(key);
        assert!(
            self.mask.contains(i),
            "command used a key outside the stripes it locked"
        );
        // SAFETY: this view holds stripe `i`'s lock, the keyspace is held
        // shared (no exclusive holder), and `&mut self` keeps this the only
        // reference into the part for as long as it lives.
        unsafe { self.store.stripes[i].part_mut() }
    }
}

/// What command code needs from a database: a whole [`Store`] (keyspace
/// held exclusively) or the locked stripes of a [`StripeView`].
pub trait Keys {
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry>;
    fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry>;
    fn peek(&mut self, key: &[u8]) -> Option<&Entry>;
    fn contains(&mut self, key: &[u8]) -> bool;
    fn set(&mut self, key: Vec<u8>, entry: Entry);
    fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool;
    fn remove(&mut self, key: &[u8]) -> bool;
    fn take(&mut self, key: &[u8]) -> Option<Entry>;
    fn remove_if_empty(&mut self, key: &[u8]);
    /// See [`Part::note_fields`].
    fn note_fields(&mut self, key: &[u8]);
    /// The whole database; `None` in a [`StripeView`]. Commands that need
    /// it (DBSIZE, KEYS, SCAN, ...) never run on one.
    fn whole(&mut self) -> Option<&mut Store>;

    fn store(&mut self) -> &mut Store {
        self.whole().expect("command needs the whole database")
    }
}

impl Keys for Store {
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        Store::get(self, key)
    }
    fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry> {
        Store::get_untouched(self, key)
    }
    fn peek(&mut self, key: &[u8]) -> Option<&Entry> {
        Store::peek(self, key)
    }
    fn contains(&mut self, key: &[u8]) -> bool {
        Store::contains(self, key)
    }
    fn set(&mut self, key: Vec<u8>, entry: Entry) {
        Store::set(self, key, entry)
    }
    fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool {
        Store::set_expiry(self, key, at)
    }
    fn remove(&mut self, key: &[u8]) -> bool {
        Store::remove(self, key)
    }
    fn take(&mut self, key: &[u8]) -> Option<Entry> {
        Store::take(self, key)
    }
    fn remove_if_empty(&mut self, key: &[u8]) {
        Store::remove_if_empty(self, key)
    }
    fn note_fields(&mut self, key: &[u8]) {
        Store::note_fields(self, key)
    }
    fn whole(&mut self) -> Option<&mut Store> {
        Some(self)
    }
}

impl Keys for StripeView<'_> {
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.part_mut(key).get(key)
    }
    fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.part_mut(key).get_untouched(key)
    }
    fn peek(&mut self, key: &[u8]) -> Option<&Entry> {
        self.part_mut(key).peek(key)
    }
    fn contains(&mut self, key: &[u8]) -> bool {
        self.part_mut(key).contains(key)
    }
    fn set(&mut self, key: Vec<u8>, entry: Entry) {
        self.part_mut(&key).set(key, entry)
    }
    fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool {
        self.part_mut(key).set_expiry(key, at)
    }
    fn remove(&mut self, key: &[u8]) -> bool {
        self.part_mut(key).remove(key)
    }
    fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.part_mut(key).take(key)
    }
    fn remove_if_empty(&mut self, key: &[u8]) {
        self.part_mut(key).remove_if_empty(key)
    }
    fn note_fields(&mut self, key: &[u8]) {
        self.part_mut(key).note_fields(key)
    }
    fn whole(&mut self) -> Option<&mut Store> {
        None
    }
}

/// Number of databases when not configured otherwise.
pub const DEFAULT_DATABASES: usize = 16;
/// Upper bound for `--databases` and for database numbers read from files.
pub const MAX_DATABASES: usize = 65_536;

/// Every database (`SELECT 0`, `SELECT 1`, ...). See [`Db`] for how it is
/// locked.
pub struct Keyspace {
    dbs: Vec<Store>,
    /// WATCHed keys and blocked clients, which writes must signal.
    signals: Signals,
    /// Eviction candidates `(score, db, key)`, best last.
    pub evict_pool: Vec<(u64, usize, Vec<u8>)>,
    /// Where the random policies look first next time.
    pub next_evict_db: usize,
    /// Keys evicted since startup.
    pub evicted: u64,
}

/// WATCHed keys and blocked clients. Commands running in parallel (keyspace
/// held shared) signal their writes here, so it has a lock of its own; the
/// counters let them skip it when nobody watches or waits.
#[derive(Default)]
pub struct Signals {
    data: Mutex<SignalData>,
    /// Keys with a watcher, and keys with a blocked client.
    watched: AtomicUsize,
    blocking: AtomicUsize,
    /// Keys written that blocked clients wait on: `ready` is not empty.
    pending: AtomicBool,
}

#[derive(Default)]
struct SignalData {
    /// Keys someone has `WATCH`ed, by (database, key). The version goes up
    /// whenever the key may have been modified.
    watches: HashMap<(usize, Vec<u8>), Watched>,
    /// Blocked clients by id, and the queue of ids waiting on each key
    /// (oldest first).
    waiters: HashMap<u64, Waiter>,
    blocked_on: HashMap<(usize, Vec<u8>), VecDeque<u64>>,
    next_waiter: u64,
    /// Keys with waiters that were written to since the last time blocked
    /// clients were served.
    ready: VecDeque<(usize, Vec<u8>)>,
}

impl Signals {
    fn data(&self) -> MutexGuard<'_, SignalData> {
        self.data.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Updates the counters after `d` changed.
    fn publish(&self, d: &SignalData) {
        self.watched.store(d.watches.len(), Ordering::Relaxed);
        self.blocking.store(d.blocked_on.len(), Ordering::Relaxed);
        self.pending.store(!d.ready.is_empty(), Ordering::Release);
    }

    /// Records that `key` in `db` may have changed: for `WATCH`, and so
    /// clients blocked on it get another chance.
    pub fn touch(&self, db: usize, key: &[u8]) {
        if self.watched.load(Ordering::Relaxed) == 0 && self.blocking.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut d = self.data();
        d.touch(db, key);
        self.publish(&d);
    }

    /// Blocked clients may be able to proceed (call `serve_ready`).
    pub fn pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    /// [`Keyspace::watch`] with the keyspace held shared. Call it holding
    /// the key's stripe, so no write to the key is half done.
    pub fn watch(&self, db: usize, key: &[u8]) -> u64 {
        let mut d = self.data();
        let version = d.watch(db, key);
        self.publish(&d);
        version
    }

    /// [`Keyspace::unwatch`] with the keyspace held shared.
    pub fn unwatch(&self, db: usize, key: &[u8]) {
        let mut d = self.data();
        d.unwatch(db, key);
        self.publish(&d);
    }

    /// [`Keyspace::watch_version`] with the keyspace held shared. Writers
    /// bump the version while holding the key's stripe, so with that
    /// stripe held the answer covers every write to the key so far.
    pub fn watch_version(&self, db: usize, key: &[u8]) -> Option<u64> {
        self.data().version(db, key)
    }
}

impl SignalData {
    fn watch(&mut self, db: usize, key: &[u8]) -> u64 {
        let w = self.watches.entry((db, key.to_vec())).or_insert(Watched {
            watchers: 0,
            version: 0,
        });
        w.watchers += 1;
        w.version
    }

    fn unwatch(&mut self, db: usize, key: &[u8]) {
        let id = (db, key.to_vec());
        if let Some(w) = self.watches.get_mut(&id) {
            w.watchers -= 1;
            if w.watchers == 0 {
                self.watches.remove(&id);
            }
        }
    }

    fn version(&self, db: usize, key: &[u8]) -> Option<u64> {
        if self.watches.is_empty() {
            return None;
        }
        self.watches.get(&(db, key.to_vec())).map(|w| w.version)
    }

    fn touch(&mut self, db: usize, key: &[u8]) {
        if !self.blocked_on.is_empty() && self.blocked_on.contains_key(&(db, key.to_vec())) {
            self.ready.push_back((db, key.to_vec()));
        }
        if self.watches.is_empty() {
            return;
        }
        if let Some(w) = self.watches.get_mut(&(db, key.to_vec())) {
            w.version += 1;
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Watched {
    watchers: usize,
    version: u64,
}

/// Snapshots copy the data only; watches belong to live connections.
impl Clone for Keyspace {
    fn clone(&self) -> Self {
        Keyspace {
            dbs: self.dbs.clone(),
            ..Keyspace::new(0)
        }
    }
}

impl Default for Keyspace {
    fn default() -> Self {
        Keyspace::new(DEFAULT_DATABASES)
    }
}

impl std::fmt::Debug for Keyspace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keyspace")
            .field("databases", &self.dbs.len())
            .field("keys", &self.len())
            .finish()
    }
}

/// A keyspace whose database 0 is `store`.
impl From<Store> for Keyspace {
    fn from(store: Store) -> Self {
        let mut ks = Keyspace::default();
        ks.dbs[0] = store;
        ks
    }
}

impl Keyspace {
    pub fn new(databases: usize) -> Self {
        Keyspace {
            dbs: (0..databases.clamp(1, MAX_DATABASES))
                .map(|_| Store::default())
                .collect(),
            signals: Signals::default(),
            evict_pool: Vec::new(),
            next_evict_db: 0,
            evicted: 0,
        }
    }

    pub fn dbs_len(&self) -> usize {
        self.dbs.len()
    }

    fn signal_data(&mut self) -> &mut SignalData {
        self.signals
            .data
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// The signals, for commands running with the keyspace held shared.
    pub fn signals(&self) -> &Signals {
        &self.signals
    }

    /// Runs `f` on the signal data and updates the counters after.
    fn with_signals<R>(&mut self, f: impl FnOnce(&mut SignalData) -> R) -> R {
        let r = f(self.signal_data());
        let d = self
            .signals
            .data
            .get_mut()
            .unwrap_or_else(|p| p.into_inner());
        self.signals
            .watched
            .store(d.watches.len(), Ordering::Relaxed);
        self.signals
            .blocking
            .store(d.blocked_on.len(), Ordering::Relaxed);
        self.signals
            .pending
            .store(!d.ready.is_empty(), Ordering::Release);
        r
    }

    /// Registers a blocked client; returns its id.
    pub fn add_waiter(&mut self, waiter: Waiter) -> u64 {
        self.with_signals(|d| {
            d.next_waiter += 1;
            let id = d.next_waiter;
            for key in &waiter.keys {
                d.blocked_on
                    .entry((waiter.db, key.clone()))
                    .or_default()
                    .push_back(id);
            }
            d.waiters.insert(id, waiter);
            id
        })
    }

    /// Unregisters a blocked client. Returns it if it was still waiting.
    pub fn remove_waiter(&mut self, id: u64) -> Option<Waiter> {
        self.with_signals(|d| {
            let waiter = d.waiters.remove(&id)?;
            for key in &waiter.keys {
                let slot = (waiter.db, key.clone());
                if let Some(queue) = d.blocked_on.get_mut(&slot) {
                    queue.retain(|&w| w != id);
                    if queue.is_empty() {
                        d.blocked_on.remove(&slot);
                    }
                }
            }
            Some(waiter)
        })
    }

    pub fn waiter(&mut self, id: u64) -> Option<&Waiter> {
        self.signal_data().waiters.get(&id)
    }

    /// Ids waiting on `key`, oldest first.
    pub fn waiting_on(&mut self, db: usize, key: &[u8]) -> Vec<u64> {
        self.signal_data()
            .blocked_on
            .get(&(db, key.to_vec()))
            .map(|q| q.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Keys someone is `WATCH`ing.
    pub fn watched_keys(&self) -> usize {
        self.signals.watched.load(Ordering::Relaxed)
    }

    /// Keys some blocked client waits on.
    pub fn blocking_keys(&self) -> usize {
        self.signals.blocking.load(Ordering::Relaxed)
    }

    /// Totals of the keyspace hit/miss and expired counters.
    pub fn read_stats(&self) -> (u64, u64, u64) {
        self.dbs.iter().fold((0, 0, 0), |(h, m, e), s| {
            let (sh, sm, se) = s.read_stats();
            (h + sh, m + sm, e + se)
        })
    }

    pub fn blocked_count(&self) -> usize {
        self.signals.data().waiters.len()
    }

    /// The next key that may let blocked clients proceed.
    pub fn take_ready(&mut self) -> Option<(usize, Vec<u8>)> {
        if !self.signals.pending() {
            return None;
        }
        self.with_signals(|d| d.ready.pop_front())
    }

    /// Starts watching `key` in database `db`; returns its current version.
    pub fn watch(&mut self, db: usize, key: &[u8]) -> u64 {
        self.with_signals(|d| d.watch(db, key))
    }

    /// Stops one watcher of `key`.
    pub fn unwatch(&mut self, db: usize, key: &[u8]) {
        self.with_signals(|d| d.unwatch(db, key))
    }

    /// Current version of a watched key (`None` if nobody watches it).
    pub fn watch_version(&mut self, db: usize, key: &[u8]) -> Option<u64> {
        self.signal_data().version(db, key)
    }

    /// Records that `key` in `db` may have changed: for `WATCH`, and so
    /// clients blocked on it get another chance.
    pub fn touch(&mut self, db: usize, key: &[u8]) {
        if self.signals.watched.load(Ordering::Relaxed) == 0
            && self.signals.blocking.load(Ordering::Relaxed) == 0
        {
            return;
        }
        self.with_signals(|d| d.touch(db, key));
    }

    /// Records that every key of database `db` (or of all databases, with
    /// `None`) may have changed.
    pub fn touch_db(&mut self, db: Option<usize>) {
        self.with_signals(|d| {
            for ((n, _), w) in &mut d.watches {
                if db.is_none_or(|db| db == *n) {
                    w.version += 1;
                }
            }
            let blocked: Vec<_> = d
                .blocked_on
                .keys()
                .filter(|(n, _)| db.is_none_or(|db| db == *n))
                .cloned()
                .collect();
            d.ready.extend(blocked);
        })
    }

    pub fn databases(&self) -> usize {
        self.dbs.len()
    }

    /// Database `index`. Panics if it doesn't exist; callers validate
    /// indexes from clients first.
    pub fn db(&mut self, index: usize) -> &mut Store {
        &mut self.dbs[index]
    }

    /// Database `index` for locking its stripes from several threads
    /// (loading a file in parallel). Panics if it doesn't exist.
    pub fn store(&self, index: usize) -> &Store {
        &self.dbs[index]
    }

    /// `(index, store)` for every database, empty ones included.
    pub fn iter(&self) -> impl Iterator<Item = (usize, &Store)> {
        self.dbs.iter().enumerate()
    }

    /// Every database's stripes, for a snapshot that lets go of each one
    /// once it's done with it (a stripe nobody else shares any more is
    /// changed in place again, without a copy).
    pub fn into_parts(self) -> Vec<Vec<Arc<Part>>> {
        self.dbs
            .into_iter()
            .map(|s| {
                s.stripes
                    .into_vec()
                    .into_iter()
                    .map(|s| s.part.into_inner())
                    .collect()
            })
            .collect()
    }

    /// Total keys in all databases (expired keys not yet swept included).
    pub fn len(&self) -> usize {
        self.dbs.iter().map(Store::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.dbs.iter().all(Store::is_empty)
    }

    pub fn swap(&mut self, a: usize, b: usize) {
        self.dbs.swap(a, b);
    }

    pub fn clear(&mut self) {
        self.dbs.iter_mut().for_each(Store::clear);
    }

    pub fn sweep_expired(&mut self, budget: usize) {
        for (i, store) in self.dbs.iter_mut().enumerate() {
            if store.expiring_count() > 0 || store.field_expiring_count() > 0 {
                notify::in_db(i, || store.sweep_expired(budget));
            }
        }
    }
}

/// The keyspace behind its lock: held exclusively by commands that need the
/// whole keyspace, or shared by commands that only touch some keys (each
/// then locks the stripes of its keys; see [`Store::lock_stripes`]).
struct World {
    lock: ShardedRwLock,
    ks: std::cell::UnsafeCell<Keyspace>,
}

// SAFETY: `ks` is only reached through the guards below, which hold `lock`.
unsafe impl Sync for World {}
unsafe impl Send for World {}

/// Shared handle to the keyspace and its persistence state.
#[derive(Clone)]
pub struct Db {
    inner: Arc<World>,
    persistence: Arc<Persistence>,
    hub: Arc<Hub>,
    /// The Lua engine, created on first use.
    scripting: Arc<OnceLock<crate::script::Engine>>,
    script_control: Arc<crate::script::Controls>,
    stats: Arc<crate::stats::Stats>,
}

impl Default for Db {
    fn default() -> Self {
        Db::new()
    }
}

impl Db {
    /// An in-memory database that never snapshots on its own.
    pub fn new() -> Self {
        Db::with_config(Config::in_memory())
    }

    pub fn with_config(config: Config) -> Self {
        let stats = crate::stats::Stats::default();
        stats.slowlog_slower_than.store(
            config.slowlog_log_slower_than,
            std::sync::atomic::Ordering::Relaxed,
        );
        stats
            .slowlog_max_len
            .store(config.slowlog_max_len, std::sync::atomic::Ordering::Relaxed);
        Db {
            inner: Arc::new(World {
                lock: ShardedRwLock::default(),
                ks: std::cell::UnsafeCell::new(Keyspace::new(config.databases)),
            }),
            persistence: Arc::new(Persistence::new(config)),
            hub: Arc::default(),
            scripting: Arc::default(),
            script_control: Arc::default(),
            stats: Arc::new(stats),
        }
    }

    pub fn scripting(&self) -> &crate::script::Engine {
        self.scripting
            .get_or_init(|| crate::script::Engine::new(Arc::clone(&self.script_control)))
    }

    /// Running-script state; doesn't create the engine.
    pub fn script_control(&self) -> &crate::script::Controls {
        &self.script_control
    }

    pub fn stats(&self) -> &crate::stats::Stats {
        &self.stats
    }

    pub fn hub(&self) -> &Arc<Hub> {
        &self.hub
    }

    pub fn persistence(&self) -> &Arc<Persistence> {
        &self.persistence
    }

    /// Publishes the keyspace events of what runs until the scope is
    /// dropped, for keys in database `db` (see [`notify`]).
    #[inline]
    pub fn notify_scope(&self, db: usize) -> notify::Scope<'_> {
        notify::scope(&self.persistence.live, &self.hub, db)
    }

    /// The whole keyspace, for background work that can wait for its next
    /// turn: `None` while a script runs (waiting would tie up a runtime
    /// thread for as long as a slow script runs). Otherwise it waits: under
    /// load, commands holding the keyspace shared almost always hold it, so
    /// only trying would starve the work. Holders are short and waiting
    /// writers keep new shared holders out.
    pub fn try_lock(&self) -> Option<KsGuard<'_>> {
        let guard = match self.inner.lock.try_write() {
            Some(g) => g,
            None if self.script_control.running() => return None,
            None => self.inner.lock.write(),
        };
        Some(KsGuard {
            _guard: guard,
            // SAFETY: the write lock is held for as long as the guard lives.
            ks: unsafe { &mut *self.inner.ks.get() },
        })
    }

    /// The whole keyspace, waiting for it if need be.
    pub fn lock(&self) -> KsGuard<'_> {
        let guard = self.inner.lock.write();
        KsGuard {
            _guard: guard,
            // SAFETY: the write lock is held for as long as the guard lives.
            ks: unsafe { &mut *self.inner.ks.get() },
        }
    }

    /// The keyspace held shared, for a command that only touches some keys:
    /// others like it run at the same time, each in the stripes it locks.
    pub fn shared(&self) -> Shared<'_> {
        Shared {
            _guard: self.inner.lock.read(),
            ks: self.inner.ks.get(),
        }
    }
}

/// The keyspace held exclusively (see [`Db::lock`]).
pub struct KsGuard<'a> {
    _guard: WriteGuard<'a>,
    ks: &'a mut Keyspace,
}

impl std::ops::Deref for KsGuard<'_> {
    type Target = Keyspace;
    fn deref(&self) -> &Keyspace {
        self.ks
    }
}

impl std::ops::DerefMut for KsGuard<'_> {
    fn deref_mut(&mut self) -> &mut Keyspace {
        self.ks
    }
}

/// The keyspace held shared (see [`Db::shared`]). It gives out only what
/// is safe to use alongside other shared holders: a database's stripes,
/// locked one by one, and the signals.
pub struct Shared<'a> {
    _guard: ReadGuard<'a>,
    ks: *const Keyspace,
}

impl Shared<'_> {
    /// Database `index`, if it exists.
    pub fn store(&self, index: usize) -> Option<&Store> {
        // SAFETY: the read lock keeps exclusive holders out, so the
        // database list doesn't change; a `&Store` is only used here to
        // lock stripes (see `Stripe`).
        #[allow(clippy::needless_borrow)] // rustc wants it explicit
        unsafe {
            (&(*self.ks).dbs).get(index)
        }
    }

    pub fn signals(&self) -> &Signals {
        // SAFETY: as above; `Signals` has its own lock.
        unsafe { &(*self.ks).signals }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Threads hammering one stripe through `with_stripe`: every command
    /// runs exactly once, whichever thread runs it, and each thread's
    /// commands run in its own order.
    #[test]
    fn with_stripe_runs_every_queued_command_once() {
        let store = Store::default();
        let i = stripe_of(b"hot");
        let threads = 8;
        let per = 20_000;
        std::thread::scope(|s| {
            for t in 0..threads {
                let store = &store;
                s.spawn(move || {
                    for n in 0..per {
                        let mut seen = None;
                        store.with_stripe(i, |v| {
                            // One shared counter and one per thread, both
                            // on the hot key's stripe.
                            let total = v.get(b"hot").map_or(0, |e| match &e.value {
                                Value::Str(b) => {
                                    std::str::from_utf8(b).unwrap().parse::<u64>().unwrap()
                                }
                                _ => unreachable!(),
                            });
                            v.set(
                                b"hot".to_vec(),
                                Entry::new(Value::Str((total + 1).to_string().into_bytes().into())),
                            );
                            seen = Some(total);
                        });
                        assert!(seen.is_some(), "thread {t} command {n} didn't run");
                    }
                });
            }
        });
        let mut store = store;
        let total = match &store.get(b"hot").unwrap().value {
            Value::Str(b) => String::from_utf8(b.to_vec()).unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(total, (threads * per).to_string());
    }

    /// A command that panics on another thread's turn panics in its own.
    #[test]
    fn with_stripe_panics_on_the_callers_thread() {
        let store = Store::default();
        let i = 7;
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            let store = &store;
            let stop = &stop;
            // Keeps the stripe busy so the others queue.
            s.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    store.with_stripe(i, |_| std::thread::yield_now());
                }
            });
            let panicked = (0..200)
                .filter(|n| {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        store.with_stripe(i, |_| {
                            if n % 2 == 0 {
                                panic!("command {n}");
                            }
                        })
                    }))
                    .is_err()
                })
                .count();
            stop.store(true, Ordering::Relaxed);
            assert_eq!(panicked, 100);
        });
    }

    #[test]
    fn stripes_and_parts_keep_to_their_cache_lines() {
        use std::mem::offset_of;
        // A part's counters, which every read bumps, fit its first line.
        let counters_end = offset_of!(Part, misses) + 8;
        assert!(counters_end <= 64, "counters end at byte {counters_end}");
        #[cfg(target_os = "linux")]
        {
            // One line per stripe; parts start on a line of their own.
            assert_eq!(std::mem::align_of::<Stripe>(), 64);
            assert_eq!(std::mem::size_of::<Stripe>(), 64);
            assert_eq!(std::mem::align_of::<Part>(), 64);
        }
    }

    #[test]
    fn stripe_masks() {
        let last = STRIPES - 1;
        let mut m = StripeMask::EMPTY;
        assert!(m.is_empty() && m.top() == 0 && m.iter().next().is_none());
        for i in [last, 0, 63.min(last), 64.min(last), 3] {
            m.insert(i);
        }
        let want: Vec<usize> = {
            let mut v = vec![0, 3, 63.min(last), 64.min(last), last];
            v.dedup();
            v
        };
        assert_eq!(m.iter().collect::<Vec<_>>(), want);
        assert_eq!(m.len(), want.len());
        assert_eq!(m.top(), STRIPES);
        assert!(m.contains(3) && !m.contains(4));
        // `below` cuts inside a word and at word edges.
        assert_eq!(m.below(4).iter().collect::<Vec<_>>(), [0, 3]);
        assert_eq!(m.below(0), StripeMask::EMPTY);
        assert_eq!(m.below(STRIPES), m);
        assert_eq!(m.below(64).iter().max(), Some(63.min(last)));
        let low = StripeMask::of(3);
        assert_eq!(m.minus(&low).iter().next(), Some(0));
        assert!(!m.minus(&low).contains(3));
        assert_eq!(low.top(), 4);
        assert_eq!(
            StripeMask::of_keys([b"a".as_slice(), b"a"]),
            StripeMask::of(stripe_of(b"a"))
        );
        // Past the inline list: a bitset, same answers.
        let mut many = StripeMask::EMPTY;
        let picks: Vec<usize> = (0..40).map(|k| (k * 37 + 5) % STRIPES).rev().collect();
        for &i in &picks {
            many.insert(i);
            many.insert(i);
        }
        let mut sorted = picks.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(many.iter().collect::<Vec<_>>(), sorted);
        assert_eq!(many.len(), sorted.len());
        assert_eq!(many.top(), sorted.last().unwrap() + 1);
        let cut = sorted[sorted.len() / 2];
        assert_eq!(
            many.below(cut).iter().collect::<Vec<_>>(),
            sorted
                .iter()
                .copied()
                .filter(|&i| i < cut)
                .collect::<Vec<_>>()
        );
        assert!(many.minus(&many).is_empty());
        assert!(sorted.iter().all(|&i| many.contains(i)));
    }
    use std::time::Duration;

    fn s(v: &str) -> Value {
        Value::Str(v.as_bytes().to_vec().into())
    }

    #[test]
    fn expired_keys_disappear_on_read() {
        let mut st = Store::default();
        let past = Instant::now() - Duration::from_millis(1);
        st.set(b"a".to_vec(), Entry::with_expiry(s("1"), Some(past)));
        assert!(st.get(b"a").is_none());
        assert_eq!(st.len(), 0);
        assert_eq!(st.expiring_count(), 0);
    }

    #[test]
    fn sweeper_removes_unread_expired_keys_only() {
        let mut st = Store::default();
        let past = Instant::now() - Duration::from_millis(1);
        let future = Instant::now() + Duration::from_secs(60);
        for i in 0..10u8 {
            st.set(vec![i], Entry::with_expiry(s("x"), Some(past)));
        }
        st.set(b"later".to_vec(), Entry::with_expiry(s("x"), Some(future)));
        st.set(b"forever".to_vec(), Entry::new(s("x")));
        st.sweep_expired(100);
        assert_eq!(st.len(), 2);
        assert_eq!(st.expiring_count(), 1);
    }

    /// The expiry index keeps hashes, not keys: the sweeper, volatile
    /// sampling and the soonest deadline find their keys again, in a small
    /// table (compared in order) and a big one (through its slots), with
    /// deadlines shared by many keys and TTLs that changed.
    #[test]
    fn expiry_index_finds_keys_by_hash() {
        for n in [5usize, 3000, 20_000] {
            let mut p = Part::default();
            let now = Instant::now();
            let past = |i: usize| now - Duration::from_millis(1 + (i % 7) as u64);
            let future = |i: usize| now + Duration::from_secs(60 + (i % 5) as u64);
            for i in 0..n {
                let key = format!("key:{i}").into_bytes();
                let at = match i % 4 {
                    0 => Some(past(i)),
                    1 | 2 => Some(future(i)),
                    _ => None,
                };
                p.set(key, Entry::with_expiry(s("v"), at));
            }
            // Every fourth key from 1 gets a past deadline instead, every
            // fourth from 2 loses its TTL, every fourth from 3 gains one.
            for i in 0..n {
                let key = format!("key:{i}").into_bytes();
                match i % 4 {
                    1 if i % 8 == 1 => assert!(p.set_expiry(&key, Some(past(i)))),
                    2 => assert!(p.set_expiry(&key, None)),
                    3 => assert!(p.set_expiry(&key, Some(future(i)))),
                    _ => {}
                }
            }
            let expired = (0..n).filter(|i| i % 4 == 0 || i % 8 == 1).count();
            let volatile = (0..n).filter(|i| i % 4 == 1 || i % 4 == 3).count();
            assert_eq!(
                p.expiring_count(),
                volatile + (0..n).filter(|i| i % 4 == 0).count()
            );

            let (at, key) = p.soonest_expiry().unwrap();
            assert_eq!(p.peek(&key).and_then(Entry::expires_at), Some(at));
            for r in 0..50u64 {
                let key = p
                    .sample_volatile(r.wrapping_mul(0x9E37_79B9_7F4A_7C15))
                    .unwrap();
                assert!(p.peek(&key).unwrap().expires_at().is_some());
            }

            assert_eq!(p.sweep_expired(usize::MAX), expired);
            assert_eq!(p.len(), n - expired);
            assert_eq!(
                p.expiring_count(),
                volatile - (0..n).filter(|i| i % 8 == 1).count()
            );
            for i in 0..n {
                let key = format!("key:{i}").into_bytes();
                assert_eq!(p.peek(&key).is_some(), i % 4 != 0 && i % 8 != 1, "{i}");
            }
        }
    }

    /// Keys whose hashes start alike and whose deadlines fall in the same
    /// ms share one index item: it stays while either has that deadline,
    /// and sweeping it takes both.
    #[test]
    fn keys_sharing_an_expiry_item() {
        let prefix = |k: &[u8]| crate::scan::hash(k) >> (64 - ITEM_HASH_BITS);
        let mut seen = HashMap::new();
        let (a, b) = (0u32..)
            .find_map(|i| {
                let k = format!("k{i}").into_bytes();
                seen.insert(prefix(&k), k.clone()).map(|other| (other, k))
            })
            .unwrap();
        for filler in [0usize, 2000] {
            let mut p = Part::default();
            for i in 0..filler {
                p.set(format!("f{i}").into_bytes(), Entry::new(s("x")));
            }
            let soon = Instant::now() + Duration::from_millis(30);
            p.set(a.clone(), Entry::with_expiry(s("a"), Some(soon)));
            p.set(b.clone(), Entry::with_expiry(s("b"), Some(soon)));
            assert_eq!((p.expiries.len(), p.expiring_count()), (1, 2));
            // One leaves the item: it stays for the other.
            p.set_expiry(&a, None);
            assert_eq!((p.expiries.len(), p.expiring_count()), (1, 1));
            p.set_expiry(&a, Some(soon));
            std::thread::sleep(Duration::from_millis(40));
            assert_eq!(p.sweep_expired(100), 2);
            assert!(p.peek(&a).is_none() && p.peek(&b).is_none());
            assert_eq!(
                (p.expiries.len(), p.expiring_count(), p.len()),
                (0, 0, filler)
            );
            // Deleting both by hand empties it too.
            p.set(
                a.clone(),
                Entry::with_expiry(s("a"), Some(soon + Duration::from_secs(60))),
            );
            p.set(
                b.clone(),
                Entry::with_expiry(s("b"), Some(soon + Duration::from_secs(60))),
            );
            assert!(p.remove(&b));
            assert_eq!((p.expiries.len(), p.expiring_count()), (1, 1));
            assert!(p.take(&a).is_some());
            assert_eq!((p.expiries.len(), p.expiring_count()), (0, 0));
        }
    }

    #[test]
    fn index_stays_exact_when_ttl_changes() {
        let mut st = Store::default();
        let future = Instant::now() + Duration::from_secs(60);
        for _ in 0..100 {
            st.set(b"k".to_vec(), Entry::with_expiry(s("v"), Some(future)));
        }
        assert_eq!(st.expiring_count(), 1);
        st.set_expiry(b"k", None);
        assert_eq!(st.expiring_count(), 0);
        st.set_expiry(b"k", Some(future));
        st.remove(b"k");
        assert_eq!(st.expiring_count(), 0);
    }

    /// Shared holders run side by side, each in the stripes it locks; an
    /// exclusive holder waits for them and keeps them out.
    #[test]
    fn shared_and_exclusive() {
        let db = Db::new();
        let a = b"alpha".to_vec();
        let b = (0..1000u32)
            .map(|i| format!("k{i}").into_bytes())
            .find(|k| stripe_of(k) != stripe_of(&a))
            .unwrap();
        {
            let sh = db.shared();
            let mut va = sh
                .store(0)
                .unwrap()
                .lock_stripes(StripeMask::of(stripe_of(&a)));
            // Another stripe can be locked while this one is held.
            let probe = db.clone();
            let kb = b.clone();
            let other = std::thread::spawn(move || {
                let sh = probe.shared();
                let mut vb = sh
                    .store(0)
                    .unwrap()
                    .lock_stripes(StripeMask::of(stripe_of(&kb)));
                vb.set(kb, Entry::new(Value::Str(b"2".to_vec().into())));
            });
            other.join().unwrap();
            va.set(a.clone(), Entry::new(Value::Str(b"1".to_vec().into())));
            assert!(db.inner.lock.try_write().is_none());
        }
        let mut ks = db.lock();
        assert_eq!(ks.db(0).len(), 2);
        assert!(ks.db(0).get(&a).is_some() && ks.db(0).get(&b).is_some());
    }

    /// A SCAN over the striped store returns every key once per full pass.
    #[test]
    fn scan_crosses_stripes() {
        let mut st = Store::default();
        for i in 0..5000u32 {
            st.set(format!("key:{i}").into_bytes(), Entry::new(s("v")));
        }
        let mut seen = std::collections::HashSet::new();
        let mut cursor = 0;
        loop {
            let (keys, next) = st.scan(cursor, 10);
            seen.extend(keys);
            if next == 0 {
                break;
            }
            assert!(next > cursor);
            cursor = next;
        }
        assert_eq!(seen.len(), 5000);
        // Small databases come back in one call.
        let mut small = Store::default();
        for i in 0..7u32 {
            small.set(vec![i as u8], Entry::new(s("v")));
        }
        let (keys, next) = small.scan(0, 10);
        assert_eq!((keys.len(), next), (7, 0));
    }
}
