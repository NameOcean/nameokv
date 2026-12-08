use std::collections::{BTreeSet, HashMap, VecDeque};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use crate::block::Waiter;
use crate::config::Config;
use crate::glob::glob_match;
use crate::persist::Persistence;
use crate::pubsub::Hub;
use crate::scan;
use crate::table::{Dict, Members, Table};
use crate::zset::ZSet;

pub type Bytes = Vec<u8>;

#[derive(Debug, Clone)]
pub enum Value {
    Str(Bytes),
    // The bigger collections are boxed so every key's map slot stays small
    // (most keys are strings).
    Hash(Box<Dict>),
    List(Box<VecDeque<Bytes>>),
    Set(Box<Members>),
    ZSet(Box<ZSet>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::Hash(_) => "hash",
            Value::List(_) => "list",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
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
        }
    }

    pub fn as_str_mut(&mut self) -> Option<&mut Bytes> {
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

/// `at` as it reads back after being stored in an entry.
fn normalize_deadline(at: Option<Instant>) -> Option<Instant> {
    unpack_deadline(pack_deadline(at))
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

/// The keyspace. Expired keys are removed lazily on access and by a
/// background sweeper that walks an index ordered by deadline.
#[derive(Default, Clone)]
pub struct Store {
    /// Keys and entries, in a table whose hash order serves SCAN and
    /// RANDOMKEY directly.
    map: Table<(Box<[u8]>, Entry)>,
    /// Exactly one `(deadline, key)` per key that has a TTL.
    expiries: BTreeSet<(Instant, Vec<u8>)>,
    /// Reads of read-only commands that found their key, or didn't.
    pub hits: u64,
    pub misses: u64,
    /// Keys deleted because their TTL passed.
    pub expired: u64,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("keys", &self.map.len())
            .field("expiring", &self.expiries.len())
            .finish()
    }
}

impl Store {
    fn entry(&self, key: &[u8]) -> Option<&Entry> {
        self.map.get(key).map(|(_, e)| e)
    }

    fn entry_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.map.get_mut(key).map(|(_, e)| e)
    }

    /// Returns the live entry for `key`, deleting it first if it has
    /// expired, and records the access for eviction.
    pub fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let now = Instant::now();
        let flags = crate::stats::flags();
        let counting = flags & crate::stats::COUNT_READS != 0;
        if self.entry(key).is_some_and(|e| e.is_expired(now)) {
            self.remove(key);
            self.expired += 1;
            self.misses += counting as u64;
            return None;
        }
        match self.map.get_mut(key).map(|(_, e)| e) {
            Some(entry) => {
                self.hits += counting as u64;
                if flags & crate::stats::NO_TOUCH == 0 {
                    entry.access = crate::evict::on_access(entry.access, now);
                }
                Some(entry)
            }
            None => {
                self.misses += counting as u64;
                None
            }
        }
    }

    /// Like `get`, without counting as an access (`OBJECT`).
    pub fn get_untouched(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.live(key, Instant::now())
    }

    fn live(&mut self, key: &[u8], now: Instant) -> Option<&mut Entry> {
        if self.entry(key).is_some_and(|e| e.is_expired(now)) {
            self.remove(key);
            self.expired += 1;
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
        let (first, _) = self.expiries.first()?;
        let (last, _) = self.expiries.last()?;
        let span = last.saturating_duration_since(*first);
        let at = *first + span.mul_f64((r >> 11) as f64 / (1u64 << 53) as f64);
        self.expiries
            .range((at, Vec::new())..)
            .next()
            .or_else(|| self.expiries.last())
            .map(|(_, k)| k.clone())
    }

    /// The key with the soonest deadline.
    pub fn soonest_expiry(&self) -> Option<(Instant, Vec<u8>)> {
        self.expiries.first().cloned()
    }

    pub fn contains(&mut self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Inserts or replaces `key`, including its TTL.
    pub fn set(&mut self, key: Vec<u8>, mut entry: Entry) {
        let at = entry.expires_at();
        if let Some(at) = at {
            self.expiries.insert((at, key.clone()));
        }
        let old_access = self.entry(&key).map(|e| e.access);
        entry.access = crate::evict::on_store(entry.access, old_access, Instant::now());
        match self.entry_mut(&key) {
            Some(old) => {
                let old_at = old.expires_at();
                *old = entry;
                if let Some(old_at) = old_at {
                    if Some(old_at) != at {
                        self.expiries.remove(&(old_at, key));
                    }
                }
            }
            None => self.map.push_new((key.into_boxed_slice(), entry)),
        }
    }

    /// Drops `key` from the map (not from `expiries`).
    fn unlink(&mut self, key: &[u8]) -> Option<Entry> {
        self.map.remove(key).map(|(_, e)| e)
    }

    /// Sets or clears the TTL of a live key. Returns false if the key does
    /// not exist.
    pub fn set_expiry(&mut self, key: &[u8], at: Option<Instant>) -> bool {
        let Some(entry) = self.get(key) else {
            return false;
        };
        let old_at = entry.expires_at();
        entry.expires_at = pack_deadline(at);
        let at = normalize_deadline(at);
        if let Some(old_at) = old_at {
            self.expiries.remove(&(old_at, key.to_vec()));
        }
        if let Some(at) = at {
            self.expiries.insert((at, key.to_vec()));
        }
        true
    }

    /// Removes a key. Returns true if a live key was removed.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        let Some(entry) = self.unlink(key) else {
            return false;
        };
        if let Some(at) = entry.expires_at() {
            self.expiries.remove(&(at, key.to_vec()));
        }
        !entry.is_expired(Instant::now())
    }

    /// Removes and returns the live entry for `key`, TTL included.
    pub fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.get(key)?;
        let entry = self.unlink(key)?;
        if let Some(at) = entry.expires_at() {
            self.expiries.remove(&(at, key.to_vec()));
        }
        Some(entry)
    }

    /// Deletes `key` if it holds a collection that has become empty.
    pub fn remove_if_empty(&mut self, key: &[u8]) {
        if self
            .entry(key)
            .is_some_and(|e| e.value.is_empty_collection())
        {
            self.remove(key);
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
        self.expiries.len()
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
                self.remove(&key);
                self.expired += 1;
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

    /// Removes up to `budget` keys whose deadline has passed.
    pub fn sweep_expired(&mut self, budget: usize) {
        let now = Instant::now();
        for _ in 0..budget {
            match self.expiries.first() {
                Some((at, _)) if *at <= now => {}
                _ => return,
            }
            if let Some((_, key)) = self.expiries.pop_first() {
                self.unlink(&key);
                self.expired += 1;
            }
        }
    }
}

/// Number of databases when not configured otherwise.
pub const DEFAULT_DATABASES: usize = 16;
/// Upper bound for `--databases` and for database numbers read from files.
pub const MAX_DATABASES: usize = 65_536;

/// Every database (`SELECT 0`, `SELECT 1`, ...), behind one lock.
pub struct Keyspace {
    dbs: Vec<Store>,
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
    /// Eviction candidates `(score, db, key)`, best last.
    pub evict_pool: Vec<(u64, usize, Vec<u8>)>,
    /// Where the random policies look first next time.
    pub next_evict_db: usize,
    /// Keys evicted since startup.
    pub evicted: u64,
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
            dbs: vec![Store::default(); databases.clamp(1, MAX_DATABASES)],
            watches: HashMap::new(),
            waiters: HashMap::new(),
            blocked_on: HashMap::new(),
            next_waiter: 0,
            ready: VecDeque::new(),
            evict_pool: Vec::new(),
            next_evict_db: 0,
            evicted: 0,
        }
    }

    pub fn dbs_len(&self) -> usize {
        self.dbs.len()
    }

    /// Registers a blocked client; returns its id.
    pub fn add_waiter(&mut self, waiter: Waiter) -> u64 {
        self.next_waiter += 1;
        let id = self.next_waiter;
        for key in &waiter.keys {
            self.blocked_on
                .entry((waiter.db, key.clone()))
                .or_default()
                .push_back(id);
        }
        self.waiters.insert(id, waiter);
        id
    }

    /// Unregisters a blocked client. Returns it if it was still waiting.
    pub fn remove_waiter(&mut self, id: u64) -> Option<Waiter> {
        let waiter = self.waiters.remove(&id)?;
        for key in &waiter.keys {
            let slot = (waiter.db, key.clone());
            if let Some(queue) = self.blocked_on.get_mut(&slot) {
                queue.retain(|&w| w != id);
                if queue.is_empty() {
                    self.blocked_on.remove(&slot);
                }
            }
        }
        Some(waiter)
    }

    pub fn waiter(&self, id: u64) -> Option<&Waiter> {
        self.waiters.get(&id)
    }

    /// Ids waiting on `key`, oldest first.
    pub fn waiting_on(&self, db: usize, key: &[u8]) -> Vec<u64> {
        self.blocked_on
            .get(&(db, key.to_vec()))
            .map(|q| q.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Keys someone is `WATCH`ing.
    pub fn watched_keys(&self) -> usize {
        self.watches.len()
    }

    /// Keys some blocked client waits on.
    pub fn blocking_keys(&self) -> usize {
        self.blocked_on.len()
    }

    /// Totals of the keyspace hit/miss and expired counters.
    pub fn read_stats(&self) -> (u64, u64, u64) {
        self.dbs.iter().fold((0, 0, 0), |(h, m, e), s| {
            (h + s.hits, m + s.misses, e + s.expired)
        })
    }

    pub fn blocked_count(&self) -> usize {
        self.waiters.len()
    }

    /// The next key that may let blocked clients proceed.
    pub fn take_ready(&mut self) -> Option<(usize, Vec<u8>)> {
        self.ready.pop_front()
    }

    fn mark_ready(&mut self, db: usize, key: &[u8]) {
        if !self.blocked_on.is_empty() && self.blocked_on.contains_key(&(db, key.to_vec())) {
            self.ready.push_back((db, key.to_vec()));
        }
    }

    /// Starts watching `key` in database `db`; returns its current version.
    pub fn watch(&mut self, db: usize, key: &[u8]) -> u64 {
        let w = self.watches.entry((db, key.to_vec())).or_insert(Watched {
            watchers: 0,
            version: 0,
        });
        w.watchers += 1;
        w.version
    }

    /// Stops one watcher of `key`.
    pub fn unwatch(&mut self, db: usize, key: &[u8]) {
        let id = (db, key.to_vec());
        if let Some(w) = self.watches.get_mut(&id) {
            w.watchers -= 1;
            if w.watchers == 0 {
                self.watches.remove(&id);
            }
        }
    }

    /// Current version of a watched key (`None` if nobody watches it).
    pub fn watch_version(&self, db: usize, key: &[u8]) -> Option<u64> {
        self.watches.get(&(db, key.to_vec())).map(|w| w.version)
    }

    /// Records that `key` in `db` may have changed: for `WATCH`, and so
    /// clients blocked on it get another chance.
    pub fn touch(&mut self, db: usize, key: &[u8]) {
        self.mark_ready(db, key);
        if self.watches.is_empty() {
            return;
        }
        if let Some(w) = self.watches.get_mut(&(db, key.to_vec())) {
            w.version += 1;
        }
    }

    /// Records that every key of database `db` (or of all databases, with
    /// `None`) may have changed.
    pub fn touch_db(&mut self, db: Option<usize>) {
        for ((d, _), w) in &mut self.watches {
            if db.is_none_or(|db| db == *d) {
                w.version += 1;
            }
        }
        let blocked: Vec<_> = self
            .blocked_on
            .keys()
            .filter(|(d, _)| db.is_none_or(|db| db == *d))
            .cloned()
            .collect();
        self.ready.extend(blocked);
    }

    pub fn databases(&self) -> usize {
        self.dbs.len()
    }

    /// Database `index`. Panics if it doesn't exist; callers validate
    /// indexes from clients first.
    pub fn db(&mut self, index: usize) -> &mut Store {
        &mut self.dbs[index]
    }

    /// Database `index`, adding databases if needed (used when loading
    /// files that may come from a server with more databases).
    pub fn db_growing(&mut self, index: usize) -> &mut Store {
        if index >= self.dbs.len() {
            self.dbs.resize_with(index + 1, Store::default);
        }
        &mut self.dbs[index]
    }

    /// `(index, store)` for every database, empty ones included.
    pub fn iter(&self) -> impl Iterator<Item = (usize, &Store)> {
        self.dbs.iter().enumerate()
    }

    /// Total keys in all databases (expired keys not yet swept included).
    pub fn len(&self) -> usize {
        self.dbs.iter().map(Store::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.dbs.iter().all(Store::is_empty)
    }

    /// Changes the number of databases. Fails with the first non-empty
    /// database that would be dropped.
    pub fn set_databases(&mut self, n: usize) -> Result<(), usize> {
        if let Some(i) = (n..self.dbs.len()).find(|&i| !self.dbs[i].is_empty()) {
            return Err(i);
        }
        self.dbs
            .resize_with(n.clamp(1, MAX_DATABASES), Store::default);
        Ok(())
    }

    pub fn swap(&mut self, a: usize, b: usize) {
        self.dbs.swap(a, b);
    }

    pub fn clear(&mut self) {
        self.dbs.iter_mut().for_each(Store::clear);
    }

    pub fn sweep_expired(&mut self, budget: usize) {
        for store in &mut self.dbs {
            if store.expiring_count() > 0 {
                store.sweep_expired(budget);
            }
        }
    }
}

/// Shared handle to the keyspace and its persistence state.
#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<Keyspace>>,
    persistence: Arc<Persistence>,
    hub: Arc<Hub>,
    /// The Lua engine, created on first use.
    scripting: Arc<OnceLock<crate::script::Engine>>,
    script_control: Arc<crate::script::Control>,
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
            inner: Arc::new(Mutex::new(Keyspace::new(config.databases))),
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
    pub fn script_control(&self) -> &crate::script::Control {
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

    /// The keyspace if no one holds it, for background work that can wait
    /// for its next turn. Blocking would tie up a runtime thread for as long
    /// as a slow script runs.
    pub fn try_lock(&self) -> Option<MutexGuard<'_, Keyspace>> {
        match self.inner.try_lock() {
            Ok(guard) => Some(guard),
            Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    fn lock_raw(&self) -> MutexGuard<'_, Keyspace> {
        // Commands don't leave the map half-updated if they panic, so a
        // poisoned lock is still safe to keep using.
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The keyspace, waiting for it if need be. Inside a [`Batch`] on this
    /// thread, the first call takes the lock and later calls reuse it.
    pub fn lock(&self) -> KsGuard<'_> {
        let me = Arc::as_ptr(&self.inner);
        let lent = HELD.with_borrow_mut(|held| {
            let held = held.as_mut().filter(|h| h.owner == me && !h.lent)?;
            let guard = match &mut held.guard {
                Some(guard) => guard,
                none => none.insert(unbound(self.lock_raw())),
            };
            held.lent = true;
            Some(&mut **guard as *mut Keyspace)
        });
        match lent {
            // SAFETY: the guard stays in the slot while lent (`lent` stops
            // a second loan and `Batch::release` from dropping it), so
            // this is the only reference to the locked keyspace.
            Some(ks) => KsGuard::Lent(unsafe { &mut *ks }),
            None => KsGuard::Own(self.lock_raw()),
        }
    }

    /// Lets this thread keep the keyspace lock from one command to the
    /// next, so a pipelined batch takes it once instead of once per
    /// command. The lock is taken on first use and given up when the batch
    /// ends or on [`Batch::release`]. Never hold one across an `.await`.
    pub fn batch(&self) -> Batch<'_> {
        HELD.with_borrow_mut(|held| {
            debug_assert!(held.is_none(), "batches don't nest");
            *held = Some(Held {
                owner: Arc::as_ptr(&self.inner),
                guard: None,
                lent: false,
            });
        });
        Batch { _db: self }
    }
}

/// Lets a guard live in the [`HELD`] slot.
fn unbound(guard: MutexGuard<'_, Keyspace>) -> MutexGuard<'static, Keyspace> {
    // SAFETY: the slot is only filled inside a `Batch`, which borrows the
    // `Db` and empties the slot when it ends, so the mutex outlives it.
    unsafe { std::mem::transmute(guard) }
}

/// The keyspace lock a [`Batch`] holds on this thread.
struct Held {
    owner: *const Mutex<Keyspace>,
    guard: Option<MutexGuard<'static, Keyspace>>,
    /// A [`KsGuard::Lent`] is out.
    lent: bool,
}

thread_local! {
    static HELD: std::cell::RefCell<Option<Held>> = const { std::cell::RefCell::new(None) };
}

/// See [`Db::batch`].
pub struct Batch<'a> {
    _db: &'a Db,
}

impl Batch<'_> {
    /// Gives up the lock (if taken) so other connections get a turn; the
    /// next [`Db::lock`] takes it again.
    pub fn release(&self) {
        let guard = HELD.with_borrow_mut(|held| {
            let held = held.as_mut()?;
            assert!(!held.lent, "keyspace released while in use");
            held.guard.take()
        });
        drop(guard);
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        let held = HELD.with_borrow_mut(Option::take);
        drop(held);
    }
}

/// The locked keyspace: a lock of its own, or the one a [`Batch`] holds.
pub enum KsGuard<'a> {
    Own(MutexGuard<'a, Keyspace>),
    Lent(&'a mut Keyspace),
}

impl std::ops::Deref for KsGuard<'_> {
    type Target = Keyspace;
    fn deref(&self) -> &Keyspace {
        match self {
            KsGuard::Own(g) => g,
            KsGuard::Lent(ks) => ks,
        }
    }
}

impl std::ops::DerefMut for KsGuard<'_> {
    fn deref_mut(&mut self) -> &mut Keyspace {
        match self {
            KsGuard::Own(g) => g,
            KsGuard::Lent(ks) => ks,
        }
    }
}

impl Drop for KsGuard<'_> {
    fn drop(&mut self) {
        if let KsGuard::Lent(_) = self {
            // `try_with`: the thread may be tearing down its locals.
            let _ = HELD.try_with(|held| {
                if let Some(h) = held.borrow_mut().as_mut() {
                    h.lent = false;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn s(v: &str) -> Value {
        Value::Str(v.as_bytes().to_vec())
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

    /// Inside a batch the lock is taken once and lent to each `lock()`;
    /// other threads get it when the batch releases it or ends.
    #[test]
    fn batch_keeps_the_lock_between_commands() {
        let db = Db::new();
        let other = Db::new();
        let batch = db.batch();
        db.lock().evicted = 1;
        assert_eq!(db.lock().evicted, 1);
        // A different Db is unaffected by this batch.
        assert!(other.try_lock().is_some());
        // Held between the two `lock()` calls, not just during them.
        let probe = db.clone();
        let held = std::thread::spawn(move || probe.try_lock().is_none());
        assert!(held.join().unwrap());
        batch.release();
        let probe = db.clone();
        let free = std::thread::spawn(move || probe.try_lock().is_some());
        assert!(free.join().unwrap());
        // Taken again on next use, given up when the batch ends.
        db.lock().evicted += 1;
        drop(batch);
        let probe = db.clone();
        let after = std::thread::spawn(move || probe.lock().evicted);
        assert_eq!(after.join().unwrap(), 2);
        // Without a batch, each lock() is its own.
        assert_eq!(db.lock().evicted, 2);
    }
}
