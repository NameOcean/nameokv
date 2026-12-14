use std::collections::VecDeque;
use std::time::Duration;

use super::packed::{self, Item};
use super::*;
use crate::clock::{instant_from_unix, unix_now};
use crate::db::{Entry, Keyspace, MAX_DATABASES, Value};
use crate::dict::Dict;
use crate::members::Members;
use crate::stream::{Consumer, Group, Pending, Stream, StreamId};
use crate::zset::ZSet;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LoadStats {
    pub version: u32,
    pub keys: usize,
    /// Keys whose TTL had already passed; they are not loaded.
    pub expired: usize,
    /// Highest database number that received a key.
    pub max_db: usize,
}

/// A length field: either a length or a special string encoding.
enum Len {
    Len(u64),
    Encoded(u8),
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

type R<T> = Result<T, RdbError>;

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> R<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or(RdbError::Truncated)?;
        let out = self.buf.get(self.pos..end).ok_or(RdbError::Truncated)?;
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> R<u8> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> R<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("length checked"))
    }

    fn raw_len(&mut self) -> R<Len> {
        let first = self.u8()?;
        Ok(match first >> 6 {
            0 => Len::Len((first & 0x3f) as u64),
            1 => Len::Len((((first & 0x3f) as u64) << 8) | self.u8()? as u64),
            2 => match first {
                0x80 => Len::Len(u32::from_be_bytes(self.array()?) as u64),
                0x81 => Len::Len(u64::from_be_bytes(self.array()?)),
                _ => return Err(RdbError::Corrupt("unknown length encoding")),
            },
            _ => Len::Encoded(first & 0x3f),
        })
    }

    fn len(&mut self) -> R<u64> {
        match self.raw_len()? {
            Len::Len(n) => Ok(n),
            Len::Encoded(_) => Err(RdbError::Corrupt("expected a length")),
        }
    }

    /// A length used to pre-size a collection: capped so a corrupt file
    /// can't make us allocate absurd amounts up front.
    fn count(&mut self) -> R<usize> {
        let n = self.len()?;
        usize::try_from(n).map_err(|_| RdbError::Corrupt("length too large"))
    }

    fn string(&mut self) -> R<Vec<u8>> {
        match self.raw_len()? {
            Len::Len(n) => {
                let n = usize::try_from(n).map_err(|_| RdbError::Corrupt("length too large"))?;
                Ok(self.take(n)?.to_vec())
            }
            Len::Encoded(0) => Ok((self.u8()? as i8).to_string().into_bytes()),
            Len::Encoded(1) => Ok(i16::from_le_bytes(self.array()?).to_string().into_bytes()),
            Len::Encoded(2) => Ok(i32::from_le_bytes(self.array()?).to_string().into_bytes()),
            Len::Encoded(3) => {
                let compressed_len = self.count()?;
                let len = self.count()?;
                let data = self.take(compressed_len)?;
                lzf::decompress(data, len).ok_or(RdbError::Corrupt("bad LZF data"))
            }
            Len::Encoded(_) => Err(RdbError::Corrupt("unknown string encoding")),
        }
    }

    /// Score in the legacy text format of `TYPE_ZSET`.
    fn old_double(&mut self) -> R<f64> {
        match self.u8()? {
            253 => Err(RdbError::Corrupt("NaN score")),
            254 => Ok(f64::INFINITY),
            255 => Ok(f64::NEG_INFINITY),
            n => parse_score(self.take(n as usize)?),
        }
    }

    fn value(&mut self, kind: u8) -> R<Value> {
        Ok(match kind {
            TYPE_STRING => Value::Str(self.string()?),
            TYPE_LIST => {
                let n = self.count()?;
                let mut list = VecDeque::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    list.push_back(self.string()?);
                }
                Value::List(Box::new(list))
            }
            TYPE_SET => {
                let n = self.count()?;
                let mut members = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    members.push(self.string()?);
                }
                Value::Set(Members::from_members(members))
            }
            TYPE_ZSET | TYPE_ZSET_2 => {
                let n = self.count()?;
                let mut z = ZSet::default();
                for _ in 0..n {
                    let member = self.string()?;
                    let score = if kind == TYPE_ZSET_2 {
                        f64::from_le_bytes(self.array()?)
                    } else {
                        self.old_double()?
                    };
                    if score.is_nan() {
                        return Err(RdbError::Corrupt("NaN score"));
                    }
                    z.insert(member, score);
                }
                Value::ZSet(z)
            }
            TYPE_HASH => {
                let n = self.count()?;
                let mut pairs = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    let field = self.string()?;
                    pairs.push((field, self.string()?));
                }
                Value::Hash(Dict::from_pairs(pairs))
            }
            TYPE_SET_INTSET => {
                let blob = self.string()?;
                let ints = packed::intset(&blob).ok_or(RdbError::Corrupt("bad intset"))?;
                Value::Set(Members::from_members(
                    ints.into_iter()
                        .map(|n| n.to_string().into_bytes())
                        .collect(),
                ))
            }
            TYPE_LIST_ZIPLIST => Value::List(Box::new(self.packed(packed::ziplist)?.into())),
            TYPE_SET_LISTPACK => Value::Set(Members::from_members(self.packed(packed::listpack)?)),
            TYPE_HASH_ZIPLIST | TYPE_HASH_LISTPACK => {
                let decode = if kind == TYPE_HASH_ZIPLIST {
                    packed::ziplist
                } else {
                    packed::listpack
                };
                Value::Hash(Dict::from_pairs(pairs(self.packed(decode)?)?))
            }
            TYPE_ZSET_ZIPLIST | TYPE_ZSET_LISTPACK => {
                let decode = if kind == TYPE_ZSET_ZIPLIST {
                    packed::ziplist
                } else {
                    packed::listpack
                };
                let mut z = ZSet::default();
                for (member, score) in pairs(self.packed(decode)?)? {
                    z.insert(member, parse_score(&score)?);
                }
                Value::ZSet(z)
            }
            TYPE_LIST_QUICKLIST | TYPE_LIST_QUICKLIST_2 => {
                let nodes = self.count()?;
                let mut list = VecDeque::new();
                for _ in 0..nodes {
                    // Quicklist v2 nodes say whether they are a plain element
                    // (1) or a packed listpack (2).
                    let container = if kind == TYPE_LIST_QUICKLIST_2 {
                        self.len()?
                    } else {
                        2
                    };
                    match container {
                        1 => list.push_back(self.string()?),
                        2 => {
                            let decode = if kind == TYPE_LIST_QUICKLIST {
                                packed::ziplist
                            } else {
                                packed::listpack
                            };
                            list.extend(self.packed(decode)?);
                        }
                        _ => return Err(RdbError::Corrupt("unknown quicklist container")),
                    }
                }
                Value::List(Box::new(list))
            }
            TYPE_STREAM_LISTPACKS
            | TYPE_STREAM_LISTPACKS_2
            | TYPE_STREAM_LISTPACKS_3
            | TYPE_STREAM_LISTPACKS_4 => Value::Stream(Box::new(self.stream(kind)?)),
            other => return Err(RdbError::Unsupported(type_name(other))),
        })
    }

    /// 16 raw bytes: a big-endian stream ID.
    fn stream_id_raw(&mut self) -> R<StreamId> {
        let b: [u8; 16] = self.array()?;
        Ok(stream_id_from(&b).expect("16 bytes"))
    }

    fn ms_time(&mut self) -> R<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn stream(&mut self, kind: u8) -> R<Stream> {
        let mut st = Stream::default();
        let nodes = self.count()?;
        for _ in 0..nodes {
            let key = self.string()?;
            let master = stream_id_from(&key).ok_or(RdbError::Corrupt("bad stream node key"))?;
            let blob = self.string()?;
            let items = packed::listpack(&blob).ok_or(RdbError::Corrupt("bad stream listpack"))?;
            if items.is_empty() {
                return Err(RdbError::Corrupt("empty listpack inside a stream"));
            }
            read_stream_node(&mut st, master, items)?;
        }
        let length = self.len()?;
        if length != st.len() as u64 {
            return Err(RdbError::Corrupt("stream length doesn't match its entries"));
        }
        st.last_id = StreamId::new(self.len()?, self.len()?);
        if kind >= TYPE_STREAM_LISTPACKS_2 {
            let _first = StreamId::new(self.len()?, self.len()?);
            st.max_deleted = StreamId::new(self.len()?, self.len()?);
            st.entries_added = self.len()?;
        } else {
            // 5.x files don't keep these; as the reference server assumes.
            st.entries_added = length;
        }
        if st
            .entries
            .keys()
            .next_back()
            .is_some_and(|&id| id > st.last_id)
        {
            return Err(RdbError::Corrupt("stream entry past the last ID"));
        }
        let groups = self.count()?;
        for _ in 0..groups {
            let name = self.string()?;
            let mut g = Group {
                last_id: StreamId::new(self.len()?, self.len()?),
                ..Group::default()
            };
            g.entries_read = if kind >= TYPE_STREAM_LISTPACKS_2 {
                match self.len()? {
                    u64::MAX => None,
                    n => Some(n),
                }
            } else {
                st.estimate_read(g.last_id)
            };
            let pel = self.count()?;
            for _ in 0..pel {
                let id = self.stream_id_raw()?;
                let delivered_ms = self.ms_time()?.max(0) as u64;
                let deliveries = self.len()?;
                g.pending.insert(
                    id,
                    Pending {
                        consumer: Vec::new(),
                        delivered_ms,
                        deliveries,
                    },
                );
            }
            let consumers = self.count()?;
            for _ in 0..consumers {
                let cname = self.string()?;
                let seen_ms = self.ms_time()?.max(0) as u64;
                let active_ms = if kind >= TYPE_STREAM_LISTPACKS_3 {
                    u64::try_from(self.ms_time()?).ok()
                } else {
                    Some(seen_ms)
                };
                let mut c = Consumer {
                    seen_ms,
                    active_ms,
                    ..Consumer::default()
                };
                let owned = self.count()?;
                for _ in 0..owned {
                    let id = self.stream_id_raw()?;
                    let nack = g.pending.get_mut(&id).ok_or(RdbError::Corrupt(
                        "consumer PEL entry missing from its group",
                    ))?;
                    nack.consumer = cname.clone();
                    c.pending.insert(id);
                }
                g.consumers.insert(cname, c);
            }
            if g.pending.values().any(|p| p.consumer.is_empty()) {
                return Err(RdbError::Corrupt("group PEL entry without a consumer"));
            }
            st.groups.insert(name, g);
        }
        if kind >= TYPE_STREAM_LISTPACKS_4 {
            // IDMP (XADD IDMP/IDMPAUTO, Redis 8.6): duration, max entries,
            // the producers with their (IID, ID) pairs, two counters.
            // NameoKV has no IDMP; the state is read and dropped.
            let _duration = self.len()?;
            let _max_entries = self.len()?;
            for _ in 0..self.count()? {
                let _pid = self.string()?;
                for _ in 0..self.count()? {
                    let _iid = self.string()?;
                    let _id = StreamId::new(self.len()?, self.len()?);
                }
            }
            let _iids_added = self.len()?;
            let _iids_duplicates = self.len()?;
        }
        Ok(st)
    }

    /// Reads a string holding a packed encoding and decodes it to byte items.
    fn packed(&mut self, decode: fn(&[u8]) -> Option<Vec<Item>>) -> R<Vec<Vec<u8>>> {
        let blob = self.string()?;
        let items = decode(&blob).ok_or(RdbError::Corrupt("bad packed encoding"))?;
        Ok(items.into_iter().map(Item::into_bytes).collect())
    }
}

fn stream_id_from(b: &[u8]) -> Option<StreamId> {
    let b: &[u8; 16] = b.try_into().ok()?;
    Some(StreamId::new(
        u64::from_be_bytes(b[..8].try_into().ok()?),
        u64::from_be_bytes(b[8..].try_into().ok()?),
    ))
}

fn item_int(item: &Item) -> R<i64> {
    match item {
        Item::Int(n) => Ok(*n),
        Item::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(RdbError::Corrupt(
                "expected an integer in a stream listpack",
            )),
    }
}

/// Reads the entries of one listpack node (see `encode::stream_node`),
/// skipping the ones marked deleted.
fn read_stream_node(st: &mut Stream, master: StreamId, items: Vec<Item>) -> R<()> {
    const DELETED: i64 = 1;
    const SAME_FIELDS: i64 = 2;
    let bad = || RdbError::Corrupt("bad stream node");
    let mut it = items.into_iter();
    let mut next = || it.next().ok_or_else(bad);
    let live = item_int(&next()?)?;
    let deleted = item_int(&next()?)?;
    let nfields = usize::try_from(item_int(&next()?)?).map_err(|_| bad())?;
    let mut fields = Vec::with_capacity(nfields.min(1024));
    for _ in 0..nfields {
        fields.push(next()?.into_bytes());
    }
    if item_int(&next()?)? != 0 {
        return Err(bad());
    }
    let total = live.checked_add(deleted).ok_or_else(bad)?;
    let mut kept = Vec::new();
    let mut last = master;
    for _ in 0..total {
        let flags = item_int(&next()?)?;
        let ms = master.ms.wrapping_add(item_int(&next()?)? as u64);
        let seq = master.seq.wrapping_add(item_int(&next()?)? as u64);
        let mut pairs = Vec::new();
        if flags & SAME_FIELDS != 0 {
            for f in &fields {
                pairs.push(f.clone());
                pairs.push(next()?.into_bytes());
            }
        } else {
            let n = usize::try_from(item_int(&next()?)?).map_err(|_| bad())?;
            for _ in 0..n * 2 {
                pairs.push(next()?.into_bytes());
            }
        }
        let _lp_count = next()?;
        let id = StreamId::new(ms, seq);
        last = id;
        if flags & DELETED == 0 {
            let previous =
                kept.last()
                    .map(|(id, _)| *id)
                    .or(st.entries.keys().next_back().copied());
            if previous.is_some_and(|p| p >= id) {
                return Err(RdbError::Corrupt("stream entries out of order"));
            }
            kept.push((id, pairs.into_boxed_slice()));
        }
    }
    let deleted = u64::try_from(deleted).map_err(|_| bad())?;
    st.load_node(master, fields.into_boxed_slice(), kept, deleted, last);
    Ok(())
}

fn pairs(items: Vec<Vec<u8>>) -> R<Vec<(Vec<u8>, Vec<u8>)>> {
    if items.len() % 2 != 0 {
        return Err(RdbError::Corrupt(
            "odd number of elements in a pair encoding",
        ));
    }
    let mut out = Vec::with_capacity(items.len() / 2);
    let mut it = items.into_iter();
    while let (Some(a), Some(b)) = (it.next(), it.next()) {
        out.push((a, b));
    }
    Ok(out)
}

fn parse_score(bytes: &[u8]) -> R<f64> {
    let s = std::str::from_utf8(bytes).map_err(|_| RdbError::Corrupt("bad score"))?;
    let v = match s {
        "inf" | "+inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        _ => s.parse().map_err(|_| RdbError::Corrupt("bad score"))?,
    };
    if v.is_nan() {
        return Err(RdbError::Corrupt("NaN score"));
    }
    Ok(v)
}

fn type_name(kind: u8) -> String {
    let name = match kind {
        6 | 7 => "module values",
        9 => "zipmap hashes (very old RDB)",
        22..=25 => "hashes with field expiration",
        _ => "unknown value type",
    };
    format!("{name} (RDB type {kind})")
}

/// Parses a whole RDB file.
pub fn read(buf: &[u8]) -> Result<(Keyspace, LoadStats), RdbError> {
    read_prefix(buf).map(|(ks, stats, _)| (ks, stats))
}

/// Parses an RDB image at the start of `buf` and also returns how many
/// bytes it used (an AOF file may continue with commands after it).
///
/// Large files load in parallel: this thread decodes (the format can only
/// be read in order) and hands each key to the worker that owns its
/// stripe, so table inserts and allocations, most of the time, run on
/// several cores; the checksum is computed on another thread meanwhile.
pub fn read_prefix(buf: &[u8]) -> Result<(Keyspace, LoadStats, usize), RdbError> {
    let mut r = Reader { buf, pos: 0 };
    if r.take(5)? != b"REDIS" {
        return Err(RdbError::BadMagic);
    }
    let version = std::str::from_utf8(r.take(4)?)
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .ok_or(RdbError::BadMagic)?;
    if version == 0 || version > MAX_READ_VERSION {
        return Err(RdbError::UnsupportedVersion(version));
    }

    let mut ks = Keyspace::default();
    let mut d = Decoder {
        stats: LoadStats {
            version,
            ..LoadStats::default()
        },
        now_unix: unix_now(),
        db: 0,
        expire_ms: None,
    };
    let workers = if buf.len() >= PARALLEL_FROM {
        std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .clamp(1, MAX_WORKERS)
    } else {
        0
    };
    // A plain RDB file ends with its checksum: compute it meanwhile, over
    // what the body will be if the file is whole, on CRC_THREADS threads
    // (one alone takes about as long as the whole load). The check below
    // falls back to computing it here when the body ends elsewhere.
    let guessed_end = buf.len().saturating_sub(8);
    std::thread::scope(|s| {
        let crc = (workers > 0 && version >= 5)
            .then(|| s.spawn(|| crc64::update_parallel(&buf[..guessed_end], CRC_THREADS)));
        loop {
            // Inserting into databases that don't exist yet means adding
            // them, which needs the keyspace to itself: the workers stop
            // for that (rare: a database past the configured count).
            let grow = if workers == 0 {
                d.run(&mut r, ks.databases(), |db, key, entry| {
                    ks.db(db).set(key, entry);
                })?
            } else {
                d.run_parallel(&mut r, &ks, workers)?
            };
            match grow {
                Some(db) => {
                    ks.db_growing(db);
                }
                None => break,
            }
        }

        // Version 5+ ends with a CRC64 of everything before it (0 = disabled).
        if version >= 5 {
            let body_end = r.pos;
            let expected = u64::from_le_bytes(r.array()?);
            let actual = match crc.map(|h| h.join().expect("checksum thread")) {
                Some(crc) if body_end == guessed_end => crc,
                _ => crc64::update(0, &buf[..body_end]),
            };
            if expected != 0 && expected != actual {
                return Err(RdbError::BadChecksum { expected, actual });
            }
        }
        Ok(())
    })?;
    Ok((ks, d.stats, r.pos))
}

/// Files from this size load with worker threads; smaller ones (tests,
/// `DEBUG RELOAD` of a small keyspace) aren't worth starting them.
const PARALLEL_FROM: usize = 4 << 20;
/// Workers for a parallel load: past this, the decoding thread is the limit.
const MAX_WORKERS: usize = 8;
/// Threads checksumming a file while it loads.
const CRC_THREADS: usize = 4;
/// Keys handed to a worker at a time.
const BATCH: usize = 256;

type Batch = Vec<(usize, Vec<u8>, Entry)>;

/// The state of the main loop of [`read_prefix`], kept across its pauses.
struct Decoder {
    stats: LoadStats,
    now_unix: Duration,
    /// Database the next keys go to.
    db: u64,
    /// TTL of the next key.
    expire_ms: Option<u64>,
}

impl Decoder {
    /// Reads opcodes and keys, giving each key to load to `insert`, until
    /// the end (`None`) or until a key would go to a database at or past
    /// `databases` (`Some(that database)`; the caller adds it and calls
    /// again).
    fn run(
        &mut self,
        r: &mut Reader<'_>,
        databases: usize,
        mut insert: impl FnMut(usize, Vec<u8>, Entry),
    ) -> R<Option<usize>> {
        loop {
            let op = r.u8()?;
            match op {
                OP_EOF => return Ok(None),
                OP_SELECTDB => {
                    self.db = r.len()?;
                    if self.db >= MAX_DATABASES as u64 {
                        return Err(RdbError::Corrupt("database number out of range"));
                    }
                }
                OP_RESIZEDB => {
                    r.len()?;
                    r.len()?;
                }
                OP_EXPIRETIME_MS => self.expire_ms = Some(u64::from_le_bytes(r.array()?)),
                OP_EXPIRETIME => {
                    self.expire_ms = Some(u32::from_le_bytes(r.array()?) as u64 * 1000);
                }
                OP_AUX => {
                    r.string()?;
                    r.string()?;
                }
                OP_FREQ => {
                    r.u8()?;
                }
                OP_IDLE => {
                    r.len()?;
                }
                OP_SLOT_INFO => {
                    for _ in 0..3 {
                        r.len()?;
                    }
                }
                OP_MODULE_AUX => return Err(RdbError::Unsupported("module data".into())),
                OP_FUNCTION2 | OP_FUNCTION_PRE_GA => {
                    return Err(RdbError::Unsupported("server-side functions".into()));
                }
                kind => {
                    let db = self.db as usize;
                    if db >= databases {
                        // Read the key again once the database exists.
                        r.pos -= 1;
                        return Ok(Some(db));
                    }
                    let key = r.string()?;
                    let value = r.value(kind)?;
                    let expires = self.expire_ms.take().map(Duration::from_millis);
                    if expires.is_some_and(|at| at <= self.now_unix) {
                        self.stats.expired += 1;
                    } else if !value.is_empty_collection() {
                        let at = expires.map(instant_from_unix);
                        insert(db, key, Entry::with_expiry(value, at));
                        self.stats.keys += 1;
                        self.stats.max_db = self.stats.max_db.max(db);
                    }
                }
            }
        }
    }

    /// [`Decoder::run`] with `workers` threads inserting into `ks`, each
    /// into its own share of the stripes (so they never wait for each
    /// other's locks).
    fn run_parallel(
        &mut self,
        r: &mut Reader<'_>,
        ks: &Keyspace,
        workers: usize,
    ) -> R<Option<usize>> {
        use crate::db::{Keys, StripeMask, stripe_of};
        std::thread::scope(|s| {
            let mut senders = Vec::with_capacity(workers);
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                // Bounded: decoding can't run far ahead of the inserts and
                // hold the file's contents twice.
                let (tx, rx) = std::sync::mpsc::sync_channel::<Batch>(64);
                senders.push(tx);
                handles.push(s.spawn(move || {
                    for batch in rx {
                        for (db, key, entry) in batch {
                            let store = ks.store(db);
                            let mut view = store.lock_stripes(StripeMask::of(stripe_of(&key)));
                            view.set(key, entry);
                        }
                    }
                }));
            }
            let mut batches: Vec<Batch> = (0..workers).map(|_| Vec::with_capacity(BATCH)).collect();
            let result = self.run(r, ks.databases(), |db, key, entry| {
                let w = stripe_of(&key) % workers;
                batches[w].push((db, key, entry));
                if batches[w].len() == BATCH {
                    let full = std::mem::replace(&mut batches[w], Vec::with_capacity(BATCH));
                    // A worker only stops by panicking: that surfaces at join.
                    let _ = senders[w].send(full);
                }
            });
            for (tx, batch) in senders.iter().zip(batches) {
                if !batch.is_empty() {
                    let _ = tx.send(batch);
                }
            }
            drop(senders);
            for h in handles {
                if let Err(panic) = h.join() {
                    std::panic::resume_unwind(panic);
                }
            }
            result
        })
    }
}

/// Why a `RESTORE` payload was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum RestoreError {
    /// Too short, from a newer RDB version, or the checksum doesn't match.
    VersionOrChecksum,
    /// The checksum is right but the value doesn't decode.
    BadData,
}

/// Decodes a `DUMP` payload (from NameoKV or another server).
pub fn restore(payload: &[u8]) -> Result<Value, RestoreError> {
    let len = payload.len();
    if len < 10 {
        return Err(RestoreError::VersionOrChecksum);
    }
    let version = u16::from_le_bytes([payload[len - 10], payload[len - 9]]);
    let crc = u64::from_le_bytes(payload[len - 8..].try_into().expect("8 bytes"));
    if version as u32 > MAX_READ_VERSION || crc64::update(0, &payload[..len - 8]) != crc {
        return Err(RestoreError::VersionOrChecksum);
    }
    let mut r = Reader {
        buf: &payload[..len - 10],
        pos: 0,
    };
    let kind = r.u8().map_err(|_| RestoreError::BadData)?;
    r.value(kind).map_err(|_| RestoreError::BadData)
}
