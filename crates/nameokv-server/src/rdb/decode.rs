use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use super::packed::{self, Item};
use super::*;
use crate::clock::{instant_from_unix, unix_now};
use crate::db::{Entry, Keyspace, Value};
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
    /// Hash fields and set members whose own TTL had already passed; they
    /// are not loaded.
    pub expired_fields: usize,
}

/// A length field: either a length or a special string encoding.
enum Len {
    Len(u64),
    Encoded(u8),
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
    family: Family,
    /// RDB 14 and 15: listpacks may hold Redis 8.8's short back-lengths.
    compact_backlen: bool,
    /// Decoding a `DUMP` payload (which has no template records).
    dump: bool,
    /// Unix time in ms: hash fields and set members with a TTL at or
    /// before it are dropped.
    now_ms: u64,
    /// Hash templates of the file (`OP_HASH_TEMPLATE`), by their saved ID.
    templates: HashMap<u64, Vec<Vec<u8>>>,
    expired_fields: usize,
}

/// Which compact encoding a string holds.
#[derive(Clone, Copy)]
enum Packed {
    Ziplist,
    Listpack,
}

type R<T> = Result<T, RdbError>;

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8], version: u32, family: Family, dump: bool) -> Self {
        Reader {
            buf,
            pos: 0,
            family,
            compact_backlen: family == Family::Redis && (14..=15).contains(&version),
            dump,
            now_ms: unix_now().as_millis() as u64,
            templates: HashMap::new(),
            expired_fields: 0,
        }
    }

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
        if self.family == Family::Valkey && kind > TYPE_STREAM_LISTPACKS_3 {
            return self.valkey_value(kind);
        }
        Ok(match kind {
            TYPE_STRING => Value::Str(self.string()?.into()),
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
            TYPE_LIST_ZIPLIST => Value::List(Box::new(self.packed(Packed::Ziplist)?.into())),
            TYPE_SET_LISTPACK => Value::Set(Members::from_members(self.packed(Packed::Listpack)?)),
            TYPE_HASH_ZIPLIST | TYPE_HASH_LISTPACK => {
                let decode = if kind == TYPE_HASH_ZIPLIST {
                    Packed::Ziplist
                } else {
                    Packed::Listpack
                };
                Value::Hash(Dict::from_pairs(pairs(self.packed(decode)?)?))
            }
            TYPE_ZSET_ZIPLIST | TYPE_ZSET_LISTPACK => {
                let decode = if kind == TYPE_ZSET_ZIPLIST {
                    Packed::Ziplist
                } else {
                    Packed::Listpack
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
                                Packed::Ziplist
                            } else {
                                Packed::Listpack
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
            | TYPE_STREAM_LISTPACKS_4
            | TYPE_STREAM_LISTPACKS_5 => Value::Stream(Box::new(self.stream(kind)?)),
            TYPE_HASH_METADATA_PRE_GA | TYPE_HASH_METADATA => {
                // [min TTL] count, then (TTL, field, value) each: the TTL is
                // absolute in the pre-GA form, else 0 for none or
                // 1 + its distance from the minimum.
                let min = if kind == TYPE_HASH_METADATA {
                    self.ms_time()? as u64
                } else {
                    0
                };
                let n = self.count()?;
                let mut pairs = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    let ttl = self.len()?;
                    let field = self.string()?;
                    let value = self.string()?;
                    let at = match ttl {
                        0 => None,
                        t if kind == TYPE_HASH_METADATA => Some(
                            (t - 1)
                                .checked_add(min)
                                .ok_or(RdbError::Corrupt("hash field TTL out of range"))?,
                        ),
                        t => Some(t),
                    };
                    if self.live_field(at)? {
                        pairs.push((field, value, at));
                    }
                }
                Value::Hash(Dict::from_triples(pairs))
            }
            TYPE_HASH_LISTPACK_EX_PRE_GA | TYPE_HASH_LISTPACK_EX => {
                // [min TTL] a listpack of (field, value, absolute TTL or 0).
                if kind == TYPE_HASH_LISTPACK_EX {
                    self.ms_time()?;
                }
                let items = self.packed_items(Packed::Listpack)?;
                if items.len() % 3 != 0 {
                    return Err(RdbError::Corrupt("hash listpack with TTLs not in triples"));
                }
                let mut pairs = Vec::with_capacity(items.len() / 3);
                let mut it = items.into_iter();
                while let (Some(f), Some(v), Some(t)) = (it.next(), it.next(), it.next()) {
                    let at = ttl_item(&t)?;
                    if self.live_field(at)? {
                        pairs.push((f.into_bytes(), v.into_bytes(), at));
                    }
                }
                Value::Hash(Dict::from_triples(pairs))
            }
            TYPE_SET_LISTPACK_EX => {
                // Min TTL, then a listpack of (member, absolute TTL or 0).
                self.ms_time()?;
                let items = self.packed_items(Packed::Listpack)?;
                if items.len() % 2 != 0 {
                    return Err(RdbError::Corrupt("set listpack with TTLs not in pairs"));
                }
                let mut members = Vec::with_capacity(items.len() / 2);
                let mut it = items.into_iter();
                while let (Some(m), Some(t)) = (it.next(), it.next()) {
                    if self.keep(ttl_item(&t)?, SET_MEMBER_TTL)? {
                        members.push(m.into_bytes());
                    }
                }
                Value::Set(Members::from_members(members))
            }
            TYPE_SET_METADATA => {
                // Min TTL, count, then (0 or 1 + distance from the min, member).
                let min = self.ms_time()? as u64;
                let n = self.count()?;
                let mut members = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    let at = match self.len()? {
                        0 => None,
                        t => Some(
                            (t - 1)
                                .checked_add(min)
                                .ok_or(RdbError::Corrupt("set member TTL out of range"))?,
                        ),
                    };
                    let member = self.string()?;
                    if self.keep(at, SET_MEMBER_TTL)? {
                        members.push(member);
                    }
                }
                Value::Set(Members::from_members(members))
            }
            TYPE_HASH_TMPL_LP | TYPE_HASH_TMPL_LP_REF => {
                // A listpack: the template ID, then one value per field.
                let fields = if kind == TYPE_HASH_TMPL_LP {
                    Some(self.template_fields()?)
                } else {
                    None
                };
                let mut values = self.packed_items(Packed::Listpack)?.into_iter();
                let id = item_int(
                    &values
                        .next()
                        .ok_or(RdbError::Corrupt("empty template hash"))?,
                )?;
                let fields = match fields {
                    Some(f) => f,
                    None => self.template(u64::try_from(id).ok())?,
                };
                let values: Vec<_> = values.map(Item::into_bytes).collect();
                template_hash(fields, values)?
            }
            TYPE_HASH_TMPL_ARRAY | TYPE_HASH_TMPL_ARRAY_REF => {
                // The fields (or a template ID), then one value per field.
                let fields = if kind == TYPE_HASH_TMPL_ARRAY {
                    self.template_fields()?
                } else {
                    let id = self.len()?;
                    self.template(Some(id))?
                };
                let mut values = Vec::with_capacity(fields.len());
                for _ in 0..fields.len() {
                    values.push(self.string()?);
                }
                template_hash(fields, values)?
            }
            TYPE_MODULE_2 => {
                let id = self.len()?;
                return Err(RdbError::Unsupported(format!(
                    "values of module {} (RDB type {kind})",
                    module_name(id)
                )));
            }
            other => return Err(RdbError::Unsupported(type_name(other, self.family))),
        })
    }

    /// Valkey's value types past 21 (RDB 80 on).
    fn valkey_value(&mut self, kind: u8) -> R<Value> {
        match kind {
            VALKEY_TYPE_HASH_2 => {
                // Count, then (field, value, expiry in ms or -1).
                let n = self.count()?;
                let mut pairs = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    let field = self.string()?;
                    let value = self.string()?;
                    let at = match self.ms_time()? {
                        -1 => None,
                        t => Some(
                            u64::try_from(t)
                                .map_err(|_| RdbError::Corrupt("hash field TTL out of range"))?,
                        ),
                    };
                    if self.live_field(at)? {
                        pairs.push((field, value, at));
                    }
                }
                Ok(Value::Hash(Dict::from_triples(pairs)))
            }
            other => Err(RdbError::Unsupported(type_name(other, self.family))),
        }
    }

    /// Whether to load a hash field whose own deadline is `at` (unix ms):
    /// not one already past, as the reference server expires it at once.
    /// A deadline past the reference server's limit (2^48 - 1 ms) makes
    /// the file corrupt, as there.
    fn live_field(&mut self, at: Option<u64>) -> R<bool> {
        match at {
            Some(at) if at > FIELD_EXPIRY_MAX_MS => {
                Err(RdbError::Corrupt("hash field TTL out of range"))
            }
            Some(at) if at <= self.now_ms => {
                self.expired_fields += 1;
                Ok(false)
            }
            _ => Ok(true),
        }
    }

    fn keep(&mut self, at: Option<u64>, what: &str) -> R<bool> {
        match at {
            None => Ok(true),
            Some(at) if at <= self.now_ms => {
                self.expired_fields += 1;
                Ok(false)
            }
            Some(_) => Err(RdbError::Unsupported(what.to_string())),
        }
    }

    /// The field names of a self-contained template hash (`DUMP`): a format
    /// byte, then a listpack of them (0) or a count and strings (1).
    fn template_fields(&mut self) -> R<Vec<Vec<u8>>> {
        let fields = match self.len()? {
            0 => self.packed(Packed::Listpack)?,
            1 => {
                let n = self.count()?;
                let mut fields = Vec::with_capacity(n.min(1 << 16));
                for _ in 0..n {
                    fields.push(self.string()?);
                }
                fields
            }
            _ => return Err(RdbError::Corrupt("unknown template field format")),
        };
        if fields.is_empty() {
            return Err(RdbError::Corrupt("template with no fields"));
        }
        Ok(fields)
    }

    /// The fields of template `id` of this file.
    fn template(&self, id: Option<u64>) -> R<Vec<Vec<u8>>> {
        if self.dump {
            return Err(RdbError::Corrupt("template reference in a DUMP payload"));
        }
        id.and_then(|id| self.templates.get(&id))
            .cloned()
            .ok_or(RdbError::Corrupt("hash refers to an unknown template"))
    }

    /// An `OP_HASH_TEMPLATE` record: ID, count, the field names.
    fn template_record(&mut self) -> R<()> {
        let id = self.len()?;
        let n = self.count()?;
        if n == 0 {
            return Err(RdbError::Corrupt("template with no fields"));
        }
        let mut fields = Vec::with_capacity(n.min(1 << 16));
        for _ in 0..n {
            fields.push(self.string()?);
        }
        if self.templates.insert(id, fields).is_some() {
            return Err(RdbError::Corrupt("duplicate template ID"));
        }
        Ok(())
    }

    /// A value written with the module API's typed opcodes, through its
    /// end marker.
    fn skip_module_value(&mut self) -> R<()> {
        loop {
            match self.len()? {
                0 => return Ok(()),
                1 | 2 => {
                    self.len()?;
                }
                3 => {
                    self.take(4)?;
                }
                4 => {
                    self.take(8)?;
                }
                5 => {
                    self.string()?;
                }
                _ => return Err(RdbError::Corrupt("unknown module opcode")),
            }
        }
    }

    /// Module metadata before a key (`OP_KEY_META`, opcode already read):
    /// classes their module marked as safe to ignore are skipped; returns
    /// the name of the first one that isn't.
    fn key_meta(&mut self) -> R<Option<String>> {
        let n = self.len()?;
        let mut blocking = None;
        for _ in 0..n {
            let spec = u32::from_le_bytes(self.array()?);
            self.skip_module_value()?;
            if spec & 1 == 0 && blocking.is_none() {
                blocking = Some(meta_class_name(spec));
            }
        }
        Ok(blocking)
    }

    /// Global data of a module (`OP_MODULE_AUX`, opcode already read):
    /// skipped when the module saved nothing, refused otherwise.
    fn module_aux(&mut self) -> R<()> {
        let id = self.len()?;
        if self.len()? != 2 {
            return Err(RdbError::Corrupt("bad module aux header"));
        }
        let _when = self.len()?;
        let start = self.pos;
        if self.len()? == 0 {
            return Ok(());
        }
        self.pos = start;
        Err(RdbError::Unsupported(format!(
            "global data of module {}",
            module_name(id)
        )))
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
            let items = self
                .decode_packed(&blob, Packed::Listpack)
                .ok_or(RdbError::Corrupt("bad stream listpack"))?;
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
            // Counted rather than told by an empty `consumer`: that is a name
            // a client may use.
            let mut owned_total = 0;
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
                owned_total += c.pending.len();
                if g.consumers.insert(cname, c).is_some() {
                    return Err(RdbError::Corrupt("duplicate stream consumer"));
                }
            }
            if kind >= TYPE_STREAM_LISTPACKS_5 {
                // Redis 8.8 XNACK: PEL entries given back, owned by no
                // consumer. NameoKV's groups can't hold those.
                let nacked = self.count()?;
                if nacked > 0 {
                    return Err(RdbError::Unsupported(
                        "stream group entries released with XNACK (Redis 8.8+)".into(),
                    ));
                }
            }
            let held = |(id, p): (&StreamId, &Pending)| {
                g.consumers
                    .get(&p.consumer)
                    .is_some_and(|c| c.pending.contains(id))
            };
            if owned_total != g.pending.len() || !g.pending.iter().all(held) {
                return Err(RdbError::Corrupt(
                    "group PEL entry without a consumer, or with two",
                ));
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
    fn packed(&mut self, kind: Packed) -> R<Vec<Vec<u8>>> {
        Ok(self
            .packed_items(kind)?
            .into_iter()
            .map(Item::into_bytes)
            .collect())
    }

    fn packed_items(&mut self, kind: Packed) -> R<Vec<Item>> {
        let blob = self.string()?;
        self.decode_packed(&blob, kind)
            .ok_or(RdbError::Corrupt("bad packed encoding"))
    }

    fn decode_packed(&self, blob: &[u8], kind: Packed) -> Option<Vec<Item>> {
        match kind {
            Packed::Ziplist => packed::ziplist(blob),
            Packed::Listpack => packed::listpack_with(blob, self.compact_backlen),
        }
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

/// The latest field deadline the reference server accepts (`EB_EXPIRE_TIME_MAX`).
const FIELD_EXPIRY_MAX_MS: u64 = (1 << 48) - 1;

const SET_MEMBER_TTL: &str = "set members with their own TTL";

/// A field or member TTL in a listpack: 0 for none.
fn ttl_item(item: &Item) -> R<Option<u64>> {
    match u64::try_from(item_int(item)?) {
        Ok(0) => Ok(None),
        Ok(t) => Ok(Some(t)),
        Err(_) => Err(RdbError::Corrupt("negative TTL in a listpack")),
    }
}

/// A template hash's fields with their values, one each.
fn template_hash(fields: Vec<Vec<u8>>, values: Vec<Vec<u8>>) -> R<Value> {
    if fields.len() != values.len() {
        return Err(RdbError::Corrupt(
            "template hash values don't match its fields",
        ));
    }
    Ok(Value::Hash(Dict::from_pairs(
        fields.into_iter().zip(values).collect(),
    )))
}

/// The characters of module type names and metadata class names, 6 bits
/// each (`ModuleTypeNameCharSet`, `keyMetaCharSet`: the last two differ).
pub(super) const MODULE_CHARS: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const META_CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-";

/// The 9-character type name in a module ID (its top 54 bits; the low 10
/// are the encoding version), e.g. `ReJSON-RL`.
pub(super) fn module_name(id: u64) -> String {
    (0..9)
        .rev()
        .map(|i| MODULE_CHARS[((id >> (10 + 6 * i)) & 63) as usize] as char)
        .collect()
}

/// `META-xxxx`: the class in a key metadata spec (3 bits of flags, 5 of
/// version, then 4 characters).
pub(super) fn meta_class_name(spec: u32) -> String {
    let name: String = (0..4)
        .rev()
        .map(|i| META_CHARS[((spec >> (8 + 6 * i)) & 63) as usize] as char)
        .collect();
    format!("META-{name}")
}

/// A key for an error message: quoted, escaped, cut at 100 bytes.
fn show_key(key: &[u8]) -> String {
    let cut = &key[..key.len().min(100)];
    let mut s = format!("{:?}", String::from_utf8_lossy(cut));
    if cut.len() < key.len() {
        s.push_str("...");
    }
    s
}

fn type_name(kind: u8, family: Family) -> String {
    let name = match (family, kind) {
        (_, TYPE_MODULE_PRE_GA | TYPE_MODULE_2) => "module values",
        (_, 9) => "zipmap hashes (very old RDB)",
        (Family::Redis, TYPE_ARRAY) => "arrays (Redis 8.8+)",
        (Family::Redis, TYPE_BITMAP) => "roaring bitmaps (Redis 8.12+)",
        (Family::Redis, TYPE_GCRA) => "GCRA rate limiters",
        (Family::Valkey, VALKEY_TYPE_PATH_HASH) => "path hashes (Valkey 9.2+)",
        _ => "unknown value type",
    };
    format!("{name} (RDB type {kind})")
}

/// Parses a whole RDB file into a keyspace of `databases` databases.
pub fn read(buf: &[u8], databases: usize) -> Result<(Keyspace, LoadStats), RdbError> {
    read_prefix(buf, databases).map(|(ks, stats, _)| (ks, stats))
}

/// Parses an RDB image at the start of `buf` and also returns how many
/// bytes it used (an AOF file may continue with commands after it). A key
/// in a database past the last one is an error: databases are never added
/// for it, since each costs some 50 KB and the number is the file's word.
///
/// Large files load in parallel: this thread decodes (the format can only
/// be read in order) and hands each key to the worker that owns its
/// stripe, so table inserts and allocations, most of the time, run on
/// several cores; the checksum is computed on another thread meanwhile.
pub fn read_prefix(buf: &[u8], databases: usize) -> Result<(Keyspace, LoadStats, usize), RdbError> {
    let (family, version) = header(buf)?;
    let mut r = Reader::new(buf, version, family, false);
    r.pos = 9; // REDISnnnn, VALKEYnnn

    let mut ks = Keyspace::new(databases);
    let mut d = Decoder {
        stats: LoadStats {
            version,
            ..LoadStats::default()
        },
        now_unix: unix_now(),
        db: 0,
        expire_ms: None,
        key_meta: None,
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
        if workers == 0 {
            d.run(&mut r, ks.databases(), |db, key, entry| {
                ks.db(db).set(key, entry);
            })?;
        } else {
            d.run_parallel(&mut r, &ks, workers)?;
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
    d.stats.expired_fields = r.expired_fields;
    Ok((ks, d.stats, r.pos))
}

/// The magic: `REDIS` and 4 digits, or `VALKEY` and 3.
fn header(buf: &[u8]) -> R<(Family, u32)> {
    let (family, digits) = if let Some(rest) = buf.strip_prefix(b"REDIS") {
        (Family::Redis, rest.get(..4))
    } else if let Some(rest) = buf.strip_prefix(b"VALKEY") {
        (Family::Valkey, rest.get(..3))
    } else if buf.starts_with(b"VCS") {
        return Err(RdbError::Unsupported(
            "whole-file compression (Valkey 9.2 `rdbcompression lz4` or `zstd`); \
             save it with `rdbcompression yes` instead"
                .into(),
        ));
    } else if buf.len() < 9 {
        return Err(RdbError::Truncated);
    } else {
        return Err(RdbError::BadMagic);
    };
    let version = std::str::from_utf8(digits.ok_or(RdbError::Truncated)?)
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .ok_or(RdbError::BadMagic)?;
    let known = match family {
        Family::Redis => (1..=MAX_READ_VERSION).contains(&version),
        Family::Valkey => VALKEY_READ_VERSIONS.contains(&version),
    };
    if !known {
        return Err(RdbError::UnsupportedVersion(version));
    }
    Ok((family, version))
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

/// The state of the main loop of [`read_prefix`].
struct Decoder {
    stats: LoadStats,
    now_unix: Duration,
    /// Database the next keys go to.
    db: u64,
    /// TTL of the next key.
    expire_ms: Option<u64>,
    /// Module metadata of the next key that can't be dropped (its class).
    key_meta: Option<String>,
}

impl Decoder {
    /// Reads opcodes and keys, giving each key to load to `insert`, until
    /// the end. A live key in a database at or past `databases` is an error.
    fn run(
        &mut self,
        r: &mut Reader<'_>,
        databases: usize,
        mut insert: impl FnMut(usize, Vec<u8>, Entry),
    ) -> R<()> {
        let redis = r.family == Family::Redis;
        loop {
            let op = r.u8()?;
            match op {
                OP_EOF => return Ok(()),
                OP_KEY_NOEVICT if redis => {}
                OP_HASH_TEMPLATE if redis => r.template_record()?,
                OP_KEY_META if redis => self.key_meta = r.key_meta()?,
                OP_VALKEY_SLOT_IMPORT if !redis => {
                    r.string()?;
                    for _ in 0..r.count()? {
                        r.len()?;
                        r.len()?;
                    }
                }
                OP_VALKEY_UPDATE if !redis => {
                    return Err(RdbError::Unsupported(
                        "inline replication commands (Valkey forkless sync)".into(),
                    ));
                }
                OP_SELECTDB => self.db = r.len()?,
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
                OP_MODULE_AUX => r.module_aux()?,
                OP_FUNCTION2 | OP_FUNCTION_PRE_GA => {
                    return Err(RdbError::Unsupported("server-side functions".into()));
                }
                kind => {
                    let key = r.string()?;
                    if let Some(class) = self.key_meta.take() {
                        return Err(RdbError::Unsupported(format!(
                            "module metadata {class} in key {}",
                            show_key(&key)
                        )));
                    }
                    let value = r.value(kind).map_err(|e| match e {
                        RdbError::Unsupported(what) => {
                            RdbError::Unsupported(format!("{what} in key {}", show_key(&key)))
                        }
                        e => e,
                    })?;
                    let expires = self.expire_ms.take().map(Duration::from_millis);
                    if expires.is_some_and(|at| at <= self.now_unix) {
                        self.stats.expired += 1;
                    } else if !value.is_empty_collection() {
                        let db = usize::try_from(self.db)
                            .ok()
                            .filter(|&db| db < databases)
                            .ok_or(RdbError::NoDatabase {
                                db: self.db,
                                databases,
                            })?;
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
    fn run_parallel(&mut self, r: &mut Reader<'_>, ks: &Keyspace, workers: usize) -> R<()> {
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
    /// A value NameoKV can't hold yet (what it is).
    Unsupported(String),
}

/// Decodes a `DUMP` payload (from NameoKV or another server).
pub fn restore(payload: &[u8]) -> Result<Value, RestoreError> {
    let len = payload.len();
    if len < 10 {
        return Err(RestoreError::VersionOrChecksum);
    }
    let version = u16::from_le_bytes([payload[len - 10], payload[len - 9]]) as u32;
    let crc = u64::from_le_bytes(payload[len - 8..].try_into().expect("8 bytes"));
    // Version 80 on is Valkey's (9.0+); Redis's go up to 17 so far.
    let family = Family::of_version(version);
    let known = match family {
        Family::Redis => version <= MAX_READ_VERSION,
        Family::Valkey => VALKEY_READ_VERSIONS.contains(&version),
    };
    // A zero checksum: Redis 8 with checksums off; it doesn't check those.
    if !known || (crc != 0 && crc64::update(0, &payload[..len - 8]) != crc) {
        return Err(RestoreError::VersionOrChecksum);
    }
    let mut r = Reader::new(&payload[..len - 10], version, family, true);
    let fail = |e: RdbError| match e {
        RdbError::Unsupported(what) => RestoreError::Unsupported(what),
        _ => RestoreError::BadData,
    };
    let mut kind = r.u8().map_err(fail)?;
    if family == Family::Redis && kind == OP_KEY_META {
        if let Some(class) = r.key_meta().map_err(fail)? {
            return Err(RestoreError::Unsupported(format!(
                "module metadata {class}"
            )));
        }
        kind = r.u8().map_err(fail)?;
    }
    r.value(kind).map_err(fail)
}
