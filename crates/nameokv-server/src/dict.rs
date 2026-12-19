//! Hash values. Small hashes are packed into one buffer, as the reference
//! server's listpack; a hash that outgrows the limits
//! (`hash-max-listpack-entries` / `hash-max-listpack-value`) becomes a
//! [`Table`] and never goes back.
//!
//! The packed buffer is `<count: u32 LE>` then, per field, `<varint len>
//! field <varint len> value`; an empty hash is an empty buffer (no
//! allocation). Lookups compare fields in order. A hash some of whose
//! fields have their own expiry (`HEXPIRE`, `HSETEX`) is an
//! [`Expiring`]: one of the two layouts plus the fields' deadlines, as
//! upstream's `listpackex` keeps them beside the listpack.

use std::collections::{BTreeSet, HashMap};

use crate::table::Table;

type Pair = (Vec<u8>, Vec<u8>);

pub(crate) fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

pub(crate) fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

pub(crate) fn get_varint(buf: &[u8], pos: &mut usize) -> usize {
    let mut n = 0usize;
    let mut shift = 0;
    loop {
        let b = buf[*pos];
        *pos += 1;
        n |= ((b & 0x7f) as usize) << shift;
        if b & 0x80 == 0 {
            return n;
        }
        shift += 7;
    }
}

fn entry_len(field: &[u8], value: &[u8]) -> usize {
    varint_len(field.len()) + field.len() + varint_len(value.len()) + value.len()
}

fn put_entry(out: &mut Vec<u8>, field: &[u8], value: &[u8]) {
    put_varint(out, field.len());
    out.extend_from_slice(field);
    put_varint(out, value.len());
    out.extend_from_slice(value);
}

const HEADER: usize = 4;

/// Where one packed field lives: the entry is `start..end`, its value
/// `value..end`.
#[derive(Clone, Copy)]
struct Span {
    start: usize,
    value: usize,
    end: usize,
}

/// A packed hash (see the module docs).
#[derive(Debug, Clone, Default)]
pub struct Packed(Box<[u8]>);

impl Packed {
    fn len(&self) -> usize {
        match self.0.first_chunk::<HEADER>() {
            Some(h) => u32::from_le_bytes(*h) as usize,
            None => 0,
        }
    }

    fn spans(&self) -> Spans<'_> {
        Spans {
            buf: &self.0,
            pos: HEADER.min(self.0.len()),
        }
    }

    fn iter(&self) -> PackedIter<'_> {
        PackedIter {
            spans: self.spans(),
        }
    }

    fn find(&self, field: &[u8]) -> Option<Span> {
        let buf = &self.0;
        let mut pos = HEADER.min(buf.len());
        while pos < buf.len() {
            let start = pos;
            let flen = get_varint(buf, &mut pos);
            let f = &buf[pos..pos + flen];
            pos += flen;
            let vlen = get_varint(buf, &mut pos);
            pos += vlen;
            if f == field {
                return Some(Span {
                    start,
                    value: pos - vlen,
                    end: pos,
                });
            }
        }
        None
    }

    fn get(&self, field: &[u8]) -> Option<&[u8]> {
        self.find(field).map(|s| &self.0[s.value..s.end])
    }

    /// Builds a buffer from fields known to be distinct.
    fn build<'a>(pairs: impl Iterator<Item = (&'a [u8], &'a [u8])> + Clone) -> Packed {
        let (count, bytes) = pairs.clone().fold((0usize, HEADER), |(n, b), (f, v)| {
            (n + 1, b + entry_len(f, v))
        });
        if count == 0 {
            return Packed::default();
        }
        let mut out = Vec::with_capacity(bytes);
        out.extend_from_slice(&(count as u32).to_le_bytes());
        for (f, v) in pairs {
            put_entry(&mut out, f, v);
        }
        Packed(out.into_boxed_slice())
    }

    fn set_count(buf: &mut [u8], n: usize) {
        buf[..HEADER].copy_from_slice(&(n as u32).to_le_bytes());
    }

    /// Replaces `span` with `with` (an encoded entry, or nothing), changing
    /// the count by `delta`.
    fn splice(&mut self, span: Span, with: &[u8], delta: isize) {
        let n = self.len().wrapping_add_signed(delta);
        if n == 0 {
            self.0 = Box::default();
            return;
        }
        let old = std::mem::take(&mut self.0);
        if with.len() == span.end - span.start {
            let mut buf = old;
            buf[span.start..span.end].copy_from_slice(with);
            Packed::set_count(&mut buf, n);
            self.0 = buf;
            return;
        }
        let mut out = Vec::with_capacity(old.len() - (span.end - span.start) + with.len());
        out.extend_from_slice(&old[..span.start]);
        out.extend_from_slice(with);
        out.extend_from_slice(&old[span.end..]);
        Packed::set_count(&mut out, n);
        self.0 = out.into_boxed_slice();
    }

    /// Adds a field that isn't there.
    fn push(&mut self, field: &[u8], value: &[u8]) {
        let n = self.len() + 1;
        let mut buf = std::mem::take(&mut self.0).into_vec();
        if buf.is_empty() {
            buf.extend_from_slice(&[0; HEADER]);
        }
        buf.reserve_exact(entry_len(field, value));
        put_entry(&mut buf, field, value);
        Packed::set_count(&mut buf, n);
        self.0 = buf.into_boxed_slice();
    }

    fn set_value(&mut self, span: Span, field: &[u8], value: &[u8]) {
        let mut entry = Vec::with_capacity(entry_len(field, value));
        put_entry(&mut entry, field, value);
        self.splice(span, &entry, 0);
    }

    fn remove(&mut self, field: &[u8]) -> Option<Vec<u8>> {
        let span = self.find(field)?;
        let value = self.0[span.value..span.end].to_vec();
        self.splice(span, &[], -1);
        Some(value)
    }

    fn to_table(&self) -> Table<Pair> {
        let mut t = Table::default();
        for (f, v) in self.iter() {
            t.push_new((f.to_vec(), v.to_vec()));
        }
        t
    }
}

#[derive(Clone)]
struct Spans<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl Iterator for Spans<'_> {
    /// The field's range and the span.
    type Item = (usize, usize, Span);

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.buf.len() {
            return None;
        }
        let start = self.pos;
        let flen = get_varint(self.buf, &mut self.pos);
        let field = self.pos;
        self.pos += flen;
        let vlen = get_varint(self.buf, &mut self.pos);
        let value = self.pos;
        self.pos += vlen;
        Some((
            field,
            field + flen,
            Span {
                start,
                value,
                end: self.pos,
            },
        ))
    }
}

#[derive(Clone)]
pub struct PackedIter<'a> {
    spans: Spans<'a>,
}

impl<'a> Iterator for PackedIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let buf = self.spans.buf;
        let (f0, f1, s) = self.spans.next()?;
        Some((&buf[f0..f1], &buf[s.value..s.end]))
    }
}

/// A hash field and its value.
pub type FieldRef<'a> = (&'a [u8], &'a [u8]);

/// A hash value: fields to values. 16 bytes, so `Value` holds it without
/// another box.
#[derive(Debug, Clone)]
pub enum Dict {
    Packed(Packed),
    /// A table, or fields with deadlines: one boxed variant, so `Dict`
    /// stays 16 bytes.
    Big(Box<Big>),
}

#[derive(Debug, Clone)]
pub enum Big {
    Table(Table<Pair>),
    /// Fields with their own deadlines. Stays so once made, as upstream's
    /// `listpackex` does, even when no deadline is left.
    Expiring(Expiring),
}

/// What a [`Dict`] is, seen through its box.
enum View<'a> {
    Packed(&'a Packed),
    Table(&'a Table<Pair>),
    Expiring(&'a Expiring),
}

enum ViewMut<'a> {
    Packed(&'a mut Packed),
    Table(&'a mut Table<Pair>),
    Expiring(&'a mut Expiring),
}

impl Dict {
    fn view(&self) -> View<'_> {
        match self {
            Dict::Packed(p) => View::Packed(p),
            Dict::Big(b) => match &**b {
                Big::Table(t) => View::Table(t),
                Big::Expiring(e) => View::Expiring(e),
            },
        }
    }

    fn view_mut(&mut self) -> ViewMut<'_> {
        match self {
            Dict::Packed(p) => ViewMut::Packed(p),
            Dict::Big(b) => match &mut **b {
                Big::Table(t) => ViewMut::Table(t),
                Big::Expiring(e) => ViewMut::Expiring(e),
            },
        }
    }
}

/// A hash whose fields may have their own deadline (Unix milliseconds).
#[derive(Debug, Clone, Default)]
pub struct Expiring {
    /// The fields and values; never itself an `Expiring`.
    dict: Dict,
    /// Field -> deadline, for the fields that have one.
    ttl: HashMap<Vec<u8>, u64, foldhash::fast::FixedState>,
    /// The same, by deadline.
    order: BTreeSet<(u64, Vec<u8>)>,
}

impl Expiring {
    fn clear_ttl(&mut self, field: &[u8]) -> bool {
        match self.ttl.remove(field) {
            Some(at) => {
                self.order.remove(&(at, field.to_vec()));
                true
            }
            None => false,
        }
    }

    fn set_ttl(&mut self, field: &[u8], at: u64) {
        if let Some(old) = self.ttl.insert(field.to_vec(), at) {
            self.order.remove(&(old, field.to_vec()));
        }
        self.order.insert((at, field.to_vec()));
    }
}

impl Default for Dict {
    fn default() -> Self {
        Dict::Packed(Packed::default())
    }
}

/// Iterator over a hash's fields and values.
pub enum Iter<'a> {
    Packed(PackedIter<'a>),
    Table(crate::table::Iter<'a, Pair>),
}

impl<'a> Iterator for Iter<'a> {
    type Item = FieldRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Iter::Packed(p) => p.next(),
            Iter::Table(t) => t.next().map(|(f, v)| (f.as_slice(), v.as_slice())),
        }
    }
}

/// Fields whose deadline passed, removed by [`Dict::expire_fields`] (since
/// startup; `INFO stats` `expired_subkeys`).
pub static EXPIRED_FIELDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Dict {
    pub fn len(&self) -> usize {
        match self.view() {
            View::Packed(p) => p.len(),
            View::Table(t) => t.len(),
            View::Expiring(e) => e.dict.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether the fields are in one packed buffer (also with deadlines).
    pub fn is_packed(&self) -> bool {
        match self.view() {
            View::Packed(_) => true,
            View::Table(_) => false,
            View::Expiring(e) => e.dict.is_packed(),
        }
    }

    /// The name `OBJECT ENCODING` reports.
    pub fn encoding(&self) -> &'static str {
        match self.view() {
            View::Packed(_) => "listpack",
            View::Table(_) => "hashtable",
            View::Expiring(e) if e.dict.is_packed() => "listpackex",
            View::Expiring(_) => "hashtable",
        }
    }

    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match self.view() {
            View::Packed(p) => p.get(field),
            View::Table(t) => t.get(field).map(|e| e.1.as_slice()),
            View::Expiring(e) => e.dict.get(field),
        }
    }

    pub fn contains_key(&self, field: &[u8]) -> bool {
        match self.view() {
            View::Packed(p) => p.find(field).is_some(),
            View::Table(t) => t.contains(field),
            View::Expiring(e) => e.dict.contains_key(field),
        }
    }

    fn convert(&mut self) -> &mut Table<Pair> {
        if let Dict::Packed(p) = self {
            *self = Dict::Big(Box::new(Big::Table(p.to_table())));
        }
        match self.view_mut() {
            ViewMut::Table(t) => t,
            _ => unreachable!(),
        }
    }

    /// Sets a field in a packed hash if it stays within the limits;
    /// `None` when it doesn't (or the hash is a table).
    fn set_packed(&mut self, field: &[u8], value: &[u8]) -> Option<bool> {
        let ViewMut::Packed(p) = self.view_mut() else {
            return None;
        };
        let lim = crate::limits::get();
        if field.len() > lim.hash_value || value.len() > lim.hash_value {
            return None;
        }
        match p.find(field) {
            Some(span) => {
                p.set_value(span, field, value);
                Some(false)
            }
            None if p.len() < lim.hash_entries => {
                p.push(field, value);
                Some(true)
            }
            None => None,
        }
    }

    /// Sets a field, dropping its deadline; returns whether it is new.
    pub fn insert(&mut self, field: Vec<u8>, value: Vec<u8>) -> bool {
        if let ViewMut::Expiring(e) = self.view_mut() {
            e.clear_ttl(&field);
            return e.dict.insert(field, value);
        }
        if let Some(new) = self.set_packed(&field, &value) {
            return new;
        }
        let t = self.convert();
        if let Some(e) = t.get_mut(&field) {
            e.1 = value;
            return false;
        }
        t.push_new((field, value));
        true
    }

    /// [`insert`](Self::insert) from borrowed bytes, copying only what is
    /// kept.
    pub fn insert_from(&mut self, field: &[u8], value: &[u8]) -> bool {
        if let ViewMut::Expiring(e) = self.view_mut() {
            e.clear_ttl(field);
            return e.dict.insert_from(field, value);
        }
        if let Some(new) = self.set_packed(field, value) {
            return new;
        }
        let t = self.convert();
        if let Some(e) = t.get_mut(field) {
            e.1 = value.to_vec();
            return false;
        }
        t.push_new((field.to_vec(), value.to_vec()));
        true
    }

    /// Sets a field's value and keeps its deadline (`HINCRBY`).
    pub fn insert_keep_ttl(&mut self, field: &[u8], value: &[u8]) -> bool {
        match self.view_mut() {
            ViewMut::Expiring(e) => e.dict.insert_from(field, value),
            _ => self.insert_from(field, value),
        }
    }

    pub fn remove(&mut self, field: &[u8]) -> Option<Vec<u8>> {
        match self.view_mut() {
            ViewMut::Packed(p) => p.remove(field),
            ViewMut::Table(t) => t.remove(field).map(|e| e.1),
            ViewMut::Expiring(e) => {
                e.clear_ttl(field);
                e.dict.remove(field)
            }
        }
    }

    pub fn iter(&self) -> Iter<'_> {
        match self.view() {
            View::Packed(p) => Iter::Packed(p.iter()),
            View::Table(t) => Iter::Table(t.iter()),
            View::Expiring(e) => e.dict.iter(),
        }
    }

    /// A field's deadline (Unix ms), if it has one.
    pub fn ttl(&self, field: &[u8]) -> Option<u64> {
        match self.view() {
            View::Expiring(e) => e.ttl.get(field).copied(),
            _ => None,
        }
    }

    /// Gives an existing field a deadline (Unix ms).
    pub fn set_ttl(&mut self, field: &[u8], at: u64) {
        debug_assert!(self.contains_key(field));
        if !matches!(self.view(), View::Expiring(_)) {
            let dict = std::mem::take(self);
            *self = Dict::Big(Box::new(Big::Expiring(Expiring {
                dict,
                ..Expiring::default()
            })));
        }
        if let ViewMut::Expiring(e) = self.view_mut() {
            e.set_ttl(field, at);
        }
    }

    /// Drops a field's deadline; false if it had none.
    pub fn persist(&mut self, field: &[u8]) -> bool {
        match self.view_mut() {
            ViewMut::Expiring(e) => e.clear_ttl(field),
            _ => false,
        }
    }

    /// The soonest field deadline.
    pub fn min_ttl(&self) -> Option<u64> {
        match self.view() {
            View::Expiring(e) => e.order.first().map(|(at, _)| *at),
            _ => None,
        }
    }

    /// How many fields have a deadline.
    pub fn ttl_count(&self) -> usize {
        match self.view() {
            View::Expiring(e) => e.ttl.len(),
            _ => 0,
        }
    }

    /// Removes the fields whose deadline is `now` (Unix ms) or earlier;
    /// returns how many.
    pub fn expire_fields(&mut self, now: u64) -> usize {
        let ViewMut::Expiring(e) = self.view_mut() else {
            return 0;
        };
        let mut n = 0;
        while let Some((at, _)) = e.order.first() {
            if *at > now {
                break;
            }
            let (_, field) = e.order.pop_first().expect("checked");
            e.ttl.remove(&field);
            e.dict.remove(&field);
            n += 1;
        }
        if n > 0 {
            EXPIRED_FIELDS.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        }
        n
    }

    /// Every field with its value and deadline.
    pub fn iter_ttl(&self) -> impl Iterator<Item = (&[u8], &[u8], Option<u64>)> {
        self.iter().map(|(f, v)| (f, v, self.ttl(f)))
    }

    /// A hash from fields with deadlines (later duplicates win).
    pub fn from_triples(triples: Vec<(Vec<u8>, Vec<u8>, Option<u64>)>) -> Dict {
        let mut ttls = Vec::new();
        let mut pairs = Vec::with_capacity(triples.len());
        for (f, v, at) in triples {
            if let Some(at) = at {
                ttls.push((f.clone(), at));
            } else if !ttls.is_empty() {
                // A later duplicate without one drops an earlier deadline.
                ttls.retain(|(g, _)| *g != f);
            }
            pairs.push((f, v));
        }
        let mut d = Dict::from_pairs(pairs);
        for (f, at) in ttls {
            d.set_ttl(&f, at);
        }
        d
    }

    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.iter().map(|(f, _)| f)
    }

    pub fn values(&self) -> impl Iterator<Item = &[u8]> {
        self.iter().map(|(_, v)| v)
    }

    /// Bytes of the packed buffer, or of the table's arrays (not what its
    /// entries point to).
    pub fn table_bytes(&self) -> usize {
        match self.view() {
            View::Packed(p) => p.0.len(),
            View::Table(t) => t.table_bytes() + size_of::<Table<Pair>>(),
            View::Expiring(e) => {
                let per = size_of::<(u64, Vec<u8>)>() * 2 + 8;
                e.dict.table_bytes()
                    + size_of::<Expiring>()
                    + e.ttl.keys().map(|f| per + 2 * f.len()).sum::<usize>()
            }
        }
    }

    /// Picks fields by index into `0..len`, in storage order: O(1) each
    /// for a table, one pass for a packed hash.
    pub fn pick(&self, indexes: &[usize]) -> Vec<FieldRef<'_>> {
        match self.view() {
            View::Packed(p) => {
                let all: Vec<_> = p.iter().collect();
                indexes.iter().map(|&i| all[i]).collect()
            }
            View::Table(t) => indexes
                .iter()
                .map(|&i| {
                    let (f, v) = t.at(i);
                    (f.as_slice(), v.as_slice())
                })
                .collect(),
            View::Expiring(e) => e.dict.pick(indexes),
        }
    }

    /// One HSCAN call; see [`Table::scan`]. A packed hash comes back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<FieldRef<'_>>, u64) {
        match self.view() {
            View::Packed(p) => (p.iter().collect(), 0),
            View::Table(t) => {
                let (items, next) = t.scan(cursor, count);
                (
                    items
                        .into_iter()
                        .map(|(f, v)| (f.as_slice(), v.as_slice()))
                        .collect(),
                    next,
                )
            }
            View::Expiring(e) => e.dict.scan(cursor, count),
        }
    }

    /// A hash from pairs (later duplicates win), packed if they fit.
    pub fn from_pairs(pairs: Vec<Pair>) -> Dict {
        let lim = crate::limits::get();
        let fits = pairs.len() <= lim.hash_entries
            && pairs
                .iter()
                .all(|(f, v)| f.len() <= lim.hash_value && v.len() <= lim.hash_value);
        if fits && distinct(&pairs) {
            return Dict::Packed(Packed::build(
                pairs.iter().map(|(f, v)| (f.as_slice(), v.as_slice())),
            ));
        }
        let mut d = if fits {
            Dict::default()
        } else {
            Dict::Big(Box::new(Big::Table(Table::default())))
        };
        for (f, v) in pairs {
            d.insert(f, v);
        }
        d
    }
}

/// Whether no field repeats.
fn distinct(pairs: &[Pair]) -> bool {
    if pairs.len() <= 16 {
        return pairs
            .iter()
            .enumerate()
            .all(|(i, (f, _))| pairs[..i].iter().all(|(g, _)| g != f));
    }
    let mut seen = std::collections::HashSet::with_capacity(pairs.len());
    pairs.iter().all(|(f, _)| seen.insert(f.as_slice()))
}

impl PartialEq for Dict {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .all(|(f, v)| other.get(f) == Some(v) && self.ttl(f) == other.ttl(f))
    }
}

impl FromIterator<Pair> for Dict {
    fn from_iter<I: IntoIterator<Item = Pair>>(iter: I) -> Self {
        Dict::from_pairs(iter.into_iter().collect())
    }
}

impl<const N: usize> From<[Pair; N]> for Dict {
    fn from(pairs: [Pair; N]) -> Self {
        pairs.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::{self, Limits};
    use std::collections::HashMap;

    fn set_limits(entries: usize, value: usize) {
        limits::set(Limits {
            hash_entries: entries,
            hash_value: value,
            ..Limits::default()
        });
    }

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn layout_is_small() {
        assert_eq!(size_of::<Dict>(), 16);
        assert_eq!(size_of::<crate::db::Value>(), 24);
    }

    #[test]
    fn behaves_like_a_map_in_both_encodings() {
        for entries in [0, 3, 64, 512] {
            set_limits(entries, 8);
            let mut d = Dict::default();
            let mut model: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
            let mut x = 0x9e3779b97f4a7c15u64;
            for step in 0..5000u32 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let field = format!("f{}", x % 97).into_bytes();
                // Now and then a value past the length limit.
                let value = if x % 50 == 0 {
                    b("a much longer value")
                } else {
                    format!("v{step}").into_bytes()
                };
                match x % 4 {
                    0 => assert_eq!(d.remove(&field), model.remove(&field)),
                    _ => assert_eq!(
                        d.insert(field.clone(), value.clone()),
                        model.insert(field, value).is_none()
                    ),
                }
                assert_eq!(d.len(), model.len());
            }
            for (f, v) in &model {
                assert_eq!(d.get(f), Some(v.as_slice()));
            }
            let mut seen: Vec<_> = d.iter().map(|(f, _)| f.to_vec()).collect();
            seen.sort();
            let mut want: Vec<_> = model.keys().cloned().collect();
            want.sort();
            assert_eq!(seen, want);
        }
        limits::set(Limits::default());
    }

    #[test]
    fn converts_at_the_limits() {
        set_limits(3, 4);
        let mut d = Dict::default();
        assert!(d.is_packed());
        d.insert(b("a"), b("1"));
        d.insert(b("b"), b("2"));
        d.insert(b("c"), b("3"));
        assert!(d.is_packed(), "at the entries limit");
        d.insert(b("c"), b("4444"));
        assert!(d.is_packed(), "value at the length limit");
        d.insert(b("d"), b("4"));
        assert_eq!(d.encoding(), "hashtable");
        // Never back, even when it shrinks.
        d.remove(b"d");
        d.remove(b"c");
        assert!(!d.is_packed());
        assert_eq!(d.get(b"a"), Some(&b"1"[..]));

        let mut d = Dict::default();
        d.insert(b("a"), b("1"));
        d.insert(b("a"), b("55555"));
        assert!(!d.is_packed(), "value past the limit");
        assert_eq!(d.get(b"a"), Some(&b"55555"[..]));
        let mut d = Dict::default();
        d.insert(b("fffff"), b("1"));
        assert!(!d.is_packed(), "field past the limit");
        limits::set(Limits::default());
    }

    #[test]
    fn removing_the_last_field_frees_the_buffer() {
        let mut d = Dict::default();
        d.insert(b("f"), b("v"));
        assert_eq!(d.remove(b"f"), Some(b("v")));
        assert!(d.is_empty());
        assert_eq!(d.table_bytes(), 0);
        assert_eq!(d.remove(b"f"), None);
    }

    #[test]
    fn from_pairs_packs_and_dedupes() {
        let d = Dict::from_pairs(vec![(b("a"), b("1")), (b("b"), b("2"))]);
        assert!(d.is_packed());
        assert_eq!(d.len(), 2);
        let d = Dict::from_pairs(vec![(b("a"), b("1")), (b("a"), b("2"))]);
        assert_eq!(d.len(), 1);
        assert_eq!(d.get(b"a"), Some(&b"2"[..]));
        let many: Vec<_> = (0..600)
            .map(|i| (format!("f{i}").into_bytes(), b("v")))
            .collect();
        let d = Dict::from_pairs(many);
        assert!(!d.is_packed());
        assert_eq!(d.len(), 600);
        let long = Dict::from_pairs(vec![(b("a"), vec![b'x'; 65])]);
        assert!(!long.is_packed());
    }

    #[test]
    fn long_lengths_round_trip() {
        set_limits(10, 1 << 20);
        let mut d = Dict::default();
        let big = vec![7u8; 300_000];
        d.insert(b("big"), big.clone());
        d.insert(b("small"), b("s"));
        assert!(d.is_packed());
        assert_eq!(d.get(b"big"), Some(big.as_slice()));
        assert_eq!(d.get(b"small"), Some(&b"s"[..]));
        limits::set(Limits::default());
    }
}
