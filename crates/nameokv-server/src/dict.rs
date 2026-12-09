//! Hash values. Small hashes are packed into one buffer, as the reference
//! server's listpack; a hash that outgrows the limits
//! (`hash-max-listpack-entries` / `hash-max-listpack-value`) becomes a
//! [`Table`] and never goes back.
//!
//! The packed buffer is `<count: u32 LE>` then, per field, `<varint len>
//! field <varint len> value`; an empty hash is an empty buffer (no
//! allocation). Lookups compare fields in order. Per-field expiry, when it
//! comes, gets its own variant (as upstream's `listpackex`) instead of
//! changing this layout.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::table::Table;

type Pair = (Vec<u8>, Vec<u8>);

/// When a hash stays packed: at most `entries` fields, none of them and
/// no value longer than `value` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub entries: usize,
    pub value: usize,
}

impl Default for Limits {
    /// The reference server's defaults.
    fn default() -> Self {
        Limits {
            entries: 512,
            value: 64,
        }
    }
}

static MAX_ENTRIES: AtomicUsize = AtomicUsize::new(512);
static MAX_VALUE: AtomicUsize = AtomicUsize::new(64);

#[cfg(test)]
thread_local! {
    // Tests run in parallel in one process: each test thread has its own
    // limits, so one test's CONFIG SET doesn't change another's encodings.
    static TEST_LIMITS: std::cell::Cell<Option<Limits>> = const { std::cell::Cell::new(None) };
}

/// The limits new conversions use.
pub fn limits() -> Limits {
    #[cfg(test)]
    if let Some(l) = TEST_LIMITS.with(|t| t.get()) {
        return l;
    }
    Limits {
        entries: MAX_ENTRIES.load(Ordering::Relaxed),
        value: MAX_VALUE.load(Ordering::Relaxed),
    }
}

/// Changes the limits; existing hashes keep their encoding until a write
/// takes them past the new ones.
pub fn set_limits(l: Limits) {
    #[cfg(test)]
    {
        TEST_LIMITS.with(|t| t.set(Some(l)));
    }
    #[cfg(not(test))]
    {
        MAX_ENTRIES.store(l.entries, Ordering::Relaxed);
        MAX_VALUE.store(l.value, Ordering::Relaxed);
    }
}

fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

fn get_varint(buf: &[u8], pos: &mut usize) -> usize {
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
    Table(Box<Table<Pair>>),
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

impl Dict {
    pub fn len(&self) -> usize {
        match self {
            Dict::Packed(p) => p.len(),
            Dict::Table(t) => t.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_packed(&self) -> bool {
        matches!(self, Dict::Packed(_))
    }

    /// The name `OBJECT ENCODING` reports.
    pub fn encoding(&self) -> &'static str {
        match self {
            Dict::Packed(_) => "listpack",
            Dict::Table(_) => "hashtable",
        }
    }

    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match self {
            Dict::Packed(p) => p.get(field),
            Dict::Table(t) => t.get(field).map(|e| e.1.as_slice()),
        }
    }

    pub fn contains_key(&self, field: &[u8]) -> bool {
        match self {
            Dict::Packed(p) => p.find(field).is_some(),
            Dict::Table(t) => t.contains(field),
        }
    }

    fn convert(&mut self) -> &mut Table<Pair> {
        if let Dict::Packed(p) = self {
            *self = Dict::Table(Box::new(p.to_table()));
        }
        match self {
            Dict::Table(t) => t,
            Dict::Packed(_) => unreachable!(),
        }
    }

    /// Sets a field in a packed hash if it stays within the limits;
    /// `None` when it doesn't (or the hash is a table).
    fn set_packed(&mut self, field: &[u8], value: &[u8]) -> Option<bool> {
        let Dict::Packed(p) = self else {
            return None;
        };
        let lim = limits();
        if field.len() > lim.value || value.len() > lim.value {
            return None;
        }
        match p.find(field) {
            Some(span) => {
                p.set_value(span, field, value);
                Some(false)
            }
            None if p.len() < lim.entries => {
                p.push(field, value);
                Some(true)
            }
            None => None,
        }
    }

    /// Sets a field; returns whether it is new.
    pub fn insert(&mut self, field: Vec<u8>, value: Vec<u8>) -> bool {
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

    pub fn remove(&mut self, field: &[u8]) -> Option<Vec<u8>> {
        match self {
            Dict::Packed(p) => p.remove(field),
            Dict::Table(t) => t.remove(field).map(|e| e.1),
        }
    }

    pub fn iter(&self) -> Iter<'_> {
        match self {
            Dict::Packed(p) => Iter::Packed(p.iter()),
            Dict::Table(t) => Iter::Table(t.iter()),
        }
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
        match self {
            Dict::Packed(p) => p.0.len(),
            Dict::Table(t) => t.table_bytes() + size_of::<Table<Pair>>(),
        }
    }

    /// Picks fields by index into `0..len`, in storage order: O(1) each
    /// for a table, one pass for a packed hash.
    pub fn pick(&self, indexes: &[usize]) -> Vec<FieldRef<'_>> {
        match self {
            Dict::Packed(p) => {
                let all: Vec<_> = p.iter().collect();
                indexes.iter().map(|&i| all[i]).collect()
            }
            Dict::Table(t) => indexes
                .iter()
                .map(|&i| {
                    let (f, v) = t.at(i);
                    (f.as_slice(), v.as_slice())
                })
                .collect(),
        }
    }

    /// One HSCAN call; see [`Table::scan`]. A packed hash comes back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<FieldRef<'_>>, u64) {
        match self {
            Dict::Packed(p) => (p.iter().collect(), 0),
            Dict::Table(t) => {
                let (items, next) = t.scan(cursor, count);
                (
                    items
                        .into_iter()
                        .map(|(f, v)| (f.as_slice(), v.as_slice()))
                        .collect(),
                    next,
                )
            }
        }
    }

    /// A hash from pairs (later duplicates win), packed if they fit.
    pub fn from_pairs(pairs: Vec<Pair>) -> Dict {
        let lim = limits();
        let fits = pairs.len() <= lim.entries
            && pairs
                .iter()
                .all(|(f, v)| f.len() <= lim.value && v.len() <= lim.value);
        if fits && distinct(&pairs) {
            return Dict::Packed(Packed::build(
                pairs.iter().map(|(f, v)| (f.as_slice(), v.as_slice())),
            ));
        }
        let mut d = if fits {
            Dict::default()
        } else {
            Dict::Table(Box::default())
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
        self.len() == other.len() && self.iter().all(|(f, v)| other.get(f) == Some(v))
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
    use std::collections::HashMap;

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
            set_limits(Limits { entries, value: 8 });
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
        set_limits(Limits::default());
    }

    #[test]
    fn converts_at_the_limits() {
        set_limits(Limits {
            entries: 3,
            value: 4,
        });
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
        set_limits(Limits::default());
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
        set_limits(Limits {
            entries: 10,
            value: 1 << 20,
        });
        let mut d = Dict::default();
        let big = vec![7u8; 300_000];
        d.insert(b("big"), big.clone());
        d.insert(b("small"), b("s"));
        assert!(d.is_packed());
        assert_eq!(d.get(b"big"), Some(big.as_slice()));
        assert_eq!(d.get(b"small"), Some(&b"s"[..]));
        set_limits(Limits::default());
    }
}
