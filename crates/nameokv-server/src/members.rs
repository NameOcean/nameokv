//! Set values. Small sets live in one buffer, as the reference server's
//! intset and listpack; a set that outgrows the limits
//! (`set-max-intset-entries`, `set-max-listpack-entries`,
//! `set-max-listpack-value`) becomes a [`Table`] and never goes back.
//!
//! The buffer is `<kind: u8><count: u32 LE>` and then either
//! - kind 2, 4 or 8, an intset: the members are canonical integers, stored
//!   sorted as signed little-endian numbers of that many bytes (the width
//!   grows when a bigger number arrives), or
//! - kind 0, packed strings: `<varint len> member` each, in insertion
//!   order, found by comparing in order.
//!
//! An empty set is an empty buffer (no allocation).

use std::borrow::Cow;

use crate::dict::{get_varint, put_varint, varint_len};
use crate::limits;
use crate::table::Table;

const HEADER: usize = 5;
const STRINGS: u8 = 0;

/// `s` as an integer, only if formatting it back gives exactly `s` (what
/// the reference server stores in an intset).
pub fn canonical_int(s: &[u8]) -> Option<i64> {
    let first = *s.first()?;
    if s.len() > 20 || !(first.is_ascii_digit() || first == b'-') {
        return None;
    }
    let n: i64 = std::str::from_utf8(s).ok()?.parse().ok()?;
    (itoa(n).as_bytes() == s).then_some(n)
}

fn itoa(n: i64) -> String {
    n.to_string()
}

/// Bytes an intset needs per member for `n`.
fn width_of(n: i64) -> u8 {
    if i16::try_from(n).is_ok() {
        2
    } else if i32::try_from(n).is_ok() {
        4
    } else {
        8
    }
}

fn read_int(bytes: &[u8]) -> i64 {
    match bytes.len() {
        2 => i16::from_le_bytes([bytes[0], bytes[1]]) as i64,
        4 => i32::from_le_bytes(bytes.try_into().expect("4 bytes")) as i64,
        _ => i64::from_le_bytes(bytes.try_into().expect("8 bytes")),
    }
}

/// A small set's buffer (see the module docs).
#[derive(Debug, Clone, Default)]
pub struct Small(Box<[u8]>);

impl Small {
    fn kind(&self) -> u8 {
        self.0.first().copied().unwrap_or(STRINGS)
    }

    fn len(&self) -> usize {
        match self.0.get(1..HEADER) {
            Some(c) => u32::from_le_bytes(c.try_into().expect("4 bytes")) as usize,
            None => 0,
        }
    }

    fn is_intset(&self) -> bool {
        !self.0.is_empty() && self.kind() != STRINGS
    }

    fn header(kind: u8, count: usize, capacity: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(capacity);
        out.push(kind);
        out.extend_from_slice(&(count as u32).to_le_bytes());
        out
    }

    fn int_at(&self, i: usize) -> i64 {
        let w = self.kind() as usize;
        read_int(&self.0[HEADER + i * w..HEADER + (i + 1) * w])
    }

    /// Where `n` is (Ok) or would go (Err) in an intset.
    fn search_int(&self, n: i64) -> Result<usize, usize> {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.int_at(mid).cmp(&n) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    fn ints(&self) -> impl Iterator<Item = i64> + '_ {
        (0..self.len()).map(|i| self.int_at(i))
    }

    /// Strings: `(start, member start, end)` of each entry.
    fn spans(&self) -> impl Iterator<Item = (usize, usize, usize)> + '_ {
        let buf = &self.0;
        let mut pos = HEADER.min(buf.len());
        std::iter::from_fn(move || {
            if pos >= buf.len() {
                return None;
            }
            let start = pos;
            let len = get_varint(buf, &mut pos);
            let m = pos;
            pos += len;
            Some((start, m, pos))
        })
    }

    fn find_str(&self, member: &[u8]) -> Option<(usize, usize)> {
        self.spans()
            .find(|&(_, m, end)| &self.0[m..end] == member)
            .map(|(start, _, end)| (start, end))
    }

    fn contains(&self, member: &[u8]) -> bool {
        if self.0.is_empty() {
            return false;
        }
        if self.is_intset() {
            return canonical_int(member).is_some_and(|n| self.search_int(n).is_ok());
        }
        self.find_str(member).is_some()
    }

    /// An intset of `ints` (sorted, distinct).
    fn build_ints(ints: impl Iterator<Item = i64> + Clone) -> Small {
        let (count, width) = ints
            .clone()
            .fold((0, 2), |(c, w), n| (c + 1, w.max(width_of(n))));
        if count == 0 {
            return Small::default();
        }
        let mut out = Small::header(width, count, HEADER + count * width as usize);
        for n in ints {
            out.extend_from_slice(&n.to_le_bytes()[..width as usize]);
        }
        Small(out.into_boxed_slice())
    }

    /// Packed strings of `members` (distinct).
    fn build_strs<'a>(members: impl Iterator<Item = &'a [u8]> + Clone) -> Small {
        let (count, bytes) = members.clone().fold((0, HEADER), |(c, b), m| {
            (c + 1, b + varint_len(m.len()) + m.len())
        });
        if count == 0 {
            return Small::default();
        }
        let mut out = Small::header(STRINGS, count, bytes);
        for m in members {
            put_varint(&mut out, m.len());
            out.extend_from_slice(m);
        }
        Small(out.into_boxed_slice())
    }

    fn set_count(buf: &mut [u8], n: usize) {
        buf[1..HEADER].copy_from_slice(&(n as u32).to_le_bytes());
    }

    fn insert_int(&mut self, at: usize, n: i64) {
        let width = self.kind().max(width_of(n));
        if width != self.kind() {
            let mut all: Vec<i64> = self.ints().collect();
            all.insert(at, n);
            *self = Small::build_ints(all.into_iter());
            return;
        }
        let w = width as usize;
        let count = self.len() + 1;
        let old = std::mem::take(&mut self.0);
        let mut out = Vec::with_capacity(old.len() + w);
        out.extend_from_slice(&old[..HEADER + at * w]);
        out.extend_from_slice(&n.to_le_bytes()[..w]);
        out.extend_from_slice(&old[HEADER + at * w..]);
        Small::set_count(&mut out, count);
        self.0 = out.into_boxed_slice();
    }

    fn push_str(&mut self, member: &[u8]) {
        let count = self.len() + 1;
        let mut buf = std::mem::take(&mut self.0).into_vec();
        if buf.is_empty() {
            buf = Small::header(STRINGS, 0, 0);
        }
        buf.reserve_exact(varint_len(member.len()) + member.len());
        put_varint(&mut buf, member.len());
        buf.extend_from_slice(member);
        Small::set_count(&mut buf, count);
        self.0 = buf.into_boxed_slice();
    }

    /// Cuts `start..end` out of the buffer, one member fewer.
    fn cut(&mut self, start: usize, end: usize) {
        let count = self.len() - 1;
        if count == 0 {
            self.0 = Box::default();
            return;
        }
        let old = std::mem::take(&mut self.0);
        let mut out = Vec::with_capacity(old.len() - (end - start));
        out.extend_from_slice(&old[..start]);
        out.extend_from_slice(&old[end..]);
        Small::set_count(&mut out, count);
        self.0 = out.into_boxed_slice();
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        if self.0.is_empty() {
            return false;
        }
        if self.is_intset() {
            let Some(Ok(i)) = canonical_int(member).map(|n| self.search_int(n)) else {
                return false;
            };
            let w = self.kind() as usize;
            self.cut(HEADER + i * w, HEADER + (i + 1) * w);
            return true;
        }
        match self.find_str(member) {
            Some((start, end)) => {
                self.cut(start, end);
                true
            }
            None => false,
        }
    }

    fn iter(&self) -> Iter<'_> {
        if self.is_intset() {
            Iter::Ints(self, 0)
        } else {
            Iter::Strs(&self.0, HEADER.min(self.0.len()))
        }
    }
}

/// A set value. 16 bytes, so `Value` holds it without another box.
#[derive(Debug, Clone)]
pub enum Members {
    Small(Small),
    Table(Box<Table<Vec<u8>>>),
}

impl Default for Members {
    fn default() -> Self {
        Members::Small(Small::default())
    }
}

/// Iterator over a set's members. Intset members are formatted as they
/// come, so they are owned.
pub enum Iter<'a> {
    Ints(&'a Small, usize),
    Strs(&'a [u8], usize),
    Table(crate::table::Iter<'a, Vec<u8>>),
}

impl<'a> Iterator for Iter<'a> {
    type Item = Cow<'a, [u8]>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Iter::Ints(s, i) => {
                if *i >= s.len() {
                    return None;
                }
                *i += 1;
                Some(Cow::Owned(itoa(s.int_at(*i - 1)).into_bytes()))
            }
            Iter::Strs(buf, pos) => {
                if *pos >= buf.len() {
                    return None;
                }
                let len = get_varint(buf, pos);
                let m = &buf[*pos..*pos + len];
                *pos += len;
                Some(Cow::Borrowed(m))
            }
            Iter::Table(t) => t.next().map(|m| Cow::Borrowed(m.as_slice())),
        }
    }
}

impl Members {
    pub fn len(&self) -> usize {
        match self {
            Members::Small(s) => s.len(),
            Members::Table(t) => t.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_compact(&self) -> bool {
        matches!(self, Members::Small(_))
    }

    /// The name `OBJECT ENCODING` reports.
    pub fn encoding(&self) -> &'static str {
        match self {
            Members::Small(s) if s.is_intset() || s.0.is_empty() => "intset",
            Members::Small(_) => "listpack",
            Members::Table(_) => "hashtable",
        }
    }

    pub fn contains(&self, member: &[u8]) -> bool {
        match self {
            Members::Small(s) => s.contains(member),
            Members::Table(t) => t.contains(member),
        }
    }

    fn convert(&mut self) -> &mut Table<Vec<u8>> {
        if let Members::Small(s) = self {
            let mut t = Table::default();
            for m in s.iter() {
                t.push_new(m.into_owned());
            }
            *self = Members::Table(Box::new(t));
        }
        match self {
            Members::Table(t) => t,
            Members::Small(_) => unreachable!(),
        }
    }

    /// Adds a member to a small set if it stays small; `None` when it
    /// doesn't (or the set is a table).
    fn insert_small(&mut self, member: &[u8]) -> Option<bool> {
        let Members::Small(s) = self else {
            return None;
        };
        let lim = limits::get();
        let n = s.len();
        let as_int = canonical_int(member);
        if n == 0 {
            match as_int {
                Some(i) if lim.set_intset_entries >= 1 => {
                    *s = Small::build_ints(std::iter::once(i));
                }
                _ if lim.set_entries >= 1 && member.len() <= lim.set_value => {
                    s.push_str(member);
                }
                _ => return None,
            }
            return Some(true);
        }
        if s.is_intset() {
            if let Some(i) = as_int {
                let at = match s.search_int(i) {
                    Ok(_) => return Some(false),
                    Err(at) => at,
                };
                if n < lim.set_intset_entries {
                    s.insert_int(at, i);
                    return Some(true);
                }
                if n >= lim.set_entries {
                    return None;
                }
            } else if n >= lim.set_entries || member.len() > lim.set_value {
                return None;
            }
            // Past the intset: packed strings if they fit (all ints are
            // at most 20 bytes).
            if lim.set_value < 20 && s.ints().any(|i| itoa(i).len() > lim.set_value) {
                return None;
            }
            let all: Vec<Vec<u8>> = s.iter().map(Cow::into_owned).collect();
            *s = Small::build_strs(all.iter().map(Vec::as_slice));
            s.push_str(member);
            return Some(true);
        }
        if s.find_str(member).is_some() {
            return Some(false);
        }
        if n >= lim.set_entries || member.len() > lim.set_value {
            return None;
        }
        s.push_str(member);
        Some(true)
    }

    /// Adds a member; returns whether it is new.
    pub fn insert(&mut self, member: Vec<u8>) -> bool {
        if let Some(new) = self.insert_small(&member) {
            return new;
        }
        self.convert().insert_new(member)
    }

    /// [`insert`](Self::insert) from borrowed bytes.
    pub fn insert_from(&mut self, member: &[u8]) -> bool {
        if let Some(new) = self.insert_small(member) {
            return new;
        }
        let t = self.convert();
        if t.contains(member) {
            return false;
        }
        t.push_new(member.to_vec());
        true
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            Members::Small(s) => s.remove(member),
            Members::Table(t) => t.remove(member).is_some(),
        }
    }

    pub fn iter(&self) -> Iter<'_> {
        match self {
            Members::Small(s) => s.iter(),
            Members::Table(t) => Iter::Table(t.iter()),
        }
    }

    pub fn retain(&mut self, mut f: impl FnMut(&[u8]) -> bool) {
        match self {
            Members::Small(s) => {
                if s.is_intset() {
                    let keep: Vec<i64> = s.ints().filter(|i| f(itoa(*i).as_bytes())).collect();
                    *s = Small::build_ints(keep.into_iter());
                } else {
                    let keep: Vec<&[u8]> = s
                        .spans()
                        .map(|(_, m, end)| &s.0[m..end])
                        .filter(|m| f(m))
                        .collect();
                    *s = Small::build_strs(keep.into_iter());
                }
            }
            Members::Table(t) => t.retain(|m| f(m)),
        }
    }

    /// Bytes of the small buffer, or of the table's arrays (not what its
    /// entries point to).
    pub fn table_bytes(&self) -> usize {
        match self {
            Members::Small(s) => s.0.len(),
            Members::Table(t) => t.table_bytes() + size_of::<Table<Vec<u8>>>(),
        }
    }

    /// Member `i` of `0..len` in storage order.
    pub fn at(&self, i: usize) -> Vec<u8> {
        match self {
            Members::Small(s) if s.is_intset() => itoa(s.int_at(i)).into_bytes(),
            Members::Small(s) => s.iter().nth(i).expect("index in range").into_owned(),
            Members::Table(t) => t.at(i).clone(),
        }
    }

    /// A random member, given a random number.
    pub fn random(&self, r: u64) -> Option<Vec<u8>> {
        if self.is_empty() {
            return None;
        }
        Some(self.at((r % self.len() as u64) as usize))
    }

    /// One SSCAN call; see [`Table::scan`]. A small set comes back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<Cow<'_, [u8]>>, u64) {
        match self {
            Members::Small(_) => (self.iter().collect(), 0),
            Members::Table(t) => {
                let (items, next) = t.scan(cursor, count);
                (
                    items
                        .into_iter()
                        .map(|m| Cow::Borrowed(m.as_slice()))
                        .collect(),
                    next,
                )
            }
        }
    }

    /// A set of distinct members, compact if they fit (as the reference
    /// server builds the result of `SINTERSTORE` and friends).
    pub fn from_distinct(members: Vec<Vec<u8>>) -> Members {
        let lim = limits::get();
        let n = members.len();
        if n <= lim.set_intset_entries {
            let ints: Option<Vec<i64>> = members.iter().map(|m| canonical_int(m)).collect();
            if let Some(mut ints) = ints {
                ints.sort_unstable();
                return Members::Small(Small::build_ints(ints.into_iter()));
            }
        }
        if n <= lim.set_entries && members.iter().all(|m| m.len() <= lim.set_value) {
            return Members::Small(Small::build_strs(members.iter().map(Vec::as_slice)));
        }
        let mut t = Table::default();
        for m in members {
            t.push_new(m);
        }
        Members::Table(Box::new(t))
    }

    /// A small set as the reference server stores it in an RDB file: an
    /// intset (`true`) or a listpack; `None` for a table.
    pub fn rdb_blob(&self) -> Option<(bool, Vec<u8>)> {
        let Members::Small(s) = self else {
            return None;
        };
        if s.is_intset() {
            // <encoding u32><length u32><contents>, all little-endian.
            let mut out = Vec::with_capacity(s.0.len() + 3);
            out.extend_from_slice(&(s.kind() as u32).to_le_bytes());
            out.extend_from_slice(&s.0[1..]);
            return Some((true, out));
        }
        let items: Vec<Cow<'_, [u8]>> = s.iter().collect();
        Some((
            false,
            crate::rdb::encode_listpack(items.iter().map(|m| m.as_ref())),
        ))
    }

    /// A set of members that may repeat (a loaded file), compact if they
    /// fit.
    pub fn from_members(members: Vec<Vec<u8>>) -> Members {
        let mut seen = std::collections::HashSet::with_capacity(members.len());
        if members.iter().all(|m| seen.insert(m.as_slice())) {
            return Members::from_distinct(members);
        }
        let mut seen = std::collections::HashSet::with_capacity(members.len());
        let unique: Vec<Vec<u8>> = members
            .into_iter()
            .filter(|m| seen.insert(m.clone()))
            .collect();
        Members::from_distinct(unique)
    }

    /// Rebuilds a table that would fit a small encoding (after SINTER and
    /// friends worked on a copy of a big set).
    pub fn compacted(self) -> Members {
        let lim = limits::get();
        match self {
            Members::Table(t) if t.len() <= lim.set_intset_entries.max(lim.set_entries) => {
                Members::from_distinct(t.into_iter().collect())
            }
            other => other,
        }
    }
}

impl PartialEq for Members {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().all(|m| other.contains(&m))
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
    type IntoIter = Box<dyn Iterator<Item = Vec<u8>>>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Members::Small(_) => {
                let all: Vec<Vec<u8>> = self.iter().map(Cow::into_owned).collect();
                Box::new(all.into_iter())
            }
            Members::Table(t) => Box::new(t.into_iter()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::Limits;
    use std::collections::HashSet;

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn set_limits(intset: usize, entries: usize, value: usize) {
        limits::set(Limits {
            set_intset_entries: intset,
            set_entries: entries,
            set_value: value,
            ..Limits::default()
        });
    }

    #[test]
    fn layout_is_small() {
        assert_eq!(size_of::<Members>(), 16);
    }

    #[test]
    fn canonical_ints() {
        for ok in [
            "0",
            "-1",
            "42",
            "9223372036854775807",
            "-9223372036854775808",
        ] {
            assert!(canonical_int(ok.as_bytes()).is_some(), "{ok}");
        }
        for no in [
            "",
            "-0",
            "007",
            "+1",
            "1.0",
            " 1",
            "9223372036854775808",
            "a",
        ] {
            assert!(canonical_int(no.as_bytes()).is_none(), "{no}");
        }
    }

    #[test]
    fn behaves_like_a_set_in_every_encoding() {
        for (intset, entries) in [(0, 0), (4, 3), (64, 16), (512, 128)] {
            set_limits(intset, entries, 6);
            let mut s = Members::default();
            let mut model: HashSet<Vec<u8>> = HashSet::new();
            let mut x = 0x2545f4914f6cdd1du64;
            for _ in 0..4000 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let m = match x % 7 {
                    0 => format!("m{}", x % 40).into_bytes(),
                    1 => b("a long member"),
                    2 => (x as i64 % 100_000_000_000).to_string().into_bytes(),
                    _ => ((x % 60) as i64 - 30).to_string().into_bytes(),
                };
                if x % 3 == 0 {
                    assert_eq!(s.remove(&m), model.remove(&m));
                } else {
                    assert_eq!(s.insert_from(&m), model.insert(m.clone()));
                }
                assert_eq!(s.len(), model.len());
                assert!(s.contains(&m) == model.contains(&m));
            }
            let mut got: Vec<Vec<u8>> = s.iter().map(Cow::into_owned).collect();
            got.sort();
            let mut want: Vec<_> = model.into_iter().collect();
            want.sort();
            assert_eq!(got, want);
        }
    }

    #[test]
    fn encodings_follow_the_limits() {
        set_limits(3, 4, 10);
        let mut s = Members::default();
        assert_eq!(s.encoding(), "intset");
        s.insert(b("300"));
        s.insert(b("-2"));
        s.insert(b("7"));
        assert_eq!(s.encoding(), "intset");
        let all: Vec<_> = s.iter().map(Cow::into_owned).collect();
        assert_eq!(all, [b("-2"), b("7"), b("300")], "intsets are sorted");
        // Wider integers widen the intset.
        s.remove(b"7");
        s.insert(b("5000000000"));
        assert_eq!(s.encoding(), "intset");
        assert!(s.contains(b"5000000000") && s.contains(b"-2") && !s.contains(b"7"));
        // Past the intset limit, but within the packed one.
        s.insert(b("1"));
        assert_eq!(s.encoding(), "listpack");
        assert!(s.contains(b"1") && s.contains(b"5000000000"));
        assert_eq!(s.len(), 4);
        s.insert(b("x"));
        assert_eq!(s.encoding(), "hashtable");
        s.remove(b"x");
        assert_eq!(s.encoding(), "hashtable", "never converts back");

        let mut s = Members::from([b("1"), b("2")]);
        s.insert(b("abc"));
        assert_eq!(
            s.encoding(),
            "listpack",
            "a string turns an intset into a listpack"
        );
        s.insert(b("abcdefghijk"));
        assert_eq!(s.encoding(), "hashtable", "member past the length limit");
        assert_eq!(s.len(), 4);
    }

    #[test]
    fn small_sets_from_distinct_and_retain() {
        limits::set(Limits::default());
        let ints = Members::from_distinct(vec![b("3"), b("1"), b("2")]);
        assert_eq!(ints.encoding(), "intset");
        let mut strs = Members::from_distinct(vec![b("a"), b("1"), b("b")]);
        assert_eq!(strs.encoding(), "listpack");
        strs.retain(|m| m != b"a");
        assert_eq!(strs.len(), 2);
        assert!(!strs.contains(b"a") && strs.contains(b"1"));
        let mut ints = ints;
        ints.retain(|m| m != b"2");
        assert_eq!(
            ints.iter().map(Cow::into_owned).collect::<Vec<_>>(),
            [b("1"), b("3")]
        );
        let big = Members::from_distinct((0..200).map(|i| format!("m{i}").into_bytes()).collect());
        assert_eq!(big.encoding(), "hashtable");
        let mut s = Members::from([b("x")]);
        assert!(s.remove(b"x"));
        assert_eq!(s.table_bytes(), 0);
    }
}
