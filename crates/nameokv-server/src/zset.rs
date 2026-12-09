//! Sorted set: members with `f64` scores, ordered by (score, member).

use std::ops::Range;
use std::sync::Arc;

use crate::dict::{get_varint, put_varint, varint_len};
use crate::table::Table;

/// A score range end: value plus whether it is exclusive (`(1.5`).
#[derive(Debug, Clone, Copy)]
pub struct Bound {
    pub value: f64,
    pub exclusive: bool,
}

impl Bound {
    fn admits_from_below(&self, score: f64) -> bool {
        if self.exclusive {
            score > self.value
        } else {
            score >= self.value
        }
    }

    fn admits_from_above(&self, score: f64) -> bool {
        if self.exclusive {
            score < self.value
        } else {
            score <= self.value
        }
    }
}

/// A lexicographic range end: `-`, `+`, `[member` or `(member`.
#[derive(Debug, Clone)]
pub enum LexBound {
    NegInf,
    PosInf,
    Inclusive(Vec<u8>),
    Exclusive(Vec<u8>),
}

impl LexBound {
    pub fn parse(raw: &[u8]) -> Option<LexBound> {
        match raw.split_first() {
            Some((b'-', [])) => Some(LexBound::NegInf),
            Some((b'+', [])) => Some(LexBound::PosInf),
            Some((b'[', rest)) => Some(LexBound::Inclusive(rest.to_vec())),
            Some((b'(', rest)) => Some(LexBound::Exclusive(rest.to_vec())),
            _ => None,
        }
    }

    fn admits_from_below(&self, m: &[u8]) -> bool {
        match self {
            LexBound::NegInf => true,
            LexBound::PosInf => false,
            LexBound::Inclusive(v) => m >= v.as_slice(),
            LexBound::Exclusive(v) => m > v.as_slice(),
        }
    }

    fn admits_from_above(&self, m: &[u8]) -> bool {
        match self {
            LexBound::NegInf => false,
            LexBound::PosInf => true,
            LexBound::Inclusive(v) => m <= v.as_slice(),
            LexBound::Exclusive(v) => m < v.as_slice(),
        }
    }
}

/// Most entries in a leaf, and children in an inner node. A node that
/// drops below a quarter of this is merged with a neighbour.
const MAX: usize = 64;
const MIN: usize = MAX / 4;

/// A member and its score. The member's bytes are shared with the hash
/// index, so each is stored once.
#[derive(Debug, Clone)]
struct Entry {
    score: f64,
    member: Arc<[u8]>,
}

/// True if `e` sorts before `(score, member)`.
fn less(e: &Entry, score: f64, member: &[u8]) -> bool {
    e.score < score || (e.score == score && *e.member < *member)
}

/// A node's contents: entries (a leaf) or children.
#[derive(Debug, Clone)]
enum Kids {
    Leaf(Vec<Entry>),
    Inner(Vec<Child>),
}

/// A subtree with its size and largest entry, so a search picks the child
/// to descend into, and a rank lookup skips whole children, without
/// visiting them.
#[derive(Debug, Clone)]
struct Child {
    count: usize,
    max: Entry,
    kids: Kids,
}

impl Kids {
    fn width(&self) -> usize {
        match self {
            Kids::Leaf(v) => v.len(),
            Kids::Inner(c) => c.len(),
        }
    }

    fn count(&self) -> usize {
        match self {
            Kids::Leaf(v) => v.len(),
            Kids::Inner(c) => c.iter().map(|c| c.count).sum(),
        }
    }

    fn max(&self) -> &Entry {
        match self {
            Kids::Leaf(v) => v.last().expect("non-empty leaf"),
            Kids::Inner(c) => &c.last().expect("non-empty node").max,
        }
    }

    fn into_child(self) -> Child {
        Child {
            count: self.count(),
            max: self.max().clone(),
            kids: self,
        }
    }

    /// Splits off the upper half.
    fn split(&mut self) -> Kids {
        match self {
            Kids::Leaf(v) => Kids::Leaf(v.split_off(v.len() / 2)),
            Kids::Inner(c) => Kids::Inner(c.split_off(c.len() / 2)),
        }
    }

    /// Inserts an entry that isn't in the subtree; returns a new right
    /// sibling if the node overflowed.
    fn insert(&mut self, e: Entry) -> Option<Kids> {
        match self {
            Kids::Leaf(v) => {
                let pos = v.partition_point(|x| less(x, e.score, &e.member));
                v.insert(pos, e);
            }
            Kids::Inner(cs) => {
                let i = cs
                    .partition_point(|c| less(&c.max, e.score, &e.member))
                    .min(cs.len() - 1);
                let c = &mut cs[i];
                c.count += 1;
                if less(&c.max, e.score, &e.member) {
                    c.max = e.clone();
                }
                if let Some(right) = c.kids.insert(e) {
                    c.count = c.kids.count();
                    c.max = c.kids.max().clone();
                    cs.insert(i + 1, right.into_child());
                }
            }
        }
        (self.width() > MAX).then(|| self.split())
    }

    /// Removes `(score, member)`, which must be in the subtree.
    fn remove(&mut self, score: f64, member: &[u8]) -> Entry {
        match self {
            Kids::Leaf(v) => {
                let pos = v.partition_point(|x| less(x, score, member));
                debug_assert!(*v[pos].member == *member);
                v.remove(pos)
            }
            Kids::Inner(cs) => {
                let i = cs.partition_point(|c| less(&c.max, score, member));
                let c = &mut cs[i];
                let e = c.kids.remove(score, member);
                c.count -= 1;
                if c.count > 0 && Arc::ptr_eq(&c.max.member, &e.member) {
                    c.max = c.kids.max().clone();
                }
                if c.kids.width() < MIN {
                    Self::rebalance(cs, i);
                }
                e
            }
        }
    }

    /// Merges the small child `i` with a neighbour, splitting the result
    /// again if it's too big.
    fn rebalance(cs: &mut Vec<Child>, i: usize) {
        if cs.len() == 1 {
            if cs[0].count == 0 {
                cs.clear();
            }
            return;
        }
        let left = if i + 1 < cs.len() { i } else { i - 1 };
        let right = cs.remove(left + 1);
        let l = &mut cs[left];
        match (&mut l.kids, right.kids) {
            (Kids::Leaf(a), Kids::Leaf(mut b)) => a.append(&mut b),
            (Kids::Inner(a), Kids::Inner(mut b)) => a.append(&mut b),
            _ => unreachable!("siblings are at the same depth"),
        }
        if l.kids.width() == 0 {
            cs.remove(left);
            return;
        }
        let extra = (l.kids.width() > MAX).then(|| l.kids.split());
        l.count = l.kids.count();
        l.max = l.kids.max().clone();
        if let Some(extra) = extra {
            cs.insert(left + 1, extra.into_child());
        }
    }
}

/// A big sorted set: a B+tree ordered by (score, member) whose inner
/// nodes record subtree sizes, so ranks and positions are O(log n)
/// lookups, plus a hash index from member to score.
#[derive(Debug, Clone)]
struct Tree {
    root: Kids,
    index: Table<(Arc<[u8]>, f64)>,
}

impl Default for Tree {
    fn default() -> Self {
        Tree {
            root: Kids::Leaf(Vec::new()),
            index: Table::default(),
        }
    }
}

impl Tree {
    /// How many leading entries satisfy `go` (on score and member), which
    /// must hold for a prefix of the set.
    fn seek(&self, go: impl Fn(f64, &[u8]) -> bool) -> usize {
        let go = |e: &Entry| go(e.score, &e.member);
        let mut rank = 0;
        let mut node = &self.root;
        loop {
            match node {
                Kids::Leaf(v) => return rank + v.partition_point(&go),
                Kids::Inner(cs) => {
                    let mut next = None;
                    for c in cs {
                        if go(&c.max) {
                            rank += c.count;
                        } else {
                            next = Some(&c.kids);
                            break;
                        }
                    }
                    match next {
                        Some(n) => node = n,
                        None => return rank,
                    }
                }
            }
        }
    }

    /// The leaf holding position `r` (`r < len`) and `r`'s offset in it.
    fn leaf_at(&self, mut r: usize) -> (&[Entry], usize) {
        let mut node = &self.root;
        loop {
            match node {
                Kids::Leaf(v) => return (v, r),
                Kids::Inner(cs) => {
                    let mut next = None;
                    for c in cs {
                        if r < c.count {
                            next = Some(&c.kids);
                            break;
                        }
                        r -= c.count;
                    }
                    node = next.expect("rank in range");
                }
            }
        }
    }

    fn tree_insert(&mut self, e: Entry) {
        if let Some(right) = self.root.insert(e) {
            let left = std::mem::replace(&mut self.root, Kids::Leaf(Vec::new()));
            self.root = Kids::Inner(vec![left.into_child(), right.into_child()]);
        }
    }

    fn tree_remove(&mut self, score: f64, member: &[u8]) -> Entry {
        let e = self.root.remove(score, member);
        // Drop root levels with a single child.
        loop {
            match &mut self.root {
                Kids::Inner(cs) if cs.len() == 1 => {
                    let only = cs.pop().expect("one child");
                    self.root = only.kids;
                }
                Kids::Inner(cs) if cs.is_empty() => self.root = Kids::Leaf(Vec::new()),
                _ => break,
            }
        }
        e
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.index.get(member).map(|(_, s)| *s)
    }

    /// Inserts or updates a member; returns true if it was new.
    pub fn upsert(&mut self, member: &[u8], score: f64) -> bool {
        debug_assert!(!score.is_nan());
        // Treat -0 and 0 as the same score.
        let score = if score == 0.0 { 0.0 } else { score };
        if let Some(entry) = self.index.get_mut(member) {
            let old = entry.1;
            if old != score {
                entry.1 = score;
                let mut e = self.root.remove(old, member);
                e.score = score;
                // The root can't shrink here: the entry goes straight
                // back in.
                self.tree_insert(e);
            }
            return false;
        }
        let member: Arc<[u8]> = member.into();
        self.index.push_new((member.clone(), score));
        self.tree_insert(Entry { score, member });
        true
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.index.remove(member) {
            Some((_, score)) => {
                self.tree_remove(score, member);
                true
            }
            None => false,
        }
    }

    /// One ZSCAN call; see [`Table::scan`].
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<(&[u8], f64)>, u64) {
        let (items, next) = self.index.scan(cursor, count);
        (items.into_iter().map(|(m, s)| (&m[..], *s)).collect(), next)
    }

    /// Member `i` of `0..len` in storage order (not score order), for
    /// random picks.
    pub fn at(&self, i: usize) -> (&[u8], f64) {
        let (m, s) = self.index.at(i);
        (m, *s)
    }

    /// 0-based position in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        Some(self.seek(|s, m| s < score || (s == score && m < member)))
    }

    /// Members at positions `r` (0-based, ascending), clamped to the set.
    pub fn range(&self, r: Range<usize>) -> Iter<'_> {
        let end = r.end.min(self.len());
        Iter {
            front: r.start.min(end),
            back: end,
            src: Src::Tree {
                set: self,
                front_leaf: &[],
                back_leaf: &[],
            },
        }
    }

    /// Removes the members at positions `r`; returns how many.
    pub fn remove_range(&mut self, r: Range<usize>) -> usize {
        let doomed: Vec<Arc<[u8]>> = self.range_entries(r).map(|e| e.member.clone()).collect();
        for m in &doomed {
            self.remove(m);
        }
        doomed.len()
    }

    fn range_entries(&self, r: Range<usize>) -> impl Iterator<Item = &Entry> {
        let it = self.range(r);
        let (mut front, back) = (it.front, it.back);
        let mut leaf: &[Entry] = &[];
        std::iter::from_fn(move || {
            if front >= back {
                return None;
            }
            if leaf.is_empty() {
                let (l, off) = self.leaf_at(front);
                leaf = &l[off..];
            }
            front += 1;
            let (e, rest) = leaf.split_first()?;
            leaf = rest;
            Some(e)
        })
    }
}

/// A small sorted set packed into one buffer, as the reference server's
/// listpack: `<count: u32 LE>` then entries sorted by (score, member),
/// each `<score><varint len> member`. A score is a zigzag varint shifted
/// left one bit when it is a whole number below 2^53 (most scores: ranks,
/// timestamps, counters), else a 1 byte then the f64. Empty is an empty
/// buffer.
#[derive(Debug, Clone, Default)]
struct Packed(Box<[u8]>);

/// Where a packed entry is: its index, byte range and score.
struct Spot {
    index: usize,
    start: usize,
    end: usize,
    score: f64,
}

const HEADER: usize = 4;

/// Largest whole score stored as an integer (exactly representable).
const INT_SCORE: f64 = (1u64 << 53) as f64;

fn put_score(out: &mut Vec<u8>, score: f64) {
    if score.fract() == 0.0 && score.abs() < INT_SCORE {
        let n = score as i64;
        let zigzag = ((n << 1) ^ (n >> 63)) as u64;
        put_varint(out, (zigzag << 1) as usize);
    } else {
        out.push(1);
        out.extend_from_slice(&score.to_le_bytes());
    }
}

fn score_len(score: f64) -> usize {
    if score.fract() == 0.0 && score.abs() < INT_SCORE {
        let n = score as i64;
        varint_len(((((n << 1) ^ (n >> 63)) as u64) << 1) as usize)
    } else {
        9
    }
}

fn get_score(buf: &[u8], pos: &mut usize) -> f64 {
    if buf[*pos] == 1 {
        let v = f64::from_le_bytes(buf[*pos + 1..*pos + 9].try_into().expect("8 bytes"));
        *pos += 9;
        return v;
    }
    let zigzag = (get_varint(buf, pos) >> 1) as u64;
    ((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64)) as f64
}

impl Packed {
    fn len(&self) -> usize {
        match self.0.first_chunk::<HEADER>() {
            Some(h) => u32::from_le_bytes(*h) as usize,
            None => 0,
        }
    }

    /// `(start, end, score, member)` of each entry, in order.
    fn entries(&self) -> impl Iterator<Item = (usize, usize, f64, &[u8])> + '_ {
        let buf = &self.0;
        let mut pos = HEADER.min(buf.len());
        std::iter::from_fn(move || {
            if pos >= buf.len() {
                return None;
            }
            let start = pos;
            let score = get_score(buf, &mut pos);
            let len = get_varint(buf, &mut pos);
            let m = &buf[pos..pos + len];
            pos += len;
            Some((start, pos, score, m))
        })
    }

    fn all(&self) -> Vec<(&[u8], f64)> {
        self.entries().map(|(_, _, s, m)| (m, s)).collect()
    }

    fn find(&self, member: &[u8]) -> Option<Spot> {
        self.entries()
            .enumerate()
            .find(|(_, (_, _, _, m))| *m == member)
            .map(|(index, (start, end, score, _))| Spot {
                index,
                start,
                end,
                score,
            })
    }

    fn seek(&self, go: impl Fn(f64, &[u8]) -> bool) -> usize {
        self.entries().take_while(|&(_, _, s, m)| go(s, m)).count()
    }

    /// Byte offset of entry `i` (`len` gives the end).
    fn offset(&self, i: usize) -> usize {
        self.entries()
            .nth(i)
            .map_or(self.0.len().max(HEADER), |(start, ..)| start)
    }

    fn set_count(buf: &mut [u8], n: usize) {
        buf[..HEADER].copy_from_slice(&(n as u32).to_le_bytes());
    }

    /// Replaces bytes `start..end` with `with`, the count changing to `n`.
    fn splice(&mut self, start: usize, end: usize, with: &[u8], n: usize) {
        if n == 0 {
            self.0 = Box::default();
            return;
        }
        let old = std::mem::take(&mut self.0);
        let mut out = Vec::with_capacity(old.len().max(HEADER) - (end - start) + with.len());
        if old.is_empty() {
            out.extend_from_slice(&[0; HEADER]);
        } else {
            out.extend_from_slice(&old[..start]);
        }
        out.extend_from_slice(with);
        out.extend_from_slice(old.get(end..).unwrap_or(&[]));
        Packed::set_count(&mut out, n);
        self.0 = out.into_boxed_slice();
    }

    /// Adds a member that isn't there, in order.
    fn insert(&mut self, member: &[u8], score: f64) {
        let at = self
            .entries()
            .find(|&(_, _, s, m)| !(s < score || (s == score && m < member)))
            .map_or(self.0.len().max(HEADER), |(start, ..)| start);
        let mut entry =
            Vec::with_capacity(score_len(score) + varint_len(member.len()) + member.len());
        put_score(&mut entry, score);
        put_varint(&mut entry, member.len());
        entry.extend_from_slice(member);
        let n = self.len() + 1;
        self.splice(at, at, &entry, n);
    }

    fn to_tree(&self) -> Tree {
        let mut t = Tree::default();
        for (_, _, score, m) in self.entries() {
            t.upsert(m, score);
        }
        t
    }
}

/// A sorted set: members with `f64` scores, ordered by (score, member).
/// Small ones are packed; one that passes `zset-max-listpack-entries`
/// (128) or gets a member longer than `zset-max-listpack-value` (64)
/// becomes a tree and never goes back. 16 bytes, so `Value` holds it
/// without another box.
#[derive(Debug, Clone)]
pub struct ZSet(Repr);

#[derive(Debug, Clone)]
enum Repr {
    Packed(Packed),
    Tree(Box<Tree>),
}

impl Default for ZSet {
    fn default() -> Self {
        ZSet(Repr::Packed(Packed::default()))
    }
}

impl ZSet {
    pub fn len(&self) -> usize {
        match &self.0 {
            Repr::Packed(p) => p.len(),
            Repr::Tree(t) => t.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_packed(&self) -> bool {
        matches!(self.0, Repr::Packed(_))
    }

    /// The name `OBJECT ENCODING` reports.
    pub fn encoding(&self) -> &'static str {
        match self.0 {
            Repr::Packed(_) => "listpack",
            Repr::Tree(_) => "skiplist",
        }
    }

    /// Bytes of the packed buffer; `None` for a tree.
    pub fn packed_bytes(&self) -> Option<usize> {
        match &self.0 {
            Repr::Packed(p) => Some(p.0.len()),
            Repr::Tree(_) => None,
        }
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        match &self.0 {
            Repr::Packed(p) => p.find(member).map(|s| s.score),
            Repr::Tree(t) => t.score(member),
        }
    }

    /// Inserts or updates a member. Returns true if it was new.
    pub fn insert(&mut self, member: Vec<u8>, score: f64) -> bool {
        self.upsert(&member, score)
    }

    /// Inserts or updates a member; returns true if it was new.
    pub fn upsert(&mut self, member: &[u8], score: f64) -> bool {
        debug_assert!(!score.is_nan());
        // Treat -0 and 0 as the same score.
        let score = if score == 0.0 { 0.0 } else { score };
        if let Repr::Packed(p) = &mut self.0 {
            match p.find(member) {
                Some(spot) => {
                    if spot.score != score {
                        let n = p.len() - 1;
                        p.splice(spot.start, spot.end, &[], n);
                        p.insert(member, score);
                    }
                    return false;
                }
                None => {
                    let lim = crate::limits::get();
                    if p.len() < lim.zset_entries && member.len() <= lim.zset_value {
                        p.insert(member, score);
                        return true;
                    }
                    self.0 = Repr::Tree(Box::new(p.to_tree()));
                }
            }
        }
        match &mut self.0 {
            Repr::Tree(t) => t.upsert(member, score),
            Repr::Packed(_) => unreachable!(),
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match &mut self.0 {
            Repr::Packed(p) => match p.find(member) {
                Some(spot) => {
                    let n = p.len() - 1;
                    p.splice(spot.start, spot.end, &[], n);
                    true
                }
                None => false,
            },
            Repr::Tree(t) => t.remove(member),
        }
    }

    /// One ZSCAN call; see [`Table::scan`]. A packed set comes back whole.
    pub fn scan(&self, cursor: u64, count: usize) -> (Vec<(&[u8], f64)>, u64) {
        match &self.0 {
            Repr::Packed(p) => (p.all(), 0),
            Repr::Tree(t) => t.scan(cursor, count),
        }
    }

    /// Member `i` of `0..len` in storage order (not necessarily score
    /// order), for random picks.
    pub fn at(&self, i: usize) -> (&[u8], f64) {
        match &self.0 {
            Repr::Packed(p) => p.all()[i],
            Repr::Tree(t) => t.at(i),
        }
    }

    /// A random member, given a random number.
    pub fn random(&self, r: u64) -> Option<(&[u8], f64)> {
        if self.is_empty() {
            return None;
        }
        Some(self.at((r % self.len() as u64) as usize))
    }

    /// 0-based position in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        match &self.0 {
            Repr::Packed(p) => p.find(member).map(|s| s.index),
            Repr::Tree(t) => t.rank(member),
        }
    }

    /// All members in ascending order.
    pub fn iter(&self) -> Iter<'_> {
        self.range(0..self.len())
    }

    /// Members at positions `r` (0-based, ascending), clamped to the set.
    pub fn range(&self, r: Range<usize>) -> Iter<'_> {
        match &self.0 {
            Repr::Packed(p) => {
                let all = p.all();
                let end = r.end.min(all.len());
                Iter {
                    front: r.start.min(end),
                    back: end,
                    src: Src::Packed(all),
                }
            }
            Repr::Tree(t) => t.range(r),
        }
    }

    fn seek(&self, go: impl Fn(f64, &[u8]) -> bool) -> usize {
        match &self.0 {
            Repr::Packed(p) => p.seek(go),
            Repr::Tree(t) => t.seek(go),
        }
    }

    /// Positions of the members with `min <= score <= max` (honoring
    /// exclusivity).
    pub fn score_span(&self, min: Bound, max: Bound) -> Range<usize> {
        let start = self.seek(|s, _| !min.admits_from_below(s));
        let end = self.seek(|s, _| max.admits_from_above(s));
        start..end.max(start)
    }

    /// Positions of the members between `min` and `max` by name. Meant for
    /// sets whose members all share one score (as upstream, the result is
    /// unspecified otherwise).
    pub fn lex_span(&self, min: &LexBound, max: &LexBound) -> Range<usize> {
        let start = self.seek(|_, m| !min.admits_from_below(m));
        let end = self.seek(|_, m| max.admits_from_above(m));
        start..end.max(start)
    }

    /// Members with `min <= score <= max`, ascending.
    pub fn range_by_score(&self, min: Bound, max: Bound) -> Iter<'_> {
        self.range(self.score_span(min, max))
    }

    /// Same as [`range_by_score`](Self::range_by_score) but descending.
    pub fn rev_range_by_score(&self, min: Bound, max: Bound) -> std::iter::Rev<Iter<'_>> {
        self.range_by_score(min, max).rev()
    }

    /// Members between `min` and `max` by name, ascending.
    pub fn range_by_lex(&self, min: &LexBound, max: &LexBound) -> Iter<'_> {
        self.range(self.lex_span(min, max))
    }

    /// Same as [`range_by_lex`](Self::range_by_lex) but descending.
    pub fn rev_range_by_lex(&self, min: &LexBound, max: &LexBound) -> std::iter::Rev<Iter<'_>> {
        self.range_by_lex(min, max).rev()
    }

    /// Removes the members at positions `r`; returns how many.
    pub fn remove_range(&mut self, r: Range<usize>) -> usize {
        match &mut self.0 {
            Repr::Packed(p) => {
                let n = p.len();
                let end = r.end.min(n);
                let start = r.start.min(end);
                if start == end {
                    return 0;
                }
                let (from, to) = (p.offset(start), p.offset(end));
                p.splice(from, to, &[], n - (end - start));
                end - start
            }
            Repr::Tree(t) => t.remove_range(r),
        }
    }

    pub fn pop_min(&mut self) -> Option<(Vec<u8>, f64)> {
        let (m, s) = self.range(0..1).next().map(|(m, s)| (m.to_vec(), s))?;
        self.remove(&m);
        Some((m, s))
    }

    pub fn pop_max(&mut self) -> Option<(Vec<u8>, f64)> {
        let last = self.len().checked_sub(1)?;
        let (m, s) = self
            .range(last..last + 1)
            .next()
            .map(|(m, s)| (m.to_vec(), s))?;
        self.remove(&m);
        Some((m, s))
    }
}

/// Members of a position range, in ascending order (or reversed). In a
/// tree it walks a leaf at a time, finding each leaf in O(log n).
pub struct Iter<'a> {
    front: usize,
    back: usize,
    src: Src<'a>,
}

enum Src<'a> {
    Tree {
        set: &'a Tree,
        front_leaf: &'a [Entry],
        back_leaf: &'a [Entry],
    },
    /// A packed set's entries, decoded once.
    Packed(Vec<(&'a [u8], f64)>),
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.front += 1;
        match &mut self.src {
            Src::Packed(all) => Some(all[self.front - 1]),
            Src::Tree {
                set, front_leaf, ..
            } => {
                if front_leaf.is_empty() {
                    let (leaf, off) = set.leaf_at(self.front - 1);
                    *front_leaf = &leaf[off..];
                }
                let (e, rest) = front_leaf.split_first()?;
                *front_leaf = rest;
                Some((&e.member, e.score))
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for Iter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        match &mut self.src {
            Src::Packed(all) => Some(all[self.back]),
            Src::Tree { set, back_leaf, .. } => {
                if back_leaf.is_empty() {
                    let (leaf, off) = set.leaf_at(self.back);
                    *back_leaf = &leaf[..=off];
                }
                let (e, rest) = back_leaf.split_last()?;
                *back_leaf = rest;
                Some((&e.member, e.score))
            }
        }
    }
}

impl ExactSizeIterator for Iter<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(value: f64, exclusive: bool) -> Bound {
        Bound { value, exclusive }
    }

    fn members<'a>(it: impl Iterator<Item = (&'a [u8], f64)>) -> Vec<String> {
        it.map(|(m, _)| String::from_utf8_lossy(m).into_owned())
            .collect()
    }

    #[test]
    fn orders_by_score_then_member() {
        let mut z = ZSet::default();
        assert!(z.insert(b"b".to_vec(), 2.0));
        assert!(z.insert(b"a".to_vec(), 2.0));
        assert!(z.insert(b"c".to_vec(), 1.0));
        assert!(!z.insert(b"c".to_vec(), 3.0));
        assert_eq!(members(z.iter()), ["a", "b", "c"]);
        assert_eq!(z.rank(b"c"), Some(2));
        assert_eq!(z.rank(b"x"), None);
        assert!(z.remove(b"a"));
        assert_eq!(z.len(), 2);
    }

    #[test]
    fn matches_a_sorted_model() {
        model_check(500, 50, 20_000, 97);
    }

    /// The same, packed all the way (a limit above the member count).
    #[test]
    fn matches_a_sorted_model_packed() {
        crate::limits::set(crate::limits::Limits {
            zset_entries: 1000,
            ..Default::default()
        });
        model_check(500, 50, 20_000, 7);
        let mut z = ZSet::default();
        z.insert(b"a".to_vec(), 1.0);
        assert!(z.is_packed());
    }

    #[test]
    fn packed_scores_round_trip() {
        let scores = [
            0.0,
            1.0,
            -1.0,
            63.0,
            64.0,
            -64.0,
            -65.0,
            1.5,
            -2.5,
            0.1,
            1e300,
            -1e300,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            9007199254740991.0,
            -9007199254740991.0,
            9007199254740992.0,
            -9007199254740992.0,
            1700000000123.0,
        ];
        for s in scores {
            let mut buf = Vec::new();
            put_score(&mut buf, s);
            assert_eq!(buf.len(), score_len(s), "{s}");
            let mut pos = 0;
            assert_eq!(get_score(&buf, &mut pos), s);
            assert_eq!(pos, buf.len());
        }
        let mut z = ZSet::default();
        for (i, s) in scores.iter().enumerate() {
            z.insert(format!("m{i}").into_bytes(), *s);
        }
        let got: Vec<f64> = z.iter().map(|(_, s)| s).collect();
        let mut want = scores.to_vec();
        want.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(got, want);
    }

    #[test]
    fn converts_at_the_limits() {
        crate::limits::set(crate::limits::Limits {
            zset_entries: 3,
            zset_value: 4,
            ..Default::default()
        });
        let mut z = ZSet::default();
        for (m, s) in [("c", 3.0), ("a", 1.0), ("b", 2.0)] {
            z.insert(m.as_bytes().to_vec(), s);
        }
        assert_eq!(z.encoding(), "listpack");
        z.insert(b"b".to_vec(), 9.0);
        assert_eq!(members(z.iter()), ["a", "c", "b"]);
        assert_eq!(z.remove_range(0..2), 2);
        assert_eq!(members(z.iter()), ["b"]);
        z.insert(b"abcd".to_vec(), 0.0);
        assert_eq!(z.encoding(), "listpack");
        z.insert(b"abcde".to_vec(), 0.0);
        assert_eq!(z.encoding(), "skiplist", "member past the length limit");
        assert_eq!(members(z.iter()), ["abcd", "abcde", "b"]);
        z.remove(b"abcde");
        assert_eq!(z.encoding(), "skiplist", "never converts back");
        let mut z = ZSet::default();
        for i in 0..4 {
            z.insert(vec![b'a' + i], i as f64);
        }
        assert_eq!(z.encoding(), "skiplist", "past the entries limit");
        assert_eq!(z.pop_max(), Some((b"d".to_vec(), 3.0)));
        assert_eq!(z.pop_min(), Some((b"a".to_vec(), 0.0)));
    }

    /// Big enough for a root, a level of inner nodes and leaves.
    #[test]
    fn matches_a_sorted_model_deep() {
        model_check(10_000, 1_000_000, 50_000, 4_999);
    }

    /// Random inserts, updates and removals over `members` names and
    /// `scores` distinct scores, checked against a sorted Vec every
    /// `every` steps.
    fn model_check(members: u64, scores: u64, steps: usize, every: usize) {
        let mut z = ZSet::default();
        let mut model: Vec<(f64, Vec<u8>)> = Vec::new();
        let mut seed = 0x9e3779b97f4a7c15u64;
        let mut rnd = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for step in 0..steps {
            let member = format!("m{}", rnd(members)).into_bytes();
            let score = rnd(scores) as f64;
            let pos = model.iter().position(|(_, m)| *m == member);
            // Grow for the first half, then shrink.
            if rnd(4) == 0 || (step > steps / 2 && rnd(3) != 0) {
                assert_eq!(z.remove(&member), pos.is_some());
                if let Some(p) = pos {
                    model.remove(p);
                }
            } else {
                assert_eq!(z.insert(member.clone(), score), pos.is_none());
                if let Some(p) = pos {
                    model.remove(p);
                }
                let at = model.partition_point(|(s, m)| (*s, m) < (score, &member));
                model.insert(at, (score, member));
            }
            if step % every == 0 {
                let got: Vec<(f64, Vec<u8>)> = z.iter().map(|(m, s)| (s, m.to_vec())).collect();
                assert_eq!(got, model);
                let back: Vec<(f64, Vec<u8>)> =
                    z.iter().rev().map(|(m, s)| (s, m.to_vec())).collect();
                assert!(back.iter().rev().eq(model.iter()));
                for (i, (_, m)) in model.iter().enumerate().step_by(model.len() / 200 + 1) {
                    assert_eq!(z.rank(m), Some(i));
                }
                if !model.is_empty() {
                    let a = rnd(model.len() as u64) as usize;
                    let b = a + rnd(10) as usize;
                    let got: Vec<&[u8]> = z.range(a..b).map(|(m, _)| m).collect();
                    let want: Vec<&[u8]> = model[a..b.min(model.len())]
                        .iter()
                        .map(|(_, m)| m.as_slice())
                        .collect();
                    assert_eq!(got, want);
                    let (lo, hi) = (rnd(scores) as f64, rnd(scores) as f64);
                    let span = z.score_span(
                        Bound {
                            value: lo,
                            exclusive: false,
                        },
                        Bound {
                            value: hi,
                            exclusive: true,
                        },
                    );
                    let want = model.iter().filter(|(s, _)| *s >= lo && *s < hi).count();
                    assert_eq!(span.len(), want);
                }
            }
        }
        while let Some((m, _)) = z.pop_min() {
            assert_eq!(m, model.remove(0).1);
        }
        assert!(model.is_empty() && z.is_empty());
    }

    #[test]
    fn score_ranges() {
        let mut z = ZSet::default();
        for (m, s) in [("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 4.0)] {
            z.insert(m.as_bytes().to_vec(), s);
        }
        let inf = f64::INFINITY;
        assert_eq!(
            members(z.range_by_score(b(2.0, false), b(3.0, false))),
            ["b", "c"]
        );
        assert_eq!(
            members(z.range_by_score(b(2.0, true), b(inf, false))),
            ["c", "d"]
        );
        assert_eq!(
            members(z.rev_range_by_score(b(-inf, false), b(3.0, true))),
            ["b", "a"]
        );
        assert_eq!(z.pop_min().unwrap().0, b"a");
        assert_eq!(z.pop_max().unwrap().0, b"d");
    }
}
