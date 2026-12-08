//! Sorted set: members with `f64` scores, ordered by (score, member).

use std::hash::{BuildHasher, RandomState};
use std::ops::Range;
use std::sync::Arc;

use hashbrown::HashTable;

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

/// A sorted set: a B+tree ordered by (score, member) whose inner nodes
/// record subtree sizes, so ranks and positions are O(log n) lookups, plus
/// a hash index from member to score.
#[derive(Debug, Clone)]
pub struct ZSet {
    root: Kids,
    index: HashTable<(Arc<[u8]>, f64)>,
    hasher: RandomState,
}

impl Default for ZSet {
    fn default() -> Self {
        ZSet {
            root: Kids::Leaf(Vec::new()),
            index: HashTable::new(),
            hasher: RandomState::new(),
        }
    }
}

impl ZSet {
    /// How many leading entries satisfy `go`, which must hold for a prefix
    /// of the set.
    fn seek(&self, go: impl Fn(&Entry) -> bool) -> usize {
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

    fn hash(&self, member: &[u8]) -> u64 {
        self.hasher.hash_one(member)
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.index
            .find(self.hash(member), |(m, _)| **m == *member)
            .map(|(_, s)| *s)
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
        let hash = self.hash(member);
        let hasher = &self.hasher;
        match self.index.entry(
            hash,
            |(m, _)| **m == *member,
            |(m, _)| hasher.hash_one(&**m),
        ) {
            hashbrown::hash_table::Entry::Occupied(mut o) => {
                let old = o.get().1;
                if old != score {
                    o.get_mut().1 = score;
                    let mut e = self.root.remove(old, member);
                    e.score = score;
                    // The root can't shrink here: the entry goes straight
                    // back in.
                    self.tree_insert(e);
                }
                false
            }
            hashbrown::hash_table::Entry::Vacant(v) => {
                let member: Arc<[u8]> = member.into();
                v.insert((member.clone(), score));
                self.tree_insert(Entry { score, member });
                true
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        let hash = self.hash(member);
        match self.index.find_entry(hash, |(m, _)| **m == *member) {
            Ok(o) => {
                let ((_, score), _) = o.remove();
                self.tree_remove(score, member);
                true
            }
            Err(_) => false,
        }
    }

    /// 0-based position in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        Some(self.seek(|e| less(e, score, member)))
    }

    /// All members in ascending order.
    pub fn iter(&self) -> Iter<'_> {
        self.range(0..self.len())
    }

    /// Members at positions `r` (0-based, ascending), clamped to the set.
    pub fn range(&self, r: Range<usize>) -> Iter<'_> {
        let end = r.end.min(self.len());
        Iter {
            set: self,
            front: r.start.min(end),
            back: end,
            front_leaf: &[],
            back_leaf: &[],
        }
    }

    /// Positions of the members with `min <= score <= max` (honoring
    /// exclusivity).
    pub fn score_span(&self, min: Bound, max: Bound) -> Range<usize> {
        let start = self.seek(|e| !min.admits_from_below(e.score));
        let end = self.seek(|e| max.admits_from_above(e.score));
        start..end.max(start)
    }

    /// Positions of the members between `min` and `max` by name. Meant for
    /// sets whose members all share one score (as upstream, the result is
    /// unspecified otherwise).
    pub fn lex_span(&self, min: &LexBound, max: &LexBound) -> Range<usize> {
        let start = self.seek(|e| !min.admits_from_below(&e.member));
        let end = self.seek(|e| max.admits_from_above(&e.member));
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

    pub fn pop_min(&mut self) -> Option<(Vec<u8>, f64)> {
        let first = self.range_entries(0..1).next()?.member.clone();
        self.pop(&first)
    }

    pub fn pop_max(&mut self) -> Option<(Vec<u8>, f64)> {
        let last = self.len().checked_sub(1)?;
        let m = self.range_entries(last..last + 1).next()?.member.clone();
        self.pop(&m)
    }

    fn pop(&mut self, member: &[u8]) -> Option<(Vec<u8>, f64)> {
        let score = self.score(member)?;
        self.remove(member);
        Some((member.to_vec(), score))
    }
}

/// Members of a position range, in ascending order (or reversed). Walks a
/// leaf at a time, finding each leaf in O(log n).
pub struct Iter<'a> {
    set: &'a ZSet,
    front: usize,
    back: usize,
    front_leaf: &'a [Entry],
    back_leaf: &'a [Entry],
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a [u8], f64);

    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        if self.front_leaf.is_empty() {
            let (leaf, off) = self.set.leaf_at(self.front);
            self.front_leaf = &leaf[off..];
        }
        self.front += 1;
        let (e, rest) = self.front_leaf.split_first()?;
        self.front_leaf = rest;
        Some((&e.member, e.score))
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
        if self.back_leaf.is_empty() {
            let (leaf, off) = self.set.leaf_at(self.back - 1);
            self.back_leaf = &leaf[..=off];
        }
        self.back -= 1;
        let (e, rest) = self.back_leaf.split_last()?;
        self.back_leaf = rest;
        Some((&e.member, e.score))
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
