//! Sorted set: members with `f64` scores, ordered by (score, member).

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};

/// An `f64` with a total order, so it can be a `BTreeSet` key. NaN never
/// gets in: commands reject it before inserting.
#[derive(Debug, Clone, Copy)]
pub struct Score(pub f64);

impl PartialEq for Score {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Score {}
impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Score {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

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

#[derive(Debug, Clone, Default)]
pub struct ZSet {
    scores: HashMap<Vec<u8>, f64>,
    order: BTreeSet<(Score, Vec<u8>)>,
}

impl ZSet {
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Inserts or updates a member. Returns true if it was new.
    pub fn insert(&mut self, member: Vec<u8>, score: f64) -> bool {
        debug_assert!(!score.is_nan());
        // Treat -0 and 0 as the same score.
        let score = if score == 0.0 { 0.0 } else { score };
        match self.scores.insert(member.clone(), score) {
            Some(old) => {
                self.order.remove(&(Score(old), member.clone()));
                self.order.insert((Score(score), member));
                false
            }
            None => {
                self.order.insert((Score(score), member));
                true
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove(member) {
            Some(old) => {
                self.order.remove(&(Score(old), member.to_vec()));
                true
            }
            None => false,
        }
    }

    /// 0-based position in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = *self.scores.get(member)?;
        Some(self.order.range(..(Score(score), member.to_vec())).count())
    }

    /// All members in ascending order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        self.order.iter().map(|(s, m)| (m.as_slice(), s.0))
    }

    /// Members with `min <= score <= max` (honoring exclusivity), ascending.
    pub fn range_by_score(&self, min: Bound, max: Bound) -> impl Iterator<Item = (&[u8], f64)> {
        self.order
            .range((Score(min.value), Vec::new())..)
            .map(|(s, m)| (m.as_slice(), s.0))
            .skip_while(move |(_, s)| !min.admits_from_below(*s))
            .take_while(move |(_, s)| max.admits_from_above(*s))
    }

    /// Same as [`range_by_score`](Self::range_by_score) but descending.
    pub fn rev_range_by_score(&self, min: Bound, max: Bound) -> impl Iterator<Item = (&[u8], f64)> {
        self.iter()
            .rev()
            .skip_while(move |(_, s)| !max.admits_from_above(*s))
            .take_while(move |(_, s)| min.admits_from_below(*s))
    }

    /// Members between `min` and `max` by member name, ascending. Meant
    /// for sets whose members all share one score (as upstream, the result
    /// is unspecified otherwise).
    pub fn range_by_lex<'a>(
        &'a self,
        min: &'a LexBound,
        max: &'a LexBound,
    ) -> impl Iterator<Item = (&'a [u8], f64)> + 'a {
        self.iter()
            .skip_while(move |(m, _)| !min.admits_from_below(m))
            .take_while(move |(m, _)| max.admits_from_above(m))
    }

    /// Same as [`range_by_lex`](Self::range_by_lex) but descending.
    pub fn rev_range_by_lex<'a>(
        &'a self,
        min: &'a LexBound,
        max: &'a LexBound,
    ) -> impl Iterator<Item = (&'a [u8], f64)> + 'a {
        self.iter()
            .rev()
            .skip_while(move |(m, _)| !max.admits_from_above(m))
            .take_while(move |(m, _)| min.admits_from_below(m))
    }

    pub fn pop_min(&mut self) -> Option<(Vec<u8>, f64)> {
        let (score, member) = self.order.pop_first()?;
        self.scores.remove(&member);
        Some((member, score.0))
    }

    pub fn pop_max(&mut self) -> Option<(Vec<u8>, f64)> {
        let (score, member) = self.order.pop_last()?;
        self.scores.remove(&member);
        Some((member, score.0))
    }
}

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
