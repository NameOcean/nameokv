use nameokv_protocol::Frame;

use std::collections::HashMap;

use super::{
    Args, delete, index_range, lookup, lookup_or_create, not_float, not_integer, not_positive,
    note_if_missing, parse_f64, parse_i64, random_below, replace, syntax_error, wrong_type,
};
use crate::db::{Entry, Keys, Value};
use crate::notify;
use crate::zset::{Bound, LexBound, ZSet};

fn new_zset() -> Value {
    Value::ZSet(ZSet::default())
}

/// The event of a removal from the sorted set at `key`, if any.
fn note_removed(removed: usize, name: &'static str, key: &[u8]) {
    if removed > 0 {
        notify::event(notify::ZSET, name, key);
    }
}

/// A score: a RESP3 double, a bulk string in RESP2.
fn score_reply(score: f64) -> Frame {
    Frame::Double(score)
}

/// Parses a score range end: `1.5`, `(1.5` (exclusive), `-inf`, `+inf`.
fn parse_bound(raw: &[u8]) -> Option<Bound> {
    let (exclusive, rest) = match raw.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, raw),
    };
    parse_f64(rest).map(|value| Bound { value, exclusive })
}

fn bad_bound() -> Frame {
    Frame::error("ERR min or max is not a float")
}

fn bad_lex_bound() -> Frame {
    Frame::error("ERR min or max not valid string range item")
}

/// `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]`
pub(super) fn zadd(s: &mut dyn Keys, a: &Args) -> Frame {
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    let mut i = 2;
    while i < a.len() {
        match a[i].to_ascii_uppercase().as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            b"CH" => ch = true,
            b"INCR" => incr = true,
            _ => break,
        }
        i += 1;
    }
    let pairs = &a[i..];
    if pairs.is_empty() || pairs.len() % 2 != 0 {
        return syntax_error();
    }
    if nx && xx {
        return Frame::error("ERR XX and NX options at the same time are not compatible");
    }
    if (gt && lt) || (nx && (gt || lt)) {
        return Frame::error("ERR GT, LT, and/or NX options at the same time are not compatible");
    }
    if incr && pairs.len() != 2 {
        return Frame::error("ERR INCR option supports a single increment-element pair");
    }
    let mut parsed = Vec::with_capacity(pairs.len() / 2);
    for pair in pairs.chunks_exact(2) {
        let Some(score) = parse_f64(&pair[0]) else {
            return not_float();
        };
        parsed.push((score, &pair[1]));
    }

    // Don't create the key if nothing could be added to it.
    if xx && tri!(lookup(s, &a[1], Value::as_zset_mut)).is_none() {
        return if incr { Frame::Null } else { Frame::Integer(0) };
    }
    let z = tri!(lookup_or_create(s, &a[1], Value::as_zset_mut, new_zset));
    let (mut added, mut changed) = (0, 0);
    let mut incr_result = None;
    for (score, member) in parsed {
        let old = z.score(member);
        let new = match (incr, old) {
            (true, Some(old)) => old + score,
            _ => score,
        };
        if new.is_nan() {
            s.remove_if_empty(&a[1]);
            return Frame::error("ERR resulting score is not a number (NaN)");
        }
        let skip = match old {
            Some(old) => nx || (gt && new <= old) || (lt && new >= old),
            None => xx,
        };
        if skip {
            continue;
        }
        if z.upsert(member, new) {
            added += 1;
        } else if old != Some(new) {
            changed += 1;
        }
        incr_result = Some(new);
    }
    if added + changed > 0 {
        let name = if incr { "zincr" } else { "zadd" };
        notify::event(notify::ZSET, name, &a[1]);
    }
    s.remove_if_empty(&a[1]);
    if incr {
        incr_result.map_or(Frame::Null, score_reply)
    } else {
        Frame::Integer(if ch { added + changed } else { added })
    }
}

pub(super) fn zincrby(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(delta) = parse_f64(&a[2]) else {
        return not_float();
    };
    let z = tri!(lookup_or_create(s, &a[1], Value::as_zset_mut, new_zset));
    let old = z.score(&a[3]);
    let new = old.unwrap_or(0.0) + delta;
    if new.is_nan() {
        s.remove_if_empty(&a[1]);
        return Frame::error("ERR resulting score is not a number (NaN)");
    }
    if old != Some(new) {
        z.upsert(&a[3], new);
        notify::event(notify::ZSET, "zincr", &a[1]);
    }
    score_reply(new)
}

pub(super) fn zscore(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_zset_mut)).and_then(|z| z.score(&a[2])) {
        Some(score) => score_reply(score),
        None => Frame::Null,
    }
}

pub(super) fn zmscore(s: &mut dyn Keys, a: &Args) -> Frame {
    let z = tri!(lookup(s, &a[1], Value::as_zset_mut));
    Frame::Array(
        a[2..]
            .iter()
            .map(|m| match z.as_ref().and_then(|z| z.score(m)) {
                Some(score) => score_reply(score),
                None => Frame::Null,
            })
            .collect(),
    )
}

pub(super) fn zrem(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let removed = a[2..].iter().filter(|m| z.remove(m)).count();
    note_removed(removed, "zrem", &a[1]);
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

pub(super) fn zcard(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_zset_mut)).map_or(0, |z| z.len());
    Frame::Integer(len as i64)
}

pub(super) fn zcount(s: &mut dyn Keys, a: &Args) -> Frame {
    let (Some(min), Some(max)) = (parse_bound(&a[2]), parse_bound(&a[3])) else {
        return bad_bound();
    };
    let count =
        tri!(lookup(s, &a[1], Value::as_zset_mut)).map_or(0, |z| z.score_span(min, max).len());
    Frame::Integer(count as i64)
}

/// `ZRANK`/`ZREVRANK key member [WITHSCORE]`.
pub(super) fn zrank(s: &mut dyn Keys, a: &Args, rev: bool) -> Frame {
    let with_score = match a.get(3) {
        None => false,
        Some(opt) if opt.eq_ignore_ascii_case(b"WITHSCORE") => true,
        Some(_) => return syntax_error(),
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return if with_score {
            Frame::NullArray
        } else {
            Frame::Null
        };
    };
    let (Some(rank), Some(score)) = (z.rank(&a[2]), z.score(&a[2])) else {
        return if with_score {
            Frame::NullArray
        } else {
            Frame::Null
        };
    };
    let rank = if rev { z.len() - 1 - rank } else { rank };
    if with_score {
        Frame::Array(vec![Frame::Integer(rank as i64), score_reply(score)])
    } else {
        Frame::Integer(rank as i64)
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum By {
    Rank,
    Score,
    Lex,
}

/// A parsed range request shared by `ZRANGE`, `ZRANGESTORE` and the legacy
/// variants. `None` for `by`/`rev` means the option may still be given.
struct RangeQuery<'a> {
    start: &'a [u8],
    stop: &'a [u8],
    by: Option<By>,
    rev: Option<bool>,
    limit: Option<(i64, i64)>,
    with_scores: bool,
}

impl<'a> RangeQuery<'a> {
    fn new(start: &'a [u8], stop: &'a [u8], by: Option<By>, rev: Option<bool>) -> Self {
        RangeQuery {
            start,
            stop,
            by,
            rev,
            limit: None,
            with_scores: false,
        }
    }

    /// Parses trailing `BYSCORE|BYLEX`, `REV`, `LIMIT offset count` and
    /// `WITHSCORES` (not for the `STORE` form). An option fixed by the
    /// command itself, or given twice, is a syntax error.
    fn parse_options(&mut self, opts: &Args, store: bool) -> Result<(), Frame> {
        let mut i = 0;
        while i < opts.len() {
            match opts[i].to_ascii_uppercase().as_slice() {
                b"WITHSCORES" if !store => self.with_scores = true,
                b"BYSCORE" if self.by.is_none() => self.by = Some(By::Score),
                b"BYLEX" if self.by.is_none() => self.by = Some(By::Lex),
                b"REV" if self.rev.is_none() => self.rev = Some(true),
                b"LIMIT" if i + 2 < opts.len() => {
                    match (parse_i64(&opts[i + 1]), parse_i64(&opts[i + 2])) {
                        (Some(off), Some(cnt)) => self.limit = Some((off, cnt)),
                        _ => return Err(not_integer()),
                    }
                    i += 2;
                }
                _ => return Err(syntax_error()),
            }
            i += 1;
        }
        Ok(())
    }
}

enum Range {
    Rank(i64, i64),
    Score(Bound, Bound),
    Lex(LexBound, LexBound),
}

/// The members (with scores) a range query selects, in reply order.
fn select(s: &mut dyn Keys, key: &[u8], q: &RangeQuery) -> Result<Vec<(Vec<u8>, f64)>, Frame> {
    let by = q.by.unwrap_or(By::Rank);
    let rev = q.rev.unwrap_or(false);
    if q.with_scores && by == By::Lex {
        return Err(Frame::error(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }
    if by == By::Rank && q.limit.is_some_and(|l| l != (0, -1)) {
        return Err(Frame::error(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    // With REV, score and lex ranges come as `max min`.
    let (lo, hi) = if rev && by != By::Rank {
        (q.stop, q.start)
    } else {
        (q.start, q.stop)
    };
    let range = match by {
        By::Rank => match (parse_i64(lo), parse_i64(hi)) {
            (Some(a), Some(b)) => Range::Rank(a, b),
            _ => return Err(not_integer()),
        },
        By::Score => match (parse_bound(lo), parse_bound(hi)) {
            (Some(a), Some(b)) => Range::Score(a, b),
            _ => return Err(bad_bound()),
        },
        By::Lex => match (LexBound::parse(lo), LexBound::parse(hi)) {
            (Some(a), Some(b)) => Range::Lex(a, b),
            _ => return Err(bad_lex_bound()),
        },
    };
    let Some(z) = lookup(s, key, Value::as_zset_mut)? else {
        return Ok(vec![]);
    };
    let (offset, count) = q.limit.unwrap_or((0, -1));
    if offset < 0 {
        return Ok(vec![]);
    }
    // Ascending positions the range covers.
    let span = match &range {
        Range::Rank(start, stop) => {
            let Some((from, to)) = index_range(*start, *stop, z.len()) else {
                return Ok(vec![]);
            };
            if rev {
                z.len() - 1 - to..z.len() - from
            } else {
                from..to + 1
            }
        }
        Range::Score(min, max) => z.score_span(*min, *max),
        Range::Lex(min, max) => z.lex_span(min, max),
    };
    // LIMIT counts in reply order, so with REV from the end.
    let skip = usize::try_from(offset)
        .unwrap_or(usize::MAX)
        .min(span.len());
    let take = usize::try_from(count)
        .unwrap_or(usize::MAX)
        .min(span.len() - skip);
    let window = if rev {
        span.end - skip - take..span.end - skip
    } else {
        span.start + skip..span.start + skip + take
    };
    let items = z.range(window);
    Ok(if rev {
        items.rev().map(|(m, sc)| (m.to_vec(), sc)).collect()
    } else {
        items.map(|(m, sc)| (m.to_vec(), sc)).collect()
    })
}

/// Members, or with scores `[[member, score], ...]` in RESP3 and
/// `[member, score, ...]` in RESP2.
fn members_reply(items: Vec<(Vec<u8>, f64)>, with_scores: bool) -> Frame {
    let mut out = Vec::with_capacity(items.len() * if with_scores { 2 } else { 1 });
    for (member, score) in items {
        out.push(Frame::Bulk(member));
        if with_scores {
            out.push(score_reply(score));
        }
    }
    if with_scores {
        Frame::Pairs(out)
    } else {
        Frame::Array(out)
    }
}

/// Replaces `dst` with a sorted set of `items` (deletes it if empty) and
/// returns the new size.
pub(super) fn store_zset(
    s: &mut dyn Keys,
    dst: &[u8],
    items: impl IntoIterator<Item = (Vec<u8>, f64)>,
    event: &'static str,
) -> Frame {
    let mut z = ZSet::default();
    for (m, sc) in items {
        z.insert(m, sc);
    }
    let len = z.len();
    if len == 0 {
        delete(s, dst);
    } else {
        replace(s, dst, Entry::new(Value::ZSet(z)), notify::ZSET, event);
    }
    Frame::Integer(len as i64)
}

/// `ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]`
pub(super) fn zrange(s: &mut dyn Keys, a: &Args) -> Frame {
    let mut q = RangeQuery::new(&a[2], &a[3], None, None);
    tri!(q.parse_options(&a[4..], false));
    members_reply(tri!(select(s, &a[1], &q)), q.with_scores)
}

/// `ZRANGESTORE dst src min max [BYSCORE|BYLEX] [REV] [LIMIT offset count]`
pub(super) fn zrangestore(s: &mut dyn Keys, a: &Args) -> Frame {
    let mut q = RangeQuery::new(&a[3], &a[4], None, None);
    tri!(q.parse_options(&a[5..], true));
    let items = tri!(select(s, &a[2], &q));
    note_if_missing(s, &a[2]);
    store_zset(s, &a[1], items, "zrangestore")
}

/// `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX` and
/// `ZREVRANGEBYLEX`.
pub(super) fn zrange_legacy(s: &mut dyn Keys, a: &Args, by: By, rev: bool) -> Frame {
    let mut q = RangeQuery::new(&a[2], &a[3], Some(by), Some(rev));
    tri!(q.parse_options(&a[4..], false));
    members_reply(tri!(select(s, &a[1], &q)), q.with_scores)
}

/// `ZPOPMIN`/`ZPOPMAX key [count]`.
pub(super) fn zpop(s: &mut dyn Keys, a: &Args, max: bool) -> Frame {
    let count = match a.get(2) {
        None => 1,
        Some(raw) => match parse_i64(raw) {
            Some(n) if n >= 0 => n as usize,
            Some(_) => return not_positive(),
            None => return not_integer(),
        },
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Array(vec![]);
    };
    let mut out = Vec::new();
    for _ in 0..count {
        let Some((member, score)) = (if max { z.pop_max() } else { z.pop_min() }) else {
            break;
        };
        out.push(Frame::Bulk(member));
        out.push(score_reply(score));
    }
    note_removed(out.len(), if max { "zpopmax" } else { "zpopmin" }, &a[1]);
    s.remove_if_empty(&a[1]);
    // With a count, RESP3 nests each pair; without, it's one flat pair.
    if a.len() > 2 {
        Frame::Pairs(out)
    } else {
        Frame::Array(out)
    }
}

pub(super) fn zremrangebyscore(s: &mut dyn Keys, a: &Args) -> Frame {
    let (Some(min), Some(max)) = (parse_bound(&a[2]), parse_bound(&a[3])) else {
        return bad_bound();
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let removed = z.remove_range(z.score_span(min, max));
    note_removed(removed, "zremrangebyscore", &a[1]);
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

pub(super) fn zremrangebyrank(s: &mut dyn Keys, a: &Args) -> Frame {
    let (Some(start), Some(stop)) = (parse_i64(&a[2]), parse_i64(&a[3])) else {
        return not_integer();
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let Some((from, to)) = index_range(start, stop, z.len()) else {
        return Frame::Integer(0);
    };
    let removed = z.remove_range(from..to + 1);
    note_removed(removed, "zremrangebyrank", &a[1]);
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

fn lex_range(a: &Args) -> Result<(LexBound, LexBound), Frame> {
    match (LexBound::parse(&a[2]), LexBound::parse(&a[3])) {
        (Some(min), Some(max)) => Ok((min, max)),
        _ => Err(bad_lex_bound()),
    }
}

/// `ZLEXCOUNT key min max`
pub(super) fn zlexcount(s: &mut dyn Keys, a: &Args) -> Frame {
    let (min, max) = tri!(lex_range(a));
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    Frame::Integer(z.lex_span(&min, &max).len() as i64)
}

/// `ZREMRANGEBYLEX key min max`
pub(super) fn zremrangebylex(s: &mut dyn Keys, a: &Args) -> Frame {
    let (min, max) = tri!(lex_range(a));
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let removed = z.remove_range(z.lex_span(&min, &max));
    note_removed(removed, "zremrangebylex", &a[1]);
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum SetOp {
    Union,
    Inter,
    Diff,
    /// `ZINTERCARD`: the size of the intersection only.
    InterCard,
}

#[derive(Clone, Copy)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

fn aggregate(how: Aggregate, acc: &mut f64, v: f64) {
    *acc = match how {
        // inf + -inf: upstream makes it 0.
        Aggregate::Sum => nan_to_zero(*acc + v),
        Aggregate::Min => acc.min(v),
        Aggregate::Max => acc.max(v),
    };
}

fn nan_to_zero(v: f64) -> f64 {
    if v.is_nan() { 0.0 } else { v }
}

/// An input of `ZUNION` and friends: a sorted set, or a set whose members
/// all score 1. A missing key is empty.
fn read_input(s: &mut dyn Keys, key: &[u8]) -> Result<HashMap<Vec<u8>, f64>, Frame> {
    Ok(match s.get(key).map(|e| &e.value) {
        None => HashMap::new(),
        Some(Value::ZSet(z)) => z.iter().map(|(m, sc)| (m.to_vec(), sc)).collect(),
        Some(Value::Set(set)) => set.iter().map(|m| (m.into_owned(), 1.0)).collect(),
        Some(_) => return Err(wrong_type()),
    })
}

/// `ZUNION|ZINTER|ZDIFF numkeys key ... [WEIGHTS w ...] [AGGREGATE SUM|MIN|MAX]
/// [WITHSCORES]`, their `STORE` forms (`dst` first, no `WITHSCORES`) and
/// `ZINTERCARD numkeys key ... [LIMIT limit]`.
pub(super) fn zsetop(s: &mut dyn Keys, a: &Args, op: SetOp, store: bool) -> Frame {
    let base = if store { 2 } else { 1 };
    let Some(numkeys) = parse_i64(&a[base]) else {
        return not_integer();
    };
    if numkeys < 1 {
        return Frame::error(format!(
            "ERR at least 1 input key is needed for '{}' command",
            String::from_utf8_lossy(&a[0]).to_ascii_lowercase()
        ));
    }
    let first = base + 1;
    if numkeys as u64 > (a.len() - first) as u64 {
        return syntax_error();
    }
    let n = numkeys as usize;
    // Upstream checks the key types before the options.
    let mut inputs = Vec::with_capacity(n);
    for key in &a[first..first + n] {
        inputs.push(tri!(read_input(s, key)));
        if store {
            note_if_missing(s, key);
        }
    }
    let mut weights = vec![1.0; n];
    let mut how = Aggregate::Sum;
    let mut with_scores = false;
    let mut limit = 0usize;
    let weighted = matches!(op, SetOp::Union | SetOp::Inter);
    let mut j = first + n;
    while j < a.len() {
        let remaining = a.len() - j;
        let opt = a[j].to_ascii_uppercase();
        match opt.as_slice() {
            b"WEIGHTS" if weighted && remaining > n => {
                for (w, raw) in weights.iter_mut().zip(&a[j + 1..=j + n]) {
                    let Some(v) = parse_f64(raw) else {
                        return Frame::error("ERR weight value is not a float");
                    };
                    *w = v;
                }
                j += n;
            }
            b"AGGREGATE" if weighted && remaining >= 2 => {
                how = match a[j + 1].to_ascii_uppercase().as_slice() {
                    b"SUM" => Aggregate::Sum,
                    b"MIN" => Aggregate::Min,
                    b"MAX" => Aggregate::Max,
                    _ => return syntax_error(),
                };
                j += 1;
            }
            b"WITHSCORES" if !store && op != SetOp::InterCard => with_scores = true,
            b"LIMIT" if op == SetOp::InterCard && remaining >= 2 => {
                match parse_i64(&a[j + 1]) {
                    Some(l) if l >= 0 => limit = l as usize,
                    _ => return Frame::error("ERR LIMIT can't be negative"),
                }
                j += 1;
            }
            _ => return syntax_error(),
        }
        j += 1;
    }

    let mut sources: Vec<(HashMap<Vec<u8>, f64>, f64)> = inputs.into_iter().zip(weights).collect();
    if op != SetOp::Diff {
        // Smallest first, as upstream (it decides the order of the sums).
        sources.sort_by_key(|(m, _)| m.len());
    }
    let result: HashMap<Vec<u8>, f64> = match op {
        SetOp::Union => {
            let mut acc: HashMap<Vec<u8>, f64> = HashMap::new();
            for (src, w) in &sources {
                for (m, sc) in src {
                    let v = nan_to_zero(sc * w);
                    match acc.get_mut(m) {
                        Some(old) => aggregate(how, old, v),
                        None => {
                            acc.insert(m.clone(), v);
                        }
                    }
                }
            }
            acc
        }
        SetOp::Inter | SetOp::InterCard => {
            let (head, rest) = sources.split_first().expect("at least one input");
            let mut acc = HashMap::new();
            'members: for (m, sc) in &head.0 {
                let mut score = nan_to_zero(sc * head.1);
                for (src, w) in rest {
                    match src.get(m) {
                        Some(other) => aggregate(how, &mut score, other * w),
                        None => continue 'members,
                    }
                }
                acc.insert(m.clone(), score);
                if op == SetOp::InterCard && limit > 0 && acc.len() >= limit {
                    break;
                }
            }
            acc
        }
        SetOp::Diff => {
            let (head, rest) = sources.split_first_mut().expect("at least one input");
            let mut acc = std::mem::take(&mut head.0);
            acc.retain(|m, _| rest.iter().all(|(src, _)| !src.contains_key(m)));
            acc
        }
    };
    if op == SetOp::InterCard {
        return Frame::Integer(result.len() as i64);
    }
    if store {
        let event = match op {
            SetOp::Union => "zunionstore",
            SetOp::Diff => "zdiffstore",
            SetOp::Inter | SetOp::InterCard => "zinterstore",
        };
        return store_zset(s, &a[1], result, event);
    }
    let mut z = ZSet::default();
    for (m, sc) in result {
        z.insert(m, sc);
    }
    members_reply(
        z.iter().map(|(m, sc)| (m.to_vec(), sc)).collect(),
        with_scores,
    )
}

/// Parses the `count` of `ZRANDMEMBER`/`HRANDFIELD` and the optional
/// `WITHSCORES`/`WITHVALUES` word after it.
pub(super) fn parse_rand_count(a: &Args, with_word: &[u8]) -> Result<Option<(i64, bool)>, Frame> {
    let Some(raw) = a.get(2) else {
        return Ok(None);
    };
    let count = match parse_i64(raw) {
        Some(i64::MIN) => {
            return Err(Frame::error(
                "ERR value is out of range, value must between -9223372036854775807 and \
                 9223372036854775807",
            ));
        }
        Some(n) => n,
        None => return Err(not_integer()),
    };
    let with = match a.get(3) {
        None => false,
        Some(w) if a.len() == 4 && w.eq_ignore_ascii_case(with_word) => true,
        Some(_) => return Err(syntax_error()),
    };
    if with && !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&count) {
        return Err(Frame::error("ERR value is out of range"));
    }
    Ok(Some((count, with)))
}

/// Indexes into `0..len` for a random pick of `count` items: with repeats
/// for a negative count, distinct (at most `len`) for a positive one.
pub(super) fn random_picks(len: usize, count: i64) -> Vec<usize> {
    if len == 0 {
        return vec![];
    }
    if count < 0 {
        return (0..count.unsigned_abs())
            .map(|_| random_below(len))
            .collect();
    }
    let n = count as usize;
    if n >= len {
        // The whole collection, last first (as upstream).
        return (0..len).rev().collect();
    }
    if n * 4 < len {
        // Few picks from many: draw until `n` distinct, without an
        // index array the size of the collection.
        let mut seen = std::collections::HashSet::with_capacity(n);
        let mut out = Vec::with_capacity(n);
        while out.len() < n {
            let i = random_below(len);
            if seen.insert(i) {
                out.push(i);
            }
        }
        return out;
    }
    // Partial Fisher-Yates over the indexes.
    let mut idx: Vec<usize> = (0..len).collect();
    for i in 0..n {
        let j = i + random_below(len - i);
        idx.swap(i, j);
    }
    idx.truncate(n);
    idx
}

/// `ZRANDMEMBER key [count [WITHSCORES]]`
pub(super) fn zrandmember(s: &mut dyn Keys, a: &Args) -> Frame {
    let count = tri!(parse_rand_count(a, b"WITHSCORES"));
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return match count {
            None => Frame::Null,
            Some(_) => Frame::Array(vec![]),
        };
    };
    match count {
        None => Frame::Bulk(z.at(random_below(z.len())).0.to_vec()),
        // The whole set: last first in score order, as upstream.
        Some((count, with_scores)) if count >= z.len() as i64 => members_reply(
            z.iter().rev().map(|(m, sc)| (m.to_vec(), sc)).collect(),
            with_scores,
        ),
        Some((count, with_scores)) => {
            let picks = random_picks(z.len(), count);
            members_reply(
                picks
                    .into_iter()
                    .map(|i| {
                        let (m, score) = z.at(i);
                        (m.to_vec(), score)
                    })
                    .collect(),
                with_scores,
            )
        }
    }
}
