use nameokv_protocol::Frame;

use super::{
    Args, fmt_f64, index_range, lookup, lookup_or_create, not_float, not_integer, not_positive,
    parse_f64, parse_i64, syntax_error,
};
use crate::db::{Store, Value};
use crate::zset::{Bound, ZSet};

fn new_zset() -> Value {
    Value::ZSet(ZSet::default())
}

fn score_reply(score: f64) -> Frame {
    Frame::Bulk(fmt_f64(score))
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

/// `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]`
pub(super) fn zadd(s: &mut Store, a: &Args) -> Frame {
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
        if z.insert(member.clone(), new) {
            added += 1;
        } else if old != Some(new) {
            changed += 1;
        }
        incr_result = Some(new);
    }
    s.remove_if_empty(&a[1]);
    if incr {
        incr_result.map_or(Frame::Null, score_reply)
    } else {
        Frame::Integer(if ch { added + changed } else { added })
    }
}

pub(super) fn zincrby(s: &mut Store, a: &Args) -> Frame {
    let Some(delta) = parse_f64(&a[2]) else {
        return not_float();
    };
    let z = tri!(lookup_or_create(s, &a[1], Value::as_zset_mut, new_zset));
    let new = z.score(&a[3]).unwrap_or(0.0) + delta;
    if new.is_nan() {
        s.remove_if_empty(&a[1]);
        return Frame::error("ERR resulting score is not a number (NaN)");
    }
    z.insert(a[3].clone(), new);
    score_reply(new)
}

pub(super) fn zscore(s: &mut Store, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_zset_mut)).and_then(|z| z.score(&a[2])) {
        Some(score) => score_reply(score),
        None => Frame::Null,
    }
}

pub(super) fn zmscore(s: &mut Store, a: &Args) -> Frame {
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

pub(super) fn zrem(s: &mut Store, a: &Args) -> Frame {
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let removed = a[2..].iter().filter(|m| z.remove(m)).count();
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

pub(super) fn zcard(s: &mut Store, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_zset_mut)).map_or(0, |z| z.len());
    Frame::Integer(len as i64)
}

pub(super) fn zcount(s: &mut Store, a: &Args) -> Frame {
    let (Some(min), Some(max)) = (parse_bound(&a[2]), parse_bound(&a[3])) else {
        return bad_bound();
    };
    let count = tri!(lookup(s, &a[1], Value::as_zset_mut))
        .map_or(0, |z| z.range_by_score(min, max).count());
    Frame::Integer(count as i64)
}

/// `ZRANK`/`ZREVRANK key member [WITHSCORE]`.
pub(super) fn zrank(s: &mut Store, a: &Args, rev: bool) -> Frame {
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

/// A parsed range request shared by `ZRANGE` and its legacy variants.
struct RangeQuery<'a> {
    start: &'a [u8],
    stop: &'a [u8],
    by_score: bool,
    rev: bool,
    limit: Option<(i64, i64)>,
    with_scores: bool,
}

fn run_range(s: &mut Store, key: &[u8], q: RangeQuery) -> Frame {
    if q.limit.is_some() && !q.by_score {
        return Frame::error(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        );
    }
    let items: Vec<(Vec<u8>, f64)> = if q.by_score {
        // With REV the arguments come as `max min`.
        let (min_raw, max_raw) = if q.rev {
            (q.stop, q.start)
        } else {
            (q.start, q.stop)
        };
        let (Some(min), Some(max)) = (parse_bound(min_raw), parse_bound(max_raw)) else {
            return bad_bound();
        };
        let Some(z) = tri!(lookup(s, key, Value::as_zset_mut)) else {
            return Frame::Array(vec![]);
        };
        let (offset, count) = q.limit.unwrap_or((0, -1));
        if offset < 0 {
            return Frame::Array(vec![]);
        }
        let count = if count < 0 {
            usize::MAX
        } else {
            count as usize
        };
        let it: Box<dyn Iterator<Item = (&[u8], f64)>> = if q.rev {
            Box::new(z.rev_range_by_score(min, max))
        } else {
            Box::new(z.range_by_score(min, max))
        };
        it.skip(offset as usize)
            .take(count)
            .map(|(m, sc)| (m.to_vec(), sc))
            .collect()
    } else {
        let (Some(start), Some(stop)) = (parse_i64(q.start), parse_i64(q.stop)) else {
            return not_integer();
        };
        let Some(z) = tri!(lookup(s, key, Value::as_zset_mut)) else {
            return Frame::Array(vec![]);
        };
        let Some((from, to)) = index_range(start, stop, z.len()) else {
            return Frame::Array(vec![]);
        };
        let it: Box<dyn Iterator<Item = (&[u8], f64)>> = if q.rev {
            Box::new(z.iter().rev())
        } else {
            Box::new(z.iter())
        };
        it.skip(from)
            .take(to - from + 1)
            .map(|(m, sc)| (m.to_vec(), sc))
            .collect()
    };

    let mut out = Vec::with_capacity(items.len() * if q.with_scores { 2 } else { 1 });
    for (member, score) in items {
        out.push(Frame::Bulk(member));
        if q.with_scores {
            out.push(score_reply(score));
        }
    }
    Frame::Array(out)
}

/// Parses trailing `LIMIT offset count`, `WITHSCORES` and, for `ZRANGE`,
/// `BYSCORE`/`REV`.
fn parse_range_options(opts: &Args, q: &mut RangeQuery, modern: bool) -> Result<(), Frame> {
    let mut i = 0;
    while i < opts.len() {
        match opts[i].to_ascii_uppercase().as_slice() {
            b"WITHSCORES" => q.with_scores = true,
            b"BYSCORE" if modern => q.by_score = true,
            b"REV" if modern => q.rev = true,
            b"LIMIT" => {
                let (Some(off), Some(cnt)) = (opts.get(i + 1), opts.get(i + 2)) else {
                    return Err(syntax_error());
                };
                match (parse_i64(off), parse_i64(cnt)) {
                    (Some(off), Some(cnt)) => q.limit = Some((off, cnt)),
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

/// `ZRANGE key start stop [BYSCORE] [REV] [LIMIT offset count] [WITHSCORES]`
pub(super) fn zrange(s: &mut Store, a: &Args) -> Frame {
    let mut q = RangeQuery {
        start: &a[2],
        stop: &a[3],
        by_score: false,
        rev: false,
        limit: None,
        with_scores: false,
    };
    tri!(parse_range_options(&a[4..], &mut q, true));
    run_range(s, &a[1], q)
}

/// `ZREVRANGE`, `ZRANGEBYSCORE` and `ZREVRANGEBYSCORE`.
pub(super) fn zrange_legacy(s: &mut Store, a: &Args, by_score: bool, rev: bool) -> Frame {
    let mut q = RangeQuery {
        start: &a[2],
        stop: &a[3],
        by_score,
        rev,
        limit: None,
        with_scores: false,
    };
    tri!(parse_range_options(&a[4..], &mut q, false));
    if !by_score && q.limit.is_some() {
        return syntax_error();
    }
    run_range(s, &a[1], q)
}

/// `ZPOPMIN`/`ZPOPMAX key [count]`.
pub(super) fn zpop(s: &mut Store, a: &Args, max: bool) -> Frame {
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
    s.remove_if_empty(&a[1]);
    Frame::Array(out)
}

pub(super) fn zremrangebyscore(s: &mut Store, a: &Args) -> Frame {
    let (Some(min), Some(max)) = (parse_bound(&a[2]), parse_bound(&a[3])) else {
        return bad_bound();
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let doomed: Vec<Vec<u8>> = z
        .range_by_score(min, max)
        .map(|(m, _)| m.to_vec())
        .collect();
    for m in &doomed {
        z.remove(m);
    }
    s.remove_if_empty(&a[1]);
    Frame::Integer(doomed.len() as i64)
}

pub(super) fn zremrangebyrank(s: &mut Store, a: &Args) -> Frame {
    let (Some(start), Some(stop)) = (parse_i64(&a[2]), parse_i64(&a[3])) else {
        return not_integer();
    };
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return Frame::Integer(0);
    };
    let Some((from, to)) = index_range(start, stop, z.len()) else {
        return Frame::Integer(0);
    };
    let doomed: Vec<Vec<u8>> = z
        .iter()
        .skip(from)
        .take(to - from + 1)
        .map(|(m, _)| m.to_vec())
        .collect();
    for m in &doomed {
        z.remove(m);
    }
    s.remove_if_empty(&a[1]);
    Frame::Integer(doomed.len() as i64)
}
