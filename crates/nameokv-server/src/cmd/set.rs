use std::collections::HashSet;

use nameokv_protocol::Frame;

use super::{
    Args, bulk_array, delete, lookup, lookup_or_create, not_integer, not_positive, note_if_missing,
    parse_i64, random_below, replace, syntax_error,
};
use crate::db::{Entry, Keys, Value};
use crate::members::Members;
use crate::notify::{self, SET};

fn new_set() -> Value {
    Value::Set(Members::default())
}

pub(super) fn sadd(s: &mut dyn Keys, a: &Args) -> Frame {
    let set = tri!(lookup_or_create(s, &a[1], Value::as_set_mut, new_set));
    let added = a[2..].iter().filter(|m| set.insert_from(m)).count();
    if added > 0 {
        notify::event(SET, "sadd", &a[1]);
    }
    Frame::Integer(added as i64)
}

pub(super) fn srem(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(set) = tri!(lookup(s, &a[1], Value::as_set_mut)) else {
        return Frame::Integer(0);
    };
    let removed = a[2..].iter().filter(|m| set.remove(m)).count();
    if removed > 0 {
        notify::event(SET, "srem", &a[1]);
    }
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

/// Members as a RESP3 set (an array in RESP2).
fn set_reply(members: impl IntoIterator<Item = Vec<u8>>) -> Frame {
    Frame::Set(members.into_iter().map(Frame::Bulk).collect())
}

pub(super) fn smembers(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_set_mut)) {
        Some(set) => set_reply(set.iter().map(|m| m.into_owned())),
        None => set_reply([]),
    }
}

pub(super) fn sismember(s: &mut dyn Keys, a: &Args) -> Frame {
    let found = tri!(lookup(s, &a[1], Value::as_set_mut)).is_some_and(|set| set.contains(&a[2]));
    Frame::Integer(found as i64)
}

pub(super) fn smismember(s: &mut dyn Keys, a: &Args) -> Frame {
    let set = tri!(lookup(s, &a[1], Value::as_set_mut));
    Frame::Array(
        a[2..]
            .iter()
            .map(|m| Frame::Integer(set.as_ref().is_some_and(|set| set.contains(m)) as i64))
            .collect(),
    )
}

pub(super) fn scard(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_set_mut)).map_or(0, |set| set.len());
    Frame::Integer(len as i64)
}

fn parse_count(a: &Args) -> Result<Option<i64>, Frame> {
    match a.get(2) {
        None => Ok(None),
        Some(raw) => parse_i64(raw).map(Some).ok_or_else(not_integer),
    }
}

fn random_member(set: &Members) -> Option<Vec<u8>> {
    set.random(random_below(set.len().max(1)) as u64)
}

/// `SPOP key [count]`.
pub(super) fn spop(s: &mut dyn Keys, a: &Args) -> Frame {
    let count = tri!(parse_count(a));
    if count.is_some_and(|n| n < 0) {
        return not_positive();
    }
    let Some(set) = tri!(lookup(s, &a[1], Value::as_set_mut)) else {
        return if count.is_some() {
            set_reply([])
        } else {
            Frame::Null
        };
    };
    let reply = match count {
        None => match random_member(set) {
            Some(m) => {
                set.remove(&m);
                Frame::Bulk(m)
            }
            None => Frame::Null,
        },
        Some(n) => {
            let mut popped = Vec::new();
            for _ in 0..n {
                let Some(m) = random_member(set) else { break };
                set.remove(&m);
                popped.push(m);
            }
            set_reply(popped)
        }
    };
    if count != Some(0) {
        notify::event(SET, "spop", &a[1]);
    }
    s.remove_if_empty(&a[1]);
    reply
}

/// `SRANDMEMBER key [count]`: negative count may repeat members.
pub(super) fn srandmember(s: &mut dyn Keys, a: &Args) -> Frame {
    let count = tri!(parse_count(a));
    let Some(set) = tri!(lookup(s, &a[1], Value::as_set_mut)) else {
        return if count.is_some() {
            set_reply([])
        } else {
            Frame::Null
        };
    };
    match count {
        None => random_member(set).map_or(Frame::Null, Frame::Bulk),
        Some(n) if n < 0 => bulk_array((0..n.unsigned_abs()).filter_map(|_| random_member(set))),
        Some(n) => {
            let n = n as usize;
            if n >= set.len() {
                return bulk_array(set.iter().map(|m| m.into_owned()));
            }
            let mut picked: HashSet<Vec<u8>> = HashSet::with_capacity(n);
            while picked.len() < n {
                if let Some(m) = random_member(set) {
                    picked.insert(m);
                }
            }
            bulk_array(picked)
        }
    }
}

pub(super) fn smove(s: &mut dyn Keys, a: &Args) -> Frame {
    let (src, dst, member) = (&a[1], &a[2], &a[3]);
    tri!(lookup(s, dst, Value::as_set_mut));
    let Some(source) = tri!(lookup(s, src, Value::as_set_mut)) else {
        return Frame::Integer(0);
    };
    if src == dst {
        return Frame::Integer(source.contains(member) as i64);
    }
    if !source.remove(member) {
        return Frame::Integer(0);
    }
    notify::event(SET, "srem", src);
    s.remove_if_empty(src);
    let target = tri!(lookup_or_create(s, dst, Value::as_set_mut, new_set));
    if target.insert_from(member) {
        notify::event(SET, "sadd", dst);
    }
    Frame::Integer(1)
}

#[derive(Clone, Copy)]
pub(super) enum Op {
    Inter,
    Union,
    Diff,
}

/// `SINTER`/`SUNION`/`SDIFF`, and their `STORE` forms when `dest` is given.
pub(super) fn combine(s: &mut dyn Keys, keys: &Args, op: Op, dest: Option<&Vec<u8>>) -> Frame {
    // Missing keys count as empty sets; any non-set key is an error.
    let mut sets = Vec::with_capacity(keys.len());
    for key in keys {
        sets.push(
            tri!(lookup(s, key, Value::as_set_mut))
                .cloned()
                .unwrap_or_default(),
        );
        if dest.is_some() {
            note_if_missing(s, key);
        }
    }
    let mut iter = sets.into_iter();
    let first = iter.next().unwrap_or_default();
    let result: Members = iter.fold(first, |mut acc, other| {
        match op {
            Op::Inter => acc.retain(|m| other.contains(m)),
            Op::Union => acc.extend(other),
            Op::Diff => acc.retain(|m| !other.contains(m)),
        }
        acc
    });

    match dest {
        None => set_reply(result),
        Some(dest) => {
            let len = result.len();
            if len == 0 {
                delete(s, dest);
            } else {
                let entry = Entry::new(Value::Set(result.compacted()));
                let name = match op {
                    Op::Inter => "sinterstore",
                    Op::Union => "sunionstore",
                    Op::Diff => "sdiffstore",
                };
                replace(s, dest, entry, SET, name);
            }
            Frame::Integer(len as i64)
        }
    }
}

/// `SINTERCARD numkeys key [key ...] [LIMIT limit]`
pub(super) fn sintercard(s: &mut dyn Keys, a: &Args) -> Frame {
    let n = match parse_i64(&a[1]) {
        Some(n) if n > 0 => n as u64,
        _ => return Frame::error("ERR numkeys should be greater than 0"),
    };
    if n > (a.len() - 2) as u64 {
        return Frame::error("ERR Number of keys can't be greater than number of args");
    }
    let n = n as usize;
    let mut limit = 0usize;
    let mut j = 2 + n;
    while j < a.len() {
        if a[j].eq_ignore_ascii_case(b"LIMIT") && j + 1 < a.len() {
            match parse_i64(&a[j + 1]) {
                Some(l) if l >= 0 => limit = l as usize,
                _ => return Frame::error("ERR LIMIT can't be negative"),
            }
            j += 2;
        } else {
            return syntax_error();
        }
    }
    let mut sets = Vec::with_capacity(n);
    for key in &a[2..2 + n] {
        match tri!(lookup(s, key, Value::as_set_mut)) {
            Some(set) => sets.push(set.clone()),
            None => return Frame::Integer(0),
        }
    }
    sets.sort_by_key(|s| s.len());
    let (head, rest) = sets.split_first().expect("at least one key");
    let mut count = 0usize;
    for m in head.iter() {
        if rest.iter().all(|other| other.contains(&m)) {
            count += 1;
            if limit > 0 && count >= limit {
                break;
            }
        }
    }
    Frame::Integer(count as i64)
}
