use std::collections::VecDeque;

use nameokv_protocol::Frame;

use super::{
    Args, bulk_array, index_range, lookup, lookup_or_create, not_integer, not_positive, parse_i64,
    syntax_error,
};
use crate::db::{Keys, Value};
use crate::notify::{self, LIST};

fn note_push(key: &[u8], left: bool) {
    notify::event(LIST, if left { "lpush" } else { "rpush" }, key);
}

fn note_pop(key: &[u8], left: bool) {
    notify::event(LIST, if left { "lpop" } else { "rpop" }, key);
}

fn new_list() -> Value {
    Value::List(Box::default())
}

/// Resolves a possibly negative index into the list.
fn resolve(index: i64, len: usize) -> Option<usize> {
    let i = if index < 0 { index + len as i64 } else { index };
    (0..len as i64).contains(&i).then_some(i as usize)
}

/// `LPUSH`/`RPUSH`, and the `X` variants that only push onto existing lists.
pub(super) fn push(s: &mut dyn Keys, a: &Args, left: bool, only_existing: bool) -> Frame {
    let list = if only_existing {
        match tri!(lookup(s, &a[1], Value::as_list_mut)) {
            Some(list) => list,
            None => return Frame::Integer(0),
        }
    } else {
        tri!(lookup_or_create(s, &a[1], Value::as_list_mut, new_list))
    };
    for v in &a[2..] {
        if left {
            list.push_front(v.clone());
        } else {
            list.push_back(v.clone());
        }
    }
    let len = list.len();
    note_push(&a[1], left);
    Frame::Integer(len as i64)
}

/// `LPOP`/`RPOP key [count]`.
pub(super) fn pop(s: &mut dyn Keys, a: &Args, left: bool) -> Frame {
    let count = match a.get(2) {
        None => None,
        Some(raw) => match parse_i64(raw) {
            Some(n) if n >= 0 => Some(n as usize),
            Some(_) => return not_positive(),
            None => return not_integer(),
        },
    };
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return if count.is_some() {
            Frame::NullArray
        } else {
            Frame::Null
        };
    };
    let mut take = || {
        if left {
            list.pop_front()
        } else {
            list.pop_back()
        }
    };
    let reply = match count {
        None => take().map_or(Frame::Null, Frame::Bulk),
        Some(n) => bulk_array(std::iter::from_fn(take).take(n)),
    };
    if count != Some(0) {
        note_pop(&a[1], left);
    }
    s.remove_if_empty(&a[1]);
    reply
}

pub(super) fn llen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_list_mut)).map_or(0, |l| l.len());
    Frame::Integer(len as i64)
}

pub(super) fn lindex(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(index) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::Null;
    };
    match resolve(index, list.len()) {
        Some(i) => Frame::Bulk(list[i].clone()),
        None => Frame::Null,
    }
}

pub(super) fn lset(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(index) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::error("ERR no such key");
    };
    match resolve(index, list.len()) {
        Some(i) => {
            list[i] = a[3].clone();
            notify::event(LIST, "lset", &a[1]);
            Frame::ok()
        }
        None => Frame::error("ERR index out of range"),
    }
}

fn parse_range(a: &Args) -> Result<(i64, i64), Frame> {
    match (parse_i64(&a[2]), parse_i64(&a[3])) {
        (Some(start), Some(stop)) => Ok((start, stop)),
        _ => Err(not_integer()),
    }
}

pub(super) fn lrange(s: &mut dyn Keys, a: &Args) -> Frame {
    let (start, stop) = tri!(parse_range(a));
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::Array(vec![]);
    };
    match index_range(start, stop, list.len()) {
        Some((from, to)) => bulk_array(list.range(from..=to).cloned()),
        None => Frame::Array(vec![]),
    }
}

pub(super) fn ltrim(s: &mut dyn Keys, a: &Args) -> Frame {
    let (start, stop) = tri!(parse_range(a));
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::ok();
    };
    match index_range(start, stop, list.len()) {
        Some((from, to)) => {
            list.truncate(to + 1);
            list.drain(..from);
        }
        None => list.clear(),
    }
    notify::event(LIST, "ltrim", &a[1]);
    s.remove_if_empty(&a[1]);
    Frame::ok()
}

/// `LREM key count element`: count > 0 from the head, < 0 from the tail, 0 all.
pub(super) fn lrem(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(count) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::Integer(0);
    };
    let limit = if count == 0 {
        usize::MAX
    } else {
        count.unsigned_abs() as usize
    };
    let target = &a[3];
    let mut removed = 0;
    let mut kept: VecDeque<Vec<u8>> = VecDeque::with_capacity(list.len());
    if count >= 0 {
        for v in list.drain(..) {
            if removed < limit && v == *target {
                removed += 1;
            } else {
                kept.push_back(v);
            }
        }
    } else {
        for v in list.drain(..).rev() {
            if removed < limit && v == *target {
                removed += 1;
            } else {
                kept.push_front(v);
            }
        }
    }
    *list = kept;
    if removed > 0 {
        notify::event(LIST, "lrem", &a[1]);
    }
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

/// `LINSERT key BEFORE|AFTER pivot element`.
pub(super) fn linsert(s: &mut dyn Keys, a: &Args) -> Frame {
    let before = match a[2].to_ascii_uppercase().as_slice() {
        b"BEFORE" => true,
        b"AFTER" => false,
        _ => return syntax_error(),
    };
    let Some(list) = tri!(lookup(s, &a[1], Value::as_list_mut)) else {
        return Frame::Integer(0);
    };
    let Some(pos) = list.iter().position(|v| *v == a[3]) else {
        return Frame::Integer(-1);
    };
    list.insert(if before { pos } else { pos + 1 }, a[4].clone());
    notify::event(LIST, "linsert", &a[1]);
    Frame::Integer(list.len() as i64)
}

/// `LPOS key element [RANK rank] [COUNT num] [MAXLEN len]`.
pub(super) fn lpos(s: &mut dyn Keys, a: &Args) -> Frame {
    let (mut rank, mut count, mut maxlen) = (1i64, None::<usize>, 0usize);
    let mut i = 3;
    while i < a.len() {
        let Some(raw) = a.get(i + 1) else {
            return syntax_error();
        };
        let Some(n) = parse_i64(raw) else {
            return not_integer();
        };
        match a[i].to_ascii_uppercase().as_slice() {
            b"RANK" if n == 0 || n == i64::MIN => {
                return Frame::error(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                );
            }
            b"RANK" => rank = n,
            b"COUNT" if n < 0 => return Frame::error("ERR COUNT can't be negative"),
            b"COUNT" => count = Some(n as usize),
            b"MAXLEN" if n < 0 => return Frame::error("ERR MAXLEN can't be negative"),
            b"MAXLEN" => maxlen = n as usize,
            _ => return syntax_error(),
        }
        i += 2;
    }

    let list = tri!(lookup(s, &a[1], Value::as_list_mut));
    let len = list.as_ref().map_or(0, |l| l.len());
    let scan = if maxlen == 0 { len } else { maxlen.min(len) };
    let want = match count {
        Some(0) => usize::MAX,
        Some(n) => n,
        None => 1,
    };
    let skip = rank.unsigned_abs() as usize - 1;

    let mut found = Vec::new();
    if let Some(list) = list {
        let indexes: Box<dyn Iterator<Item = usize>> = if rank > 0 {
            Box::new(0..scan)
        } else {
            Box::new((len - scan..len).rev())
        };
        found = indexes
            .filter(|&i| list[i] == a[2])
            .skip(skip)
            .take(want)
            .map(|i| Frame::Integer(i as i64))
            .collect();
    }
    match count {
        Some(_) => Frame::Array(found),
        None => found.pop().unwrap_or(Frame::Null),
    }
}

fn parse_side(arg: &[u8]) -> Option<bool> {
    match arg.to_ascii_uppercase().as_slice() {
        b"LEFT" => Some(true),
        b"RIGHT" => Some(false),
        _ => None,
    }
}

/// Pops from one end of `src` and pushes onto one end of `dst` atomically.
fn move_element(s: &mut dyn Keys, src: &[u8], dst: &[u8], from_left: bool, to_left: bool) -> Frame {
    // Type-check the destination before touching the source.
    tri!(lookup(s, dst, Value::as_list_mut));
    let Some(list) = tri!(lookup(s, src, Value::as_list_mut)) else {
        return Frame::Null;
    };
    let Some(value) = (if from_left {
        list.pop_front()
    } else {
        list.pop_back()
    }) else {
        return Frame::Null;
    };
    // The source goes only after the push: rotating a list of one element
    // (`src` is `dst`) must not delete the key, and its TTL with it.
    let target = tri!(lookup_or_create(s, dst, Value::as_list_mut, new_list));
    if to_left {
        target.push_front(value.clone());
    } else {
        target.push_back(value.clone());
    }
    note_push(dst, to_left);
    note_pop(src, from_left);
    s.remove_if_empty(src);
    Frame::Bulk(value)
}

/// `LMOVE source destination LEFT|RIGHT LEFT|RIGHT`.
pub(super) fn lmove(s: &mut dyn Keys, a: &Args) -> Frame {
    match (parse_side(&a[3]), parse_side(&a[4])) {
        (Some(from), Some(to)) => move_element(s, &a[1], &a[2], from, to),
        _ => syntax_error(),
    }
}

pub(super) fn rpoplpush(s: &mut dyn Keys, a: &Args) -> Frame {
    move_element(s, &a[1], &a[2], false, true)
}
