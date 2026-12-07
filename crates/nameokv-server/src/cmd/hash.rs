use std::collections::HashMap;

use nameokv_protocol::Frame;

use super::{
    Args, fmt_f64, lookup, lookup_or_create, not_float, not_integer, parse_f64, parse_i64,
    syntax_error, wrong_args,
};
use crate::db::{Store, Value};

fn new_hash() -> Value {
    Value::Hash(HashMap::new())
}

/// `HSET key field value [field value ...]`; `HMSET` replies OK instead of a count.
pub(super) fn hset(s: &mut Store, a: &Args, legacy: bool) -> Frame {
    if a.len() % 2 != 0 {
        return wrong_args(&a[0]);
    }
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    let added = a[2..]
        .chunks_exact(2)
        .filter(|pair| h.insert(pair[0].clone(), pair[1].clone()).is_none())
        .count();
    if legacy {
        Frame::ok()
    } else {
        Frame::Integer(added as i64)
    }
}

pub(super) fn hsetnx(s: &mut Store, a: &Args) -> Frame {
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    if h.contains_key(&a[2]) {
        return Frame::Integer(0);
    }
    h.insert(a[2].clone(), a[3].clone());
    Frame::Integer(1)
}

/// `HSETEX key [FNX|FXX] [KEEPTTL|PERSIST] FIELDS n field value ...`.
///
/// Fields don't carry their own expiry here, so the field-TTL options
/// (`EX`, `PX`, `EXAT`, `PXAT`) are refused; the forms that don't set one are
/// what newer servers write to their AOF for `HINCRBYFLOAT`.
pub(super) fn hsetex(s: &mut Store, a: &Args) -> Frame {
    let (mut fnx, mut fxx, mut i) = (false, false, 2);
    let pairs = loop {
        let Some(opt) = a.get(i) else {
            return syntax_error();
        };
        match opt.to_ascii_uppercase().as_slice() {
            b"FNX" => fnx = true,
            b"FXX" => fxx = true,
            b"KEEPTTL" | b"PERSIST" => {}
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                return Frame::error("ERR hash field expiration is not supported");
            }
            b"FIELDS" => {
                let n = match a.get(i + 1).and_then(|n| parse_i64(n)) {
                    Some(n) if n > 0 => n as usize,
                    _ => return Frame::error("ERR invalid number of fields"),
                };
                let rest = &a[i + 2..];
                if rest.len() != n * 2 {
                    return wrong_args(&a[0]);
                }
                break rest;
            }
            _ => return syntax_error(),
        }
        i += 1;
    };
    if fnx && fxx {
        return syntax_error();
    }
    if fnx || fxx {
        let existing = tri!(lookup(s, &a[1], Value::as_hash_mut));
        let ok = pairs.chunks_exact(2).all(|p| {
            let present = existing.as_ref().is_some_and(|h| h.contains_key(&p[0]));
            present == fxx
        });
        if !ok {
            return Frame::Integer(0);
        }
    }
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    for p in pairs.chunks_exact(2) {
        h.insert(p[0].clone(), p[1].clone());
    }
    Frame::Integer(1)
}

pub(super) fn hget(s: &mut Store, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_hash_mut)).and_then(|h| h.get(&a[2])) {
        Some(v) => Frame::Bulk(v.clone()),
        None => Frame::Null,
    }
}

pub(super) fn hmget(s: &mut Store, a: &Args) -> Frame {
    let h = tri!(lookup(s, &a[1], Value::as_hash_mut));
    Frame::Array(
        a[2..]
            .iter()
            .map(|f| match h.as_ref().and_then(|h| h.get(f)) {
                Some(v) => Frame::Bulk(v.clone()),
                None => Frame::Null,
            })
            .collect(),
    )
}

pub(super) fn hdel(s: &mut Store, a: &Args) -> Frame {
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return Frame::Integer(0);
    };
    let removed = a[2..].iter().filter(|f| h.remove(*f).is_some()).count();
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

pub(super) fn hexists(s: &mut Store, a: &Args) -> Frame {
    let found = tri!(lookup(s, &a[1], Value::as_hash_mut)).is_some_and(|h| h.contains_key(&a[2]));
    Frame::Integer(found as i64)
}

pub(super) fn hlen(s: &mut Store, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_hash_mut)).map_or(0, |h| h.len());
    Frame::Integer(len as i64)
}

pub(super) fn hstrlen(s: &mut Store, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_hash_mut))
        .and_then(|h| h.get(&a[2]))
        .map_or(0, |v| v.len());
    Frame::Integer(len as i64)
}

/// `HGETALL`, `HKEYS` and `HVALS`.
pub(super) fn hgetall(s: &mut Store, a: &Args, fields: bool, values: bool) -> Frame {
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return Frame::Array(vec![]);
    };
    let mut out = Vec::with_capacity(h.len() * (fields as usize + values as usize));
    for (f, v) in h.iter() {
        if fields {
            out.push(Frame::Bulk(f.clone()));
        }
        if values {
            out.push(Frame::Bulk(v.clone()));
        }
    }
    Frame::Array(out)
}

pub(super) fn hincrby(s: &mut Store, a: &Args) -> Frame {
    let Some(delta) = parse_i64(&a[3]) else {
        return not_integer();
    };
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    let current = match h.get(&a[2]) {
        Some(v) => match parse_i64(v) {
            Some(n) => n,
            None => return Frame::error("ERR hash value is not an integer"),
        },
        None => 0,
    };
    let Some(next) = current.checked_add(delta) else {
        return Frame::error("ERR increment or decrement would overflow");
    };
    h.insert(a[2].clone(), next.to_string().into_bytes());
    Frame::Integer(next)
}

pub(super) fn hincrbyfloat(s: &mut Store, a: &Args) -> Frame {
    let Some(delta) = parse_f64(&a[3]) else {
        return not_float();
    };
    if !delta.is_finite() {
        return Frame::error("ERR increment would produce NaN or Infinity");
    }
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    let current = match h.get(&a[2]) {
        Some(v) => match parse_f64(v) {
            Some(n) => n,
            None => return Frame::error("ERR hash value is not a float"),
        },
        None => 0.0,
    };
    let next = current + delta;
    if !next.is_finite() {
        return Frame::error("ERR increment would produce NaN or Infinity");
    }
    let bytes = fmt_f64(next);
    h.insert(a[2].clone(), bytes.clone());
    Frame::Bulk(bytes)
}
