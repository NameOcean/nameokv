use nameokv_protocol::Frame;

use super::{
    Args, fmt_f64, lookup, lookup_or_create, not_float, not_integer, parse_f64, parse_i64,
    syntax_error, wrong_args,
};
use crate::db::{Keys, Value};
use crate::dict::Dict;
use crate::notify::{self, HASH};

fn new_hash() -> Value {
    Value::Hash(Dict::default())
}

/// `HSET key field value [field value ...]`; `HMSET` replies OK instead of a count.
pub(super) fn hset(s: &mut dyn Keys, a: &Args, legacy: bool) -> Frame {
    if a.len() % 2 != 0 {
        return wrong_args(&a[0]);
    }
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    let added = a[2..]
        .chunks_exact(2)
        .filter(|pair| h.insert_from(&pair[0], &pair[1]))
        .count();
    notify::event(HASH, "hset", &a[1]);
    if legacy {
        Frame::ok()
    } else {
        Frame::Integer(added as i64)
    }
}

pub(super) fn hsetnx(s: &mut dyn Keys, a: &Args) -> Frame {
    let h = tri!(lookup_or_create(s, &a[1], Value::as_hash_mut, new_hash));
    if h.contains_key(&a[2]) {
        return Frame::Integer(0);
    }
    h.insert_from(&a[2], &a[3]);
    notify::event(HASH, "hset", &a[1]);
    Frame::Integer(1)
}

/// `HSETEX key [FNX|FXX] [KEEPTTL|PERSIST] FIELDS n field value ...`.
///
/// Fields don't carry their own expiry here, so the field-TTL options
/// (`EX`, `PX`, `EXAT`, `PXAT`) are refused; the forms that don't set one are
/// what newer servers write to their AOF for `HINCRBYFLOAT`.
pub(super) fn hsetex(s: &mut dyn Keys, a: &Args) -> Frame {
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
        h.insert_from(&p[0], &p[1]);
    }
    notify::event(HASH, "hset", &a[1]);
    Frame::Integer(1)
}

pub(super) fn hget(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_hash_mut)).and_then(|h| h.get(&a[2])) {
        Some(v) => Frame::Bulk(v.to_vec()),
        None => Frame::Null,
    }
}

pub(super) fn hmget(s: &mut dyn Keys, a: &Args) -> Frame {
    let h = tri!(lookup(s, &a[1], Value::as_hash_mut));
    Frame::Array(
        a[2..]
            .iter()
            .map(|f| match h.as_ref().and_then(|h| h.get(f)) {
                Some(v) => Frame::Bulk(v.to_vec()),
                None => Frame::Null,
            })
            .collect(),
    )
}

pub(super) fn hdel(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return Frame::Integer(0);
    };
    let removed = a[2..].iter().filter(|f| h.remove(f).is_some()).count();
    if removed > 0 {
        notify::event(HASH, "hdel", &a[1]);
    }
    s.remove_if_empty(&a[1]);
    Frame::Integer(removed as i64)
}

pub(super) fn hexists(s: &mut dyn Keys, a: &Args) -> Frame {
    let found = tri!(lookup(s, &a[1], Value::as_hash_mut)).is_some_and(|h| h.contains_key(&a[2]));
    Frame::Integer(found as i64)
}

pub(super) fn hlen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_hash_mut)).map_or(0, |h| h.len());
    Frame::Integer(len as i64)
}

pub(super) fn hstrlen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_hash_mut))
        .and_then(|h| h.get(&a[2]))
        .map_or(0, |v| v.len());
    Frame::Integer(len as i64)
}

/// `HGETALL`, `HKEYS` and `HVALS`.
pub(super) fn hgetall(s: &mut dyn Keys, a: &Args, fields: bool, values: bool) -> Frame {
    // HGETALL is a map in RESP3.
    let wrap = if fields && values {
        Frame::Map
    } else {
        Frame::Array
    };
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return wrap(vec![]);
    };
    let mut out = Vec::with_capacity(h.len() * (fields as usize + values as usize));
    for (f, v) in h.iter() {
        if fields {
            out.push(Frame::Bulk(f.to_vec()));
        }
        if values {
            out.push(Frame::Bulk(v.to_vec()));
        }
    }
    wrap(out)
}

pub(super) fn hincrby(s: &mut dyn Keys, a: &Args) -> Frame {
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
    h.insert_from(&a[2], next.to_string().as_bytes());
    notify::event(HASH, "hincrby", &a[1]);
    Frame::Integer(next)
}

pub(super) fn hincrbyfloat(s: &mut dyn Keys, a: &Args) -> Frame {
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
    h.insert_from(&a[2], &bytes);
    notify::event(HASH, "hincrbyfloat", &a[1]);
    Frame::Bulk(bytes)
}

/// Removes `fields` from the hash at `key` and replies with their values.
fn take_fields(h: &mut Dict, fields: &Args, key: &[u8]) -> Frame {
    let before = h.len();
    let values = fields
        .iter()
        .map(|f| h.remove(f).map_or(Frame::Null, Frame::Bulk))
        .collect();
    if h.len() < before {
        notify::event(HASH, "hdel", key);
    }
    Frame::Array(values)
}

fn field_values(h: Option<&mut Dict>, fields: &Args) -> Frame {
    Frame::Array(
        fields
            .iter()
            .map(|f| match h.as_ref().and_then(|h| h.get(f)) {
                Some(v) => Frame::Bulk(v.to_vec()),
                None => Frame::Null,
            })
            .collect(),
    )
}

/// `HGETDEL key FIELDS numfields field [field ...]`
pub(super) fn hgetdel(s: &mut dyn Keys, a: &Args) -> Frame {
    tri!(lookup(s, &a[1], Value::as_hash_mut));
    if !a[2].eq_ignore_ascii_case(b"FIELDS") {
        return Frame::error(
            "ERR Mandatory argument FIELDS is missing or not at the right position",
        );
    }
    let n = match parse_i64(&a[3]) {
        Some(n) if n > 0 => n as u64,
        _ => return Frame::error("ERR Number of fields must be a positive integer"),
    };
    if n != (a.len() - 4) as u64 {
        return Frame::error("ERR The `numfields` parameter must match the number of arguments");
    }
    let fields = &a[4..];
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return field_values(None, fields);
    };
    let reply = take_fields(h, fields, &a[1]);
    s.remove_if_empty(&a[1]);
    reply
}

/// Largest field expiry upstream accepts, in Unix milliseconds.
const MAX_FIELD_EXPIRY_MS: i64 = (1 << 48) - 1;

/// `HGETEX key [EX s|PX ms|EXAT ts|PXAT ms-ts|PERSIST] FIELDS numfields field ...`
///
/// Fields don't carry their own expiry here: an expiry that has already
/// passed deletes the fields after reading them (as upstream); a future one
/// on an existing field is refused.
pub(super) fn hgetex(s: &mut dyn Keys, a: &Args) -> Frame {
    tri!(lookup(s, &a[1], Value::as_hash_mut));
    let mut fields: Option<&Args> = None;
    let mut expiry: Option<Option<i64>> = None; // Some(None) = PERSIST
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"FIELDS" => {
                if fields.is_some() {
                    return Frame::error("ERR FIELDS keyword specified multiple times");
                }
                let n = match a.get(i + 1).and_then(|n| parse_i64(n)) {
                    Some(n) if n > 0 => n as u64,
                    _ => return Frame::error("ERR invalid number of fields"),
                };
                let start = i + 2;
                if n > (a.len() - start) as u64 {
                    return Frame::error("ERR wrong number of arguments");
                }
                let end = start + n as usize;
                fields = Some(&a[start..end]);
                i = end;
                continue;
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"PERSIST" => {
                if expiry.is_some() {
                    return Frame::error(
                        "ERR Only one of EX, PX, EXAT, PXAT or PERSIST arguments can be specified",
                    );
                }
                if opt == b"PERSIST" {
                    expiry = Some(None);
                } else {
                    let Some(n) = a.get(i + 1).and_then(|n| parse_i64(n)) else {
                        return not_integer();
                    };
                    if n < 0 {
                        return Frame::error("ERR invalid expire time, must be >= 0");
                    }
                    let now = crate::clock::unix_now().as_millis() as i64;
                    let at = match opt.as_slice() {
                        b"EX" => n.checked_mul(1000).and_then(|ms| ms.checked_add(now)),
                        b"PX" => n.checked_add(now),
                        b"EXAT" => n.checked_mul(1000),
                        _ => Some(n),
                    };
                    match at {
                        Some(at) if at <= MAX_FIELD_EXPIRY_MS => expiry = Some(Some(at)),
                        _ => return Frame::error("ERR invalid expire time in 'hgetex' command"),
                    }
                    i += 1;
                }
            }
            _ => {
                return Frame::error(format!(
                    "ERR unknown argument: {}",
                    String::from_utf8_lossy(&a[i])
                ));
            }
        }
        i += 1;
    }
    let Some(fields) = fields else {
        return Frame::error("ERR missing FIELDS argument");
    };
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return field_values(None, fields);
    };
    let at = match expiry {
        Some(Some(at)) => at,
        _ => return field_values(Some(h), fields),
    };
    let now = crate::clock::unix_now().as_millis() as i64;
    if at > now {
        if fields.iter().any(|f| h.contains_key(f)) {
            return Frame::error("ERR hash field expiration is not supported");
        }
        return field_values(Some(h), fields);
    }
    let reply = take_fields(h, fields, &a[1]);
    s.remove_if_empty(&a[1]);
    reply
}

/// `HRANDFIELD key [count [WITHVALUES]]`
pub(super) fn hrandfield(s: &mut dyn Keys, a: &Args) -> Frame {
    let count = tri!(super::zset::parse_rand_count(a, b"WITHVALUES"));
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return match count {
            None => Frame::Null,
            Some(_) => Frame::Array(vec![]),
        };
    };
    match count {
        None => Frame::Bulk(h.pick(&[super::random_below(h.len())])[0].0.to_vec()),
        Some((count, with_values)) => {
            let picks = super::zset::random_picks(h.len(), count);
            let mut out = Vec::new();
            for (field, value) in h.pick(&picks) {
                out.push(Frame::Bulk(field.to_vec()));
                if with_values {
                    out.push(Frame::Bulk(value.to_vec()));
                }
            }
            if with_values {
                Frame::Pairs(out)
            } else {
                Frame::Array(out)
            }
        }
    }
}
