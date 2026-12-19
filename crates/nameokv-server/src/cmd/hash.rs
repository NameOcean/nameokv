use nameokv_protocol::Frame;

use super::{
    Args, fmt_f64, lookup, lookup_or_create, not_float, not_integer, parse_f64, parse_i64,
    wrong_args,
};
use crate::db::{Keys, Value};
use crate::dict::Dict;
use crate::notify::{self, HASH};

fn new_hash() -> Value {
    Value::Hash(Dict::default())
}

/// The current Unix time in milliseconds.
fn now_ms() -> u64 {
    crate::clock::unix_now().as_millis() as u64
}

/// Drops the fields of the hash at `key` whose deadline has passed
/// (`hexpired`, then `del` if none is left). Every hash command calls it
/// first, so the rest of them never see such a field.
pub(super) fn expire_fields(s: &mut dyn Keys, key: &[u8]) {
    let Some(entry) = s.get_untouched(key) else {
        return;
    };
    let Value::Hash(h) = &mut entry.value else {
        return;
    };
    let now = now_ms();
    if h.min_ttl().is_none_or(|at| at > now) {
        return;
    }
    h.expire_fields(now);
    notify::event(HASH, "hexpired", key);
    if h.is_empty() {
        s.remove(key);
        notify::event(notify::GENERIC, "del", key);
    } else {
        s.note_fields(key);
    }
}

/// [`lookup`] for a hash, after [`expire_fields`].
fn hash<'a>(s: &'a mut dyn Keys, key: &[u8]) -> Result<Option<&'a mut Dict>, Frame> {
    expire_fields(s, key);
    lookup(s, key, Value::as_hash_mut)
}

/// [`lookup_or_create`] for a hash, after [`expire_fields`].
fn hash_or_create<'a>(s: &'a mut dyn Keys, key: &[u8]) -> Result<&'a mut Dict, Frame> {
    expire_fields(s, key);
    lookup_or_create(s, key, Value::as_hash_mut, new_hash)
}

/// `HSET key field value [field value ...]`; `HMSET` replies OK instead of a count.
pub(super) fn hset(s: &mut dyn Keys, a: &Args, legacy: bool) -> Frame {
    if a.len() % 2 != 0 {
        return wrong_args(&a[0]);
    }
    let h = tri!(hash_or_create(s, &a[1]));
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
    let h = tri!(hash_or_create(s, &a[1]));
    if h.contains_key(&a[2]) {
        return Frame::Integer(0);
    }
    h.insert_from(&a[2], &a[3]);
    notify::event(HASH, "hset", &a[1]);
    Frame::Integer(1)
}

/// Largest field deadline upstream accepts, in Unix milliseconds.
const MAX_FIELD_EXPIRY_MS: i64 = (1 << 46) - 1;

/// A field expiry option's deadline in Unix ms: `n` in `unit` ms, after
/// `base` (now for `EX`/`PX`, 0 for `EXAT`/`PXAT`).
fn field_deadline(n: i64, unit: i64, base: i64, cmd: &[u8]) -> Result<u64, Frame> {
    if n < 0 {
        return Err(Frame::error("ERR invalid expire time, must be >= 0"));
    }
    match n.checked_mul(unit).and_then(|ms| ms.checked_add(base)) {
        Some(at) if at <= MAX_FIELD_EXPIRY_MS => Ok(at as u64),
        _ => Err(Frame::error(format!(
            "ERR invalid expire time in '{}' command",
            String::from_utf8_lossy(cmd).to_lowercase()
        ))),
    }
}

/// The deadline an `EX`/`PX`/`EXAT`/`PXAT` option with value `raw` sets.
fn option_deadline(opt: &[u8], raw: Option<&Vec<u8>>, cmd: &[u8]) -> Result<u64, Frame> {
    let n = raw.and_then(|n| parse_i64(n)).ok_or_else(not_integer)?;
    let now = now_ms() as i64;
    match opt {
        b"EX" => field_deadline(n, 1000, now, cmd),
        b"PX" => field_deadline(n, 1, now, cmd),
        b"EXAT" => field_deadline(n, 1000, 0, cmd),
        _ => field_deadline(n, 1, 0, cmd),
    }
}

/// Removes `fields` whose new deadline has already passed (`hdel`, then
/// `del` if the hash is left empty), or files the hash's deadlines.
fn after_deadlines(s: &mut dyn Keys, key: &[u8], deleted: bool) {
    if deleted {
        notify::event(HASH, "hdel", key);
    }
    let empty = matches!(s.get_untouched(key), Some(e) if e.value.is_empty_collection());
    if empty {
        s.remove(key);
        notify::event(notify::GENERIC, "del", key);
    } else {
        s.note_fields(key);
    }
}

/// `HSETEX key [FNX|FXX] [EX s|PX ms|EXAT ts|PXAT ms-ts|KEEPTTL] FIELDS n
/// field value ...`: sets the fields (all of them, or none with
/// `FNX`/`FXX`) and gives them the deadline, or keeps theirs
/// (`KEEPTTL`); without either they lose it, as with `HSET`.
pub(super) fn hsetex(s: &mut dyn Keys, a: &Args) -> Frame {
    let (mut fnx, mut fxx) = (false, false);
    let mut keep_ttl = false;
    let mut expiry: Option<u64> = None;
    let mut pairs: Option<&[Vec<u8>]> = None;
    let mut i = 2;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"FIELDS" => {
                if pairs.is_some() {
                    return Frame::error("ERR FIELDS keyword specified multiple times");
                }
                let n = match a.get(i + 1).and_then(|n| parse_i64(n)) {
                    Some(n) if n > 0 => n as u64,
                    _ => return Frame::error("ERR invalid number of fields"),
                };
                let start = i + 2;
                if n.saturating_mul(2) > (a.len() - start.min(a.len())) as u64 {
                    return Frame::error("ERR wrong number of arguments");
                }
                let end = start + 2 * n as usize;
                pairs = Some(&a[start..end]);
                i = end;
                continue;
            }
            b"FNX" | b"FXX" => {
                if fnx || fxx {
                    return Frame::error("ERR Only one of FXX or FNX arguments can be specified");
                }
                fnx = opt == b"FNX";
                fxx = opt == b"FXX";
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"KEEPTTL" | b"PERSIST" => {
                if expiry.is_some() || keep_ttl {
                    return Frame::error(
                        "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified",
                    );
                }
                // PERSIST: what some servers log; the same as no option.
                if opt == b"KEEPTTL" {
                    keep_ttl = true;
                } else if opt != b"PERSIST" {
                    expiry = Some(tri!(option_deadline(&opt, a.get(i + 1), &a[0])));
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
    let Some(pairs) = pairs else {
        return Frame::error("ERR missing FIELDS argument");
    };
    let at = expiry;
    if fnx || fxx {
        let existing = tri!(hash(s, &a[1]));
        let ok = pairs.chunks_exact(2).all(|p| {
            let present = existing.as_ref().is_some_and(|h| h.contains_key(&p[0]));
            present == fxx
        });
        if !ok {
            return Frame::Integer(0);
        }
    }
    let h = tri!(hash_or_create(s, &a[1]));
    for p in pairs.chunks_exact(2) {
        if keep_ttl {
            h.insert_keep_ttl(&p[0], &p[1]);
        } else {
            h.insert_from(&p[0], &p[1]);
        }
    }
    notify::event(HASH, "hset", &a[1]);
    match at {
        Some(at) if at <= now_ms() => {
            for p in pairs.chunks_exact(2) {
                h.remove(&p[0]);
            }
            after_deadlines(s, &a[1], true);
        }
        Some(at) => {
            for p in pairs.chunks_exact(2) {
                h.set_ttl(&p[0], at);
            }
            notify::event(HASH, "hexpire", &a[1]);
            s.note_fields(&a[1]);
        }
        None => s.note_fields(&a[1]),
    }
    Frame::Integer(1)
}

pub(super) fn hget(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(hash(s, &a[1])).and_then(|h| h.get(&a[2])) {
        Some(v) => Frame::Bulk(v.to_vec()),
        None => Frame::Null,
    }
}

pub(super) fn hmget(s: &mut dyn Keys, a: &Args) -> Frame {
    let h = tri!(hash(s, &a[1]));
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
    let Some(h) = tri!(hash(s, &a[1])) else {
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
    let found = tri!(hash(s, &a[1])).is_some_and(|h| h.contains_key(&a[2]));
    Frame::Integer(found as i64)
}

pub(super) fn hlen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(hash(s, &a[1])).map_or(0, |h| h.len());
    Frame::Integer(len as i64)
}

pub(super) fn hstrlen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(hash(s, &a[1]))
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
    let Some(h) = tri!(hash(s, &a[1])) else {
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
    let h = tri!(hash_or_create(s, &a[1]));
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
    h.insert_keep_ttl(&a[2], next.to_string().as_bytes());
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
    let h = tri!(hash_or_create(s, &a[1]));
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
    h.insert_keep_ttl(&a[2], &bytes);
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
    tri!(hash(s, &a[1]));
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
    let Some(h) = tri!(hash(s, &a[1])) else {
        return field_values(None, fields);
    };
    let reply = take_fields(h, fields, &a[1]);
    s.remove_if_empty(&a[1]);
    reply
}

/// `HGETEX key [EX s|PX ms|EXAT ts|PXAT ms-ts|PERSIST] FIELDS numfields
/// field ...`: the fields' values, then gives the existing ones the
/// deadline (one already past deletes them) or drops theirs (`PERSIST`).
pub(super) fn hgetex(s: &mut dyn Keys, a: &Args) -> Frame {
    tri!(hash(s, &a[1]));
    let mut fields: Option<&Args> = None;
    let mut expiry: Option<Option<u64>> = None; // Some(None) = PERSIST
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
                if n > (a.len() - start.min(a.len())) as u64 {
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
                    expiry = Some(Some(tri!(option_deadline(&opt, a.get(i + 1), &a[0]))));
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
    let Some(h) = tri!(hash(s, &a[1])) else {
        return field_values(None, fields);
    };
    let Some(expiry) = expiry else {
        return field_values(Some(h), fields);
    };
    let reply = field_values(Some(h), fields);
    match expiry {
        None => {
            let persisted = fields.iter().filter(|f| h.persist(f)).count();
            if persisted > 0 {
                notify::event(HASH, "hpersist", &a[1]);
                s.note_fields(&a[1]);
            }
        }
        Some(at) if at <= now_ms() => {
            let removed = fields.iter().filter(|f| h.remove(f).is_some()).count();
            if removed > 0 {
                after_deadlines(s, &a[1], true);
            }
        }
        Some(at) => {
            let mut set = 0;
            for f in fields {
                if h.contains_key(f) {
                    h.set_ttl(f, at);
                    set += 1;
                }
            }
            if set > 0 {
                notify::event(HASH, "hexpire", &a[1]);
                s.note_fields(&a[1]);
            }
        }
    }
    reply
}

/// A field-deadline condition of the `HEXPIRE` family.
#[derive(Clone, Copy, PartialEq)]
enum Cond {
    Always,
    Nx,
    Xx,
    Gt,
    Lt,
}

/// `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`: `key time [NX | XX |
/// GT | LT] FIELDS numfields field ...`, `time` in `unit` ms after `base`
/// (now, or 0 for the absolute forms). Replies per field: -2 no such
/// field, 0 condition not met, 1 deadline set, 2 deleted (a deadline
/// already past).
pub(super) fn hexpire(s: &mut dyn Keys, a: &Args, unit: i64, base: i64) -> Frame {
    let Some(n) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let at = tri!(field_deadline(n, unit, base, &a[0]));
    let mut cond = Cond::Always;
    let mut fields: Option<&Args> = None;
    let mut i = 3;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        let c = match opt.as_slice() {
            b"FIELDS" => {
                if fields.is_some() {
                    return Frame::error("ERR FIELDS keyword specified multiple times");
                }
                let n = match a.get(i + 1).and_then(|n| parse_i64(n)) {
                    Some(n) if n > 0 => n as u64,
                    _ => return Frame::error("ERR Parameter `numFields` should be greater than 0"),
                };
                let start = i + 2;
                if n > (a.len() - start.min(a.len())) as u64 {
                    return Frame::error("ERR wrong number of arguments");
                }
                let end = start + n as usize;
                fields = Some(&a[start..end]);
                i = end;
                continue;
            }
            b"NX" => Cond::Nx,
            b"XX" => Cond::Xx,
            b"GT" => Cond::Gt,
            b"LT" => Cond::Lt,
            _ => {
                return Frame::error(format!(
                    "ERR unknown argument: {}",
                    String::from_utf8_lossy(&a[i])
                ));
            }
        };
        if cond != Cond::Always && cond != c {
            return Frame::error("ERR Multiple condition flags specified");
        }
        cond = c;
        i += 1;
    }
    let Some(fields) = fields else {
        return Frame::error("ERR missing FIELDS argument");
    };
    let Some(h) = tri!(hash(s, &a[1])) else {
        return Frame::Array(vec![Frame::Integer(-2); fields.len()]);
    };
    let past = at <= now_ms();
    let (mut set, mut deleted) = (0, 0);
    let mut out = Vec::with_capacity(fields.len());
    for f in fields {
        if !h.contains_key(f) {
            out.push(Frame::Integer(-2));
            continue;
        }
        let current = h.ttl(f);
        let ok = match cond {
            Cond::Always => true,
            Cond::Nx => current.is_none(),
            Cond::Xx => current.is_some(),
            // No deadline counts as an infinite one.
            Cond::Gt => current.is_some_and(|t| at > t),
            Cond::Lt => current.is_none_or(|t| at < t),
        };
        if !ok {
            out.push(Frame::Integer(0));
        } else if past {
            h.remove(f);
            deleted += 1;
            out.push(Frame::Integer(2));
        } else {
            h.set_ttl(f, at);
            set += 1;
            out.push(Frame::Integer(1));
        }
    }
    if deleted > 0 {
        after_deadlines(s, &a[1], true);
    } else if set > 0 {
        notify::event(HASH, "hexpire", &a[1]);
        s.note_fields(&a[1]);
    }
    Frame::Array(out)
}

/// The `FIELDS numfields field ...` of `HTTL`, `HPERSIST` and the like,
/// which must come right after the key and end the command.
fn fixed_fields(a: &Args) -> Result<&Args, Frame> {
    if !a[2].eq_ignore_ascii_case(b"FIELDS") {
        return Err(Frame::error(
            "ERR Mandatory argument FIELDS is missing or not at the right position",
        ));
    }
    let n = match parse_i64(&a[3]) {
        Some(n) if n > 0 => n as u64,
        _ => {
            return Err(Frame::error(
                "ERR Number of fields must be a positive integer",
            ));
        }
    };
    if n != (a.len() - 4) as u64 {
        return Err(Frame::error(
            "ERR The `numfields` parameter must match the number of arguments",
        ));
    }
    Ok(&a[4..])
}

/// How [`httl`] reports a deadline.
#[derive(Clone, Copy)]
pub(super) enum TtlForm {
    /// Seconds left, rounded up (`HTTL`).
    Secs,
    /// Milliseconds left (`HPTTL`).
    Ms,
    /// Unix seconds (`HEXPIRETIME`).
    AtSecs,
    /// Unix milliseconds (`HPEXPIRETIME`).
    AtMs,
}

/// `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME key FIELDS numfields
/// field ...`: per field -2 if missing, -1 without a deadline, else the
/// deadline in `form`.
pub(super) fn httl(s: &mut dyn Keys, a: &Args, form: TtlForm) -> Frame {
    let fields = tri!(fixed_fields(a));
    let Some(h) = tri!(hash(s, &a[1])) else {
        return Frame::Array(vec![Frame::Integer(-2); fields.len()]);
    };
    let now = now_ms();
    Frame::Array(
        fields
            .iter()
            .map(|f| {
                if !h.contains_key(f) {
                    return Frame::Integer(-2);
                }
                let Some(at) = h.ttl(f) else {
                    return Frame::Integer(-1);
                };
                let left = at.saturating_sub(now);
                Frame::Integer(match form {
                    TtlForm::Secs => left.div_ceil(1000),
                    TtlForm::Ms => left,
                    TtlForm::AtSecs => (at + 500) / 1000,
                    TtlForm::AtMs => at,
                } as i64)
            })
            .collect(),
    )
}

/// `HPERSIST key FIELDS numfields field ...`: per field -2 if missing, -1
/// without a deadline, 1 when its deadline was dropped.
pub(super) fn hpersist(s: &mut dyn Keys, a: &Args) -> Frame {
    let fields = tri!(fixed_fields(a));
    let Some(h) = tri!(hash(s, &a[1])) else {
        return Frame::Array(vec![Frame::Integer(-2); fields.len()]);
    };
    let mut persisted = 0;
    let out = fields
        .iter()
        .map(|f| {
            if !h.contains_key(f) {
                Frame::Integer(-2)
            } else if h.persist(f) {
                persisted += 1;
                Frame::Integer(1)
            } else {
                Frame::Integer(-1)
            }
        })
        .collect();
    if persisted > 0 {
        notify::event(HASH, "hpersist", &a[1]);
        s.note_fields(&a[1]);
    }
    Frame::Array(out)
}

/// `HRANDFIELD key [count [WITHVALUES]]`
pub(super) fn hrandfield(s: &mut dyn Keys, a: &Args) -> Frame {
    let count = tri!(super::zset::parse_rand_count(a, b"WITHVALUES"));
    let Some(h) = tri!(hash(s, &a[1])) else {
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

/// `time` (in `unit` ms after `base`) as absolute Unix ms, for the AOF;
/// `None` when the command would refuse it, so the logged form fails the
/// same way.
pub(super) fn absolute_deadline(raw: &[u8], unit: i64, base: i64) -> Option<Vec<u8>> {
    let n = parse_i64(raw).filter(|&n| n >= 0)?;
    let at = n.checked_mul(unit)?.checked_add(base)?;
    (at <= MAX_FIELD_EXPIRY_MS).then(|| at.to_string().into_bytes())
}

/// Makes `HSETEX`'s or `HGETEX`'s `EX`/`PX` an absolute `PXAT` before it
/// runs (see `normalize_relative_expiry`). Walks the options as the
/// command reads them, so a field or value spelled `EX` isn't taken for
/// one.
pub(super) fn normalize_expiry(args: &mut [Vec<u8>], pairs: bool) {
    let mut i = 2;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"FIELDS" => {
                let Some(n) = args.get(i + 1).and_then(|n| parse_i64(n)) else {
                    return;
                };
                let per = if pairs { 2 } else { 1 };
                i = i
                    .saturating_add(2)
                    .saturating_add((n.max(0) as usize).saturating_mul(per));
                continue;
            }
            b"EX" | b"PX" => {
                let unit = if opt == b"EX" { 1000 } else { 1 };
                let now = crate::clock::unix_now().as_millis() as i64;
                if let Some(at) = args
                    .get(i + 1)
                    .and_then(|raw| absolute_deadline(raw, unit, now))
                {
                    args[i] = b"PXAT".to_vec();
                    args[i + 1] = at;
                }
                i += 2;
                continue;
            }
            b"EXAT" | b"PXAT" => i += 1,
            _ => {}
        }
        i += 1;
    }
}

/// What to log for a `HPEXPIREAT` (relative forms are made absolute
/// before they run) that replied `reply`: a `HPEXPIREAT` of the fields
/// whose deadline was set, an `HDEL` of those it deleted.
pub(super) fn hexpire_effects(args: &Args, reply: &Frame) -> Vec<Vec<Vec<u8>>> {
    let Frame::Array(items) = reply else {
        return vec![];
    };
    let Some(start) = args.iter().position(|w| w.eq_ignore_ascii_case(b"FIELDS")) else {
        return vec![];
    };
    let fields = &args[start + 2..];
    let pick = |code: i64| -> Vec<Vec<u8>> {
        fields
            .iter()
            .zip(items)
            .filter(|(_, r)| matches!(r, Frame::Integer(c) if *c == code))
            .map(|(f, _)| f.clone())
            .collect()
    };
    let mut out = Vec::new();
    let set = pick(1);
    if !set.is_empty() {
        let mut e = vec![
            b"HPEXPIREAT".to_vec(),
            args[1].clone(),
            args[2].clone(),
            b"FIELDS".to_vec(),
            set.len().to_string().into_bytes(),
        ];
        e.extend(set);
        out.push(e);
    }
    let deleted = pick(2);
    if !deleted.is_empty() {
        let mut e = vec![b"HDEL".to_vec(), args[1].clone()];
        e.extend(deleted);
        out.push(e);
    }
    out
}
