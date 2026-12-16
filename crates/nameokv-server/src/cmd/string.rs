use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

use super::{
    Args, delete, fmt_f64, lookup, not_float, not_integer, note_if_missing, parse_f64, parse_i64,
    replace, syntax_error, wrong_args, wrong_type,
};
use crate::clock::{deadline_in, instant_from_unix};
use crate::db::{Entry, Keys, Value};
use crate::notify::{self, GENERIC, STRING};

pub(super) fn get(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_str_mut)) {
        Some(v) => Frame::Bulk(v.to_vec()),
        None => Frame::Null,
    }
}

pub(super) fn mget(s: &mut dyn Keys, a: &Args) -> Frame {
    // MGET never fails: non-string keys read as nil.
    Frame::Array(
        a[1..]
            .iter()
            .map(|k| match s.get(k).and_then(|e| e.value.as_str_mut()) {
                Some(v) => Frame::Bulk(v.to_vec()),
                None => Frame::Null,
            })
            .collect(),
    )
}

pub(super) fn mset(s: &mut dyn Keys, a: &Args) -> Frame {
    if a.len() % 2 == 0 {
        return wrong_args(&a[0]);
    }
    for pair in a[1..].chunks_exact(2) {
        let entry = Entry::new(Value::Str(pair[1].clone().into()));
        replace(s, &pair[0], entry, STRING, "set");
    }
    Frame::ok()
}

pub(super) fn append(s: &mut dyn Keys, a: &Args) -> Frame {
    let (key, extra) = (&a[1], &a[2]);
    let len = match tri!(lookup(s, key, Value::as_vec_mut)) {
        Some(bytes) => {
            bytes.extend_from_slice(extra);
            bytes.len()
        }
        None => {
            s.set(key.clone(), Entry::new(Value::Str(extra.clone().into())));
            extra.len()
        }
    };
    notify::event(STRING, "append", key);
    Frame::Integer(len as i64)
}

pub(super) fn strlen(s: &mut dyn Keys, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_str_mut)).map_or(0, |v| v.len());
    Frame::Integer(len as i64)
}

pub(super) fn incrby(s: &mut dyn Keys, a: &Args, negate: bool) -> Frame {
    let delta = parse_i64(&a[2]).and_then(|n| if negate { n.checked_neg() } else { Some(n) });
    match delta {
        Some(n) => incr_by(s, &a[1], n),
        None => not_integer(),
    }
}

pub(super) fn incr_by(s: &mut dyn Keys, key: &[u8], delta: i64) -> Frame {
    let current = match tri!(lookup(s, key, Value::as_str_mut)) {
        Some(bytes) => match parse_i64(bytes) {
            Some(n) => n,
            None => return not_integer(),
        },
        None => 0,
    };
    let Some(next) = current.checked_add(delta) else {
        return Frame::error("ERR increment or decrement would overflow");
    };
    let new_value = next.to_string().into_bytes();
    // Update in place so the key keeps its TTL.
    match s.get(key).and_then(|e| e.value.as_str_mut()) {
        Some(bytes) => *bytes = new_value.into(),
        None => s.set(key.to_vec(), Entry::new(Value::Str(new_value.into()))),
    }
    notify::event(STRING, "incrby", key);
    Frame::Integer(next)
}

/// `SET key value [NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ts-ms|KEEPTTL]`
pub(super) fn set(s: &mut dyn Keys, a: &Args) -> Frame {
    let (key, value) = (&a[1], &a[2]);
    let (mut nx, mut xx, mut get_old, mut keep_ttl) = (false, false, false, false);
    let mut expires_at: Option<Instant> = None;

    let mut i = 3;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GET" => get_old = true,
            b"KEEPTTL" => keep_ttl = true,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                i += 1;
                if expires_at.is_some() {
                    return syntax_error();
                }
                let Some(raw) = a.get(i) else {
                    return syntax_error();
                };
                let Some(n) = parse_i64(raw) else {
                    return not_integer();
                };
                if n <= 0 {
                    return Frame::error("ERR invalid expire time in 'set' command");
                }
                let n = n as u64;
                expires_at = Some(match opt.as_slice() {
                    b"EX" => deadline_in(Duration::from_secs(n)),
                    b"PX" => deadline_in(Duration::from_millis(n)),
                    b"EXAT" => instant_from_unix(Duration::from_secs(n)),
                    _ => instant_from_unix(Duration::from_millis(n)),
                });
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    if (nx && xx) || (keep_ttl && expires_at.is_some()) {
        return syntax_error();
    }

    let (exists, old_value, old_expiry) = match s.get(key) {
        Some(e) => {
            let old_expiry = e.expires_at();
            let old_value = match (&e.value, get_old) {
                (Value::Str(v), true) => Some(v.to_vec()),
                (_, true) => return wrong_type(),
                (_, false) => None,
            };
            (true, old_value, old_expiry)
        }
        None => (false, None, None),
    };
    if get_old && !exists {
        note_if_missing(s, key);
    }
    let old_reply = || old_value.clone().map_or(Frame::Null, Frame::Bulk);

    if (nx && exists) || (xx && !exists) {
        return if get_old { old_reply() } else { Frame::Null };
    }
    let expiry = if keep_ttl { old_expiry } else { expires_at };
    let entry = Entry::with_expiry(Value::Str(value.clone().into()), expiry);
    replace(s, key, entry, STRING, "set");
    if expires_at.is_some() {
        notify::event(GENERIC, "expire", key);
    }
    if get_old { old_reply() } else { Frame::ok() }
}

/// Largest string `SETRANGE` may produce, as in the reference server.
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// `GETSET key value`: `SET key value GET` under its old name.
pub(super) fn getset(s: &mut dyn Keys, a: &Args) -> Frame {
    set(
        s,
        &[a[0].clone(), a[1].clone(), a[2].clone(), b"GET".to_vec()],
    )
}

pub(super) fn getdel(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_str_mut)) {
        Some(v) => {
            let v = std::mem::take(v).into_vec();
            delete(s, &a[1]);
            Frame::Bulk(v)
        }
        None => {
            note_if_missing(s, &a[1]);
            Frame::Null
        }
    }
}

/// `GETEX key [EX s|PX ms|EXAT ts|PXAT ts-ms|PERSIST]`
pub(super) fn getex(s: &mut dyn Keys, a: &Args) -> Frame {
    // None: leave the TTL alone; Some(None): PERSIST; Some(Some(t)): set.
    let change: Option<Option<Instant>> = match a.len() {
        2 => None,
        3 if a[2].eq_ignore_ascii_case(b"PERSIST") => Some(None),
        4 => {
            let opt = a[2].to_ascii_uppercase();
            let Some(n) = parse_i64(&a[3]) else {
                return not_integer();
            };
            if n <= 0 {
                return Frame::error("ERR invalid expire time in 'getex' command");
            }
            let n = n as u64;
            Some(Some(match opt.as_slice() {
                b"EX" => deadline_in(Duration::from_secs(n)),
                b"PX" => deadline_in(Duration::from_millis(n)),
                b"EXAT" => instant_from_unix(Duration::from_secs(n)),
                b"PXAT" => instant_from_unix(Duration::from_millis(n)),
                _ => return syntax_error(),
            }))
        }
        _ => return syntax_error(),
    };
    let Some(v) = tri!(lookup(s, &a[1], Value::as_str_mut)) else {
        note_if_missing(s, &a[1]);
        return Frame::Null;
    };
    let v = v.to_vec();
    match change {
        Some(Some(at)) if at <= Instant::now() => {
            delete(s, &a[1]);
        }
        Some(Some(at)) => {
            s.set_expiry(&a[1], Some(at));
            notify::event(GENERIC, "expire", &a[1]);
        }
        Some(None) if s.get(&a[1]).is_some_and(|e| e.expires_at().is_some()) => {
            s.set_expiry(&a[1], None);
            notify::event(GENERIC, "persist", &a[1]);
        }
        Some(None) | None => {}
    }
    Frame::Bulk(v)
}

pub(super) fn setnx(s: &mut dyn Keys, a: &Args) -> Frame {
    if s.contains(&a[1]) {
        return Frame::Integer(0);
    }
    let entry = Entry::new(Value::Str(a[2].clone().into()));
    replace(s, &a[1], entry, STRING, "set");
    Frame::Integer(1)
}

/// `SETEX key seconds value` / `PSETEX key ms value`.
pub(super) fn setex(s: &mut dyn Keys, a: &Args, unit_ms: u64) -> Frame {
    let Some(n) = parse_i64(&a[2]) else {
        return not_integer();
    };
    if n <= 0 {
        let name = String::from_utf8_lossy(&a[0]).to_lowercase();
        return Frame::error(format!("ERR invalid expire time in '{name}' command"));
    }
    let Some(ms) = (n as u64).checked_mul(unit_ms) else {
        return Frame::error("ERR invalid expire time");
    };
    let at = deadline_in(Duration::from_millis(ms));
    let entry = Entry::with_expiry(Value::Str(a[3].clone().into()), Some(at));
    replace(s, &a[1], entry, STRING, "set");
    notify::event(GENERIC, "expire", &a[1]);
    Frame::ok()
}

pub(super) fn msetnx(s: &mut dyn Keys, a: &Args) -> Frame {
    if a.len() % 2 == 0 {
        return wrong_args(&a[0]);
    }
    if a[1..].chunks_exact(2).any(|pair| s.contains(&pair[0])) {
        return Frame::Integer(0);
    }
    for pair in a[1..].chunks_exact(2) {
        let entry = Entry::new(Value::Str(pair[1].clone().into()));
        replace(s, &pair[0], entry, STRING, "set");
    }
    Frame::Integer(1)
}

pub(super) fn setrange(s: &mut dyn Keys, a: &Args) -> Frame {
    let offset = match parse_i64(&a[2]) {
        Some(n) if n >= 0 => n as usize,
        _ => return Frame::error("ERR offset is out of range"),
    };
    let value = &a[3];
    let current_len = tri!(lookup(s, &a[1], Value::as_str_mut)).map_or(0, |v| v.len());
    if value.is_empty() {
        return Frame::Integer(current_len as i64);
    }
    if offset.saturating_add(value.len()) > MAX_STRING_LEN {
        return Frame::error("ERR string exceeds maximum allowed size (proto-max-bulk-len)");
    }
    if current_len == 0 && s.get(&a[1]).is_none() {
        s.set(a[1].clone(), Entry::new(Value::Str(Vec::new().into())));
    }
    let bytes = s
        .get(&a[1])
        .and_then(|e| e.value.as_vec_mut())
        .expect("string just looked up or created");
    let end = offset + value.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[offset..end].copy_from_slice(value);
    notify::event(STRING, "setrange", &a[1]);
    Frame::Integer(bytes.len() as i64)
}

pub(super) fn getrange(s: &mut dyn Keys, a: &Args) -> Frame {
    let (Some(start), Some(end)) = (parse_i64(&a[2]), parse_i64(&a[3])) else {
        return not_integer();
    };
    let Some(v) = tri!(lookup(s, &a[1], Value::as_str_mut)) else {
        return Frame::Bulk(Vec::new());
    };
    match super::index_range(start, end, v.len()) {
        Some((from, to)) => Frame::Bulk(v[from..=to].to_vec()),
        None => Frame::Bulk(Vec::new()),
    }
}

pub(super) fn incrbyfloat(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(delta) = parse_f64(&a[2]) else {
        return not_float();
    };
    let current = match tri!(lookup(s, &a[1], Value::as_str_mut)) {
        Some(bytes) => match parse_f64(bytes) {
            Some(n) => n,
            None => return not_float(),
        },
        None => 0.0,
    };
    let next = current + delta;
    if !next.is_finite() {
        return Frame::error("ERR increment would produce NaN or Infinity");
    }
    let new_value = fmt_f64(next);
    match s.get(&a[1]).and_then(|e| e.value.as_str_mut()) {
        Some(bytes) => *bytes = new_value.as_slice().into(),
        None => s.set(
            a[1].clone(),
            Entry::new(Value::Str(new_value.clone().into())),
        ),
    }
    notify::event(STRING, "incrbyfloat", &a[1]);
    Frame::Bulk(new_value)
}
