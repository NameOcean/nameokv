use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

use super::{Args, lookup, not_integer, parse_i64, syntax_error, wrong_args, wrong_type};
use crate::clock::{deadline_in, instant_from_unix};
use crate::db::{Entry, Store, Value};

pub(super) fn get(s: &mut Store, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_str_mut)) {
        Some(v) => Frame::Bulk(v.clone()),
        None => Frame::Null,
    }
}

pub(super) fn mget(s: &mut Store, a: &Args) -> Frame {
    // MGET never fails: non-string keys read as nil.
    Frame::Array(
        a[1..]
            .iter()
            .map(|k| match s.get(k).and_then(|e| e.value.as_str_mut()) {
                Some(v) => Frame::Bulk(v.clone()),
                None => Frame::Null,
            })
            .collect(),
    )
}

pub(super) fn mset(s: &mut Store, a: &Args) -> Frame {
    if a.len() % 2 == 0 {
        return wrong_args(&a[0]);
    }
    for pair in a[1..].chunks_exact(2) {
        s.set(pair[0].clone(), Entry::new(Value::Str(pair[1].clone())));
    }
    Frame::ok()
}

pub(super) fn append(s: &mut Store, a: &Args) -> Frame {
    let (key, extra) = (&a[1], &a[2]);
    match tri!(lookup(s, key, Value::as_str_mut)) {
        Some(bytes) => {
            bytes.extend_from_slice(extra);
            Frame::Integer(bytes.len() as i64)
        }
        None => {
            s.set(key.clone(), Entry::new(Value::Str(extra.clone())));
            Frame::Integer(extra.len() as i64)
        }
    }
}

pub(super) fn strlen(s: &mut Store, a: &Args) -> Frame {
    let len = tri!(lookup(s, &a[1], Value::as_str_mut)).map_or(0, |v| v.len());
    Frame::Integer(len as i64)
}

pub(super) fn incrby(s: &mut Store, a: &Args, negate: bool) -> Frame {
    let delta = parse_i64(&a[2]).and_then(|n| if negate { n.checked_neg() } else { Some(n) });
    match delta {
        Some(n) => incr_by(s, &a[1], n),
        None => not_integer(),
    }
}

pub(super) fn incr_by(s: &mut Store, key: &[u8], delta: i64) -> Frame {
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
        Some(bytes) => *bytes = new_value,
        None => s.set(key.to_vec(), Entry::new(Value::Str(new_value))),
    }
    Frame::Integer(next)
}

/// `SET key value [NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ts-ms|KEEPTTL]`
pub(super) fn set(s: &mut Store, a: &Args) -> Frame {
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
                (Value::Str(v), true) => Some(v.clone()),
                (_, true) => return wrong_type(),
                (_, false) => None,
            };
            (true, old_value, old_expiry)
        }
        None => (false, None, None),
    };
    let old_reply = || old_value.clone().map_or(Frame::Null, Frame::Bulk);

    if (nx && exists) || (xx && !exists) {
        return if get_old { old_reply() } else { Frame::Null };
    }
    let expiry = if keep_ttl { old_expiry } else { expires_at };
    s.set(
        key.clone(),
        Entry::with_expiry(Value::Str(value.clone()), expiry),
    );
    if get_old { old_reply() } else { Frame::ok() }
}
