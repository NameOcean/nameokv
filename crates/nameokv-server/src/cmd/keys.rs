use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

use super::{Args, bulk_array, not_integer, parse_i64, syntax_error};
use crate::clock::{deadline_in, instant_from_unix, instant_to_unix_ms, unix_now};
use crate::db::Store;

pub(super) fn del(s: &mut Store, a: &Args) -> Frame {
    Frame::Integer(a[1..].iter().filter(|k| s.remove(k)).count() as i64)
}

pub(super) fn exists(s: &mut Store, a: &Args) -> Frame {
    Frame::Integer(a[1..].iter().filter(|k| s.contains(k)).count() as i64)
}

pub(super) fn type_of(s: &mut Store, a: &Args) -> Frame {
    let name = s.get(&a[1]).map_or("none", |e| e.value.type_name());
    Frame::Simple(name.into())
}

pub(super) fn keys(s: &mut Store, a: &Args) -> Frame {
    bulk_array(s.keys(&a[1]))
}

/// `EXPIRE`/`PEXPIRE`; `unit_ms` is 1000 for seconds and 1 for milliseconds.
pub(super) fn expire(s: &mut Store, a: &Args, unit_ms: i64) -> Frame {
    let Some(n) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(ms) = n.checked_mul(unit_ms) else {
        return Frame::error("ERR invalid expire time in 'expire' command");
    };
    if ms <= 0 {
        return Frame::Integer(s.remove(&a[1]) as i64);
    }
    let at = deadline_in(Duration::from_millis(ms as u64));
    Frame::Integer(s.set_expiry(&a[1], Some(at)) as i64)
}

/// `TTL`/`PTTL`: -2 if missing, -1 if no TTL, otherwise time left.
pub(super) fn ttl(s: &mut Store, a: &Args, unit_ms: u128) -> Frame {
    match s.get(&a[1]) {
        None => Frame::Integer(-2),
        Some(e) => match e.expires_at() {
            None => Frame::Integer(-1),
            Some(at) => {
                let left = at.saturating_duration_since(Instant::now()).as_millis();
                // Round to the nearest unit, like the reference implementation.
                Frame::Integer(((left + unit_ms / 2) / unit_ms) as i64)
            }
        },
    }
}

pub(super) fn persist(s: &mut Store, a: &Args) -> Frame {
    let had_ttl = s.get(&a[1]).is_some_and(|e| e.expires_at().is_some());
    if had_ttl {
        s.set_expiry(&a[1], None);
    }
    Frame::Integer(had_ttl as i64)
}

/// `EXPIREAT`/`PEXPIREAT`: absolute Unix deadline; `unit_ms` as for `expire`.
pub(super) fn expire_at(s: &mut Store, a: &Args, unit_ms: i64) -> Frame {
    let Some(n) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(at_ms) = n.checked_mul(unit_ms) else {
        return Frame::error("ERR invalid expire time in 'expireat' command");
    };
    if at_ms <= unix_now().as_millis() as i64 {
        return Frame::Integer(s.remove(&a[1]) as i64);
    }
    let at = instant_from_unix(Duration::from_millis(at_ms as u64));
    Frame::Integer(s.set_expiry(&a[1], Some(at)) as i64)
}

/// `EXPIRETIME`/`PEXPIRETIME`: the absolute deadline, -1 without TTL, -2 if missing.
pub(super) fn expire_time(s: &mut Store, a: &Args, unit_ms: u64) -> Frame {
    match s.get(&a[1]) {
        None => Frame::Integer(-2),
        Some(e) => match e.expires_at() {
            None => Frame::Integer(-1),
            Some(at) => Frame::Integer((instant_to_unix_ms(at) / unit_ms) as i64),
        },
    }
}

/// `RENAME src dst` / `RENAMENX src dst`. The value keeps its TTL.
pub(super) fn rename(s: &mut Store, a: &Args, nx: bool) -> Frame {
    let (src, dst) = (&a[1], &a[2]);
    if !s.contains(src) {
        return Frame::error("ERR no such key");
    }
    if src == dst {
        return if nx { Frame::Integer(0) } else { Frame::ok() };
    }
    if nx && s.contains(dst) {
        return Frame::Integer(0);
    }
    let entry = s.take(src).expect("checked above");
    s.set(dst.clone(), entry);
    if nx { Frame::Integer(1) } else { Frame::ok() }
}

/// `COPY src dst [DB 0] [REPLACE]`. There is a single database.
pub(super) fn copy(s: &mut Store, a: &Args) -> Frame {
    let mut replace = false;
    let mut i = 3;
    while i < a.len() {
        match a[i].to_ascii_uppercase().as_slice() {
            b"REPLACE" => replace = true,
            b"DB" => {
                i += 1;
                match a.get(i).map(|n| parse_i64(n)) {
                    Some(Some(0)) => {}
                    Some(Some(_)) => return Frame::error("ERR DB index is out of range"),
                    Some(None) => return not_integer(),
                    None => return syntax_error(),
                }
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    let (src, dst) = (&a[1], &a[2]);
    if src == dst {
        return Frame::error("ERR source and destination objects are the same");
    }
    let Some(entry) = s.get(src).cloned() else {
        return Frame::Integer(0);
    };
    if !replace && s.contains(dst) {
        return Frame::Integer(0);
    }
    s.set(dst.clone(), entry);
    Frame::Integer(1)
}
