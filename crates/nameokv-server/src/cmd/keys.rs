use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

use super::{Args, bulk_array, not_integer, parse_i64};
use crate::clock::deadline_in;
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
