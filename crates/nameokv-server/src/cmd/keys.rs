use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

use super::{
    Args, bulk_array, delete, not_integer, note_overwritten, parse_i64, syntax_error, type_before,
};
use crate::clock::{instant_from_unix, instant_to_unix_ms, unix_now};
use crate::db::{Entry, Keys, Keyspace, Value};
use crate::notify::{self, GENERIC};

pub(super) fn del(s: &mut dyn Keys, a: &Args) -> Frame {
    Frame::Integer(a[1..].iter().filter(|k| delete(s, k)).count() as i64)
}

pub(super) fn exists(s: &mut dyn Keys, a: &Args) -> Frame {
    Frame::Integer(a[1..].iter().filter(|k| s.contains(k)).count() as i64)
}

pub(super) fn type_of(s: &mut dyn Keys, a: &Args) -> Frame {
    let name = s.get(&a[1]).map_or("none", |e| e.value.type_name());
    Frame::Simple(name.into())
}

pub(super) fn keys(s: &mut dyn Keys, a: &Args) -> Frame {
    bulk_array(s.store().keys(&a[1]))
}

/// `EXPIRE`/`PEXPIRE` (`base_ms`: the current Unix time) and
/// `EXPIREAT`/`PEXPIREAT` (`base_ms`: 0), `key time [NX | XX | GT | LT]`.
/// `unit_ms` is 1000 for seconds and 1 for milliseconds. Replies 1 if the
/// deadline was set (or had passed, which deletes the key), and 0 if
/// nothing changed: no such key, or the condition wasn't met.
pub(super) fn expire(s: &mut dyn Keys, a: &Args, unit_ms: i64, base_ms: i64) -> Frame {
    let only_if = match ExpireCondition::parse(&a[3..]) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let Some(n) = parse_i64(&a[2]) else {
        return not_integer();
    };
    let Some(at_ms) = n
        .checked_mul(unit_ms)
        .and_then(|ms| ms.checked_add(base_ms))
    else {
        return Frame::error(format!(
            "ERR invalid expire time in '{}' command",
            String::from_utf8_lossy(&a[0]).to_lowercase()
        ));
    };
    let Some(entry) = s.get(&a[1]) else {
        return Frame::Integer(0);
    };
    if !only_if.met(at_ms, entry.expires_at()) {
        return Frame::Integer(0);
    }
    if at_ms <= unix_now().as_millis() as i64 {
        return Frame::Integer(delete(s, &a[1]) as i64);
    }
    let at = instant_from_unix(Duration::from_millis(at_ms as u64));
    let set = s.set_expiry(&a[1], Some(at));
    if set {
        notify::event(GENERIC, "expire", &a[1]);
    }
    Frame::Integer(set as i64)
}

/// The options of the `EXPIRE` family: when to set the new deadline. `XX`
/// goes with `GT` or `LT`; the other combinations are errors.
#[derive(Default)]
struct ExpireCondition {
    nx: bool,
    xx: bool,
    gt: bool,
    lt: bool,
}

impl ExpireCondition {
    fn parse(options: &Args) -> Result<Self, Frame> {
        let mut c = Self::default();
        for o in options {
            match o.to_ascii_uppercase().as_slice() {
                b"NX" => c.nx = true,
                b"XX" => c.xx = true,
                b"GT" => c.gt = true,
                b"LT" => c.lt = true,
                _ => {
                    return Err(Frame::error(format!(
                        "ERR Unsupported option {}",
                        String::from_utf8_lossy(o)
                    )));
                }
            }
        }
        if c.nx && (c.xx || c.gt || c.lt) {
            return Err(Frame::error(
                "ERR NX and XX, GT or LT options at the same time are not compatible",
            ));
        }
        if c.gt && c.lt {
            return Err(Frame::error(
                "ERR GT and LT options at the same time are not compatible",
            ));
        }
        Ok(c)
    }

    /// Whether a key whose deadline is `current` may get the deadline
    /// `at_ms`. No deadline counts as an infinite one for `GT` and `LT`.
    fn met(&self, at_ms: i64, current: Option<Instant>) -> bool {
        let Some(current) = current else {
            return !self.xx && !self.gt;
        };
        if self.nx {
            return false;
        }
        if !self.gt && !self.lt {
            return true; // no clock read for the plain form
        }
        let current_ms = instant_to_unix_ms(current) as i64;
        (!self.gt || at_ms > current_ms) && (!self.lt || at_ms < current_ms)
    }
}

/// `TTL`/`PTTL`: -2 if missing, -1 if no TTL, otherwise time left.
pub(super) fn ttl(s: &mut dyn Keys, a: &Args, unit_ms: u128) -> Frame {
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

pub(super) fn persist(s: &mut dyn Keys, a: &Args) -> Frame {
    let had_ttl = s.get(&a[1]).is_some_and(|e| e.expires_at().is_some());
    if had_ttl {
        s.set_expiry(&a[1], None);
        notify::event(GENERIC, "persist", &a[1]);
    }
    Frame::Integer(had_ttl as i64)
}

/// `EXPIRETIME`/`PEXPIRETIME`: the absolute deadline, -1 without TTL, -2 if missing.
pub(super) fn expire_time(s: &mut dyn Keys, a: &Args, unit_ms: u64) -> Frame {
    match s.get(&a[1]) {
        None => Frame::Integer(-2),
        Some(e) => match e.expires_at() {
            None => Frame::Integer(-1),
            Some(at) => Frame::Integer((instant_to_unix_ms(at) / unit_ms) as i64),
        },
    }
}

/// Stores `entry` at `dst` for `RENAME` and `COPY`, which delete what is
/// there first: the key is `new` even when it replaces one. Returns the
/// types for [`note_overwritten`].
fn put_over(s: &mut dyn Keys, dst: &[u8], entry: Entry) -> (Option<&'static str>, &'static str) {
    let before = type_before(s, dst);
    let now = entry.value.type_name();
    s.set(dst.to_vec(), entry);
    if before.is_some() {
        notify::event(notify::NEW, "new", dst);
    }
    (before, now)
}

/// `RENAME src dst` / `RENAMENX src dst`. The value keeps its TTL.
pub(super) fn rename(s: &mut dyn Keys, a: &Args, nx: bool) -> Frame {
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
    let (before, now) = put_over(s, dst, entry);
    notify::event(GENERIC, "rename_from", src);
    notify::event(GENERIC, "rename_to", dst);
    note_overwritten(dst, before, now);
    if nx { Frame::Integer(1) } else { Frame::ok() }
}

/// `COPY src dst [DB 0] [REPLACE]`. There is a single database.
pub(super) fn copy(s: &mut dyn Keys, a: &Args) -> Frame {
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
    let (before, now) = put_over(s, dst, entry);
    notify::event(GENERIC, "copy_to", dst);
    note_overwritten(dst, before, now);
    Frame::Integer(1)
}

/// Parses a database number argument.
fn db_index(ks: &Keyspace, raw: &[u8]) -> Result<usize, Frame> {
    match parse_i64(raw) {
        Some(n) if n >= 0 && (n as usize) < ks.databases() => Ok(n as usize),
        Some(_) => Err(Frame::error("ERR DB index is out of range")),
        None => Err(not_integer()),
    }
}

/// `MOVE key db`: moves a key (with its TTL) from the current database.
pub(super) fn move_key(ks: &mut Keyspace, current: usize, a: &Args) -> Frame {
    let target = tri!(db_index(ks, &a[2]));
    if target == current {
        return Frame::error("ERR source and destination objects are the same");
    }
    let key = &a[1];
    if !ks.db(current).contains(key) || notify::in_db(target, || ks.db(target).contains(key)) {
        return Frame::Integer(0);
    }
    let entry = ks.db(current).take(key).expect("checked above");
    notify::in_db(target, || ks.db(target).set(key.clone(), entry));
    notify::event(GENERIC, "move_from", key);
    notify::in_db(target, || notify::event(GENERIC, "move_to", key));
    Frame::Integer(1)
}

/// `SWAPDB a b`: every client of one database now sees the other's data.
pub(super) fn swapdb(ks: &mut Keyspace, a: &Args) -> Frame {
    let first = match db_index(ks, &a[1]) {
        Err(_) if parse_i64(&a[1]).is_none() => return Frame::error("ERR invalid first DB index"),
        other => tri!(other),
    };
    let second = match db_index(ks, &a[2]) {
        Err(_) if parse_i64(&a[2]).is_none() => {
            return Frame::error("ERR invalid second DB index");
        }
        other => tri!(other),
    };
    ks.swap(first, second);
    Frame::ok()
}

/// The encoding the reference server would report for `value` with its
/// default size limits (`*-max-listpack-*`, `set-max-intset-entries`).
fn encoding(value: &Value) -> &'static str {
    match value {
        Value::Str(v) => {
            if v.len() <= 20 && parse_i64(v).is_some_and(|n| n.to_string().as_bytes() == &v[..]) {
                "int"
            } else if v.len() <= 44 {
                "embstr"
            } else {
                "raw"
            }
        }
        Value::List(l) => {
            // One listpack node holds up to 8 KB.
            let bytes: usize = l.iter().map(|v| v.len() + 11).sum();
            if bytes <= 8192 {
                "listpack"
            } else {
                "quicklist"
            }
        }
        Value::Set(set) => set.encoding(),
        Value::Hash(h) => h.encoding(),
        Value::ZSet(z) => z.encoding(),
        Value::Stream(_) => "stream",
    }
}

/// `OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ|HELP`.
pub(super) fn object(s: &mut dyn Keys, a: &Args) -> Frame {
    let sub = a[1].to_ascii_uppercase();
    if sub == b"HELP" {
        return bulk_array(
            [
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key>",
                "    Return the kind of internal representation used in order to store the value",
                "    associated with a <key>.",
                "FREQ <key>",
                "    Return the access frequency index of the <key>. The returned integer is",
                "    proportional to the logarithm of the recent access frequency of the key.",
                "IDLETIME <key>",
                "    Return the idle time of the <key>, that is the approximated number of",
                "    seconds elapsed since the last access to the key.",
                "REFCOUNT <key>",
                "    Return the number of references of the value associated with the specified",
                "    <key>.",
                "HELP",
                "    Print this help.",
            ]
            .iter()
            .map(|l| l.as_bytes().to_vec())
            .collect::<Vec<_>>(),
        );
    }
    let known = [&b"ENCODING"[..], b"REFCOUNT", b"IDLETIME", b"FREQ"];
    if !known.contains(&sub.as_slice()) || a.len() != 3 {
        return Frame::error(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try OBJECT HELP.",
            String::from_utf8_lossy(&a[1])
        ));
    }
    let Some(entry) = s.get_untouched(&a[2]) else {
        return Frame::Null;
    };
    let now = crate::evict::now();
    match sub.as_slice() {
        b"ENCODING" => Frame::bulk(encoding(&entry.value)),
        b"REFCOUNT" => Frame::Integer(1),
        b"IDLETIME" if !crate::evict::lfu() => {
            Frame::Integer(crate::evict::idle_seconds(entry.access(), now) as i64)
        }
        b"IDLETIME" => Frame::error(
            "ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that \
             when switching between policies at runtime LRU and LFU data will take some time to \
             adjust.",
        ),
        b"FREQ" if crate::evict::lfu() => {
            Frame::Integer(i64::from(crate::evict::frequency(entry.access(), now)))
        }
        _ => Frame::error(
            "ERR An LFU maxmemory policy is not selected, access frequency not tracked. \
             Please note that when switching between policies at runtime LRU and LFU data \
             will take some time to adjust.",
        ),
    }
}

/// `DUMP key`
pub(super) fn dump(s: &mut dyn Keys, a: &Args) -> Frame {
    match s.get(&a[1]) {
        Some(entry) => Frame::Bulk(crate::rdb::dump(&entry.value)),
        None => Frame::Null,
    }
}

/// `RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds]
/// [FREQ frequency]`
pub(super) fn restore(s: &mut dyn Keys, a: &Args) -> Frame {
    let (mut replace, mut absttl) = (false, false);
    let (mut idle, mut freq): (Option<u64>, Option<u8>) = (None, None);
    let mut i = 4;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        let next = a.get(i + 1);
        match opt.as_slice() {
            b"REPLACE" => replace = true,
            b"ABSTTL" => absttl = true,
            b"IDLETIME" if next.is_some() && freq.is_none() => {
                match parse_i64(next.expect("checked")) {
                    Some(n) if n >= 0 => idle = Some(n as u64),
                    Some(_) => return Frame::error("ERR Invalid IDLETIME value, must be >= 0"),
                    None => return not_integer(),
                }
                i += 1;
            }
            b"FREQ" if next.is_some() && idle.is_none() => {
                match parse_i64(next.expect("checked")) {
                    Some(n) if (0..=255).contains(&n) => freq = Some(n as u8),
                    Some(_) => {
                        return Frame::error("ERR Invalid FREQ value, must be >= 0 and <= 255");
                    }
                    None => return not_integer(),
                }
                i += 1;
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    if !replace && s.contains(&a[1]) {
        return Frame::error("BUSYKEY Target key name already exists.");
    }
    let ttl = match parse_i64(&a[2]) {
        Some(t) if t >= 0 => t,
        Some(_) => return Frame::error("ERR Invalid TTL value, must be >= 0"),
        None => return not_integer(),
    };
    let value = match crate::rdb::restore(&a[3]) {
        Ok(v) => v,
        Err(crate::rdb::RestoreError::VersionOrChecksum) => {
            return Frame::error("ERR DUMP payload version or checksum are wrong");
        }
        Err(crate::rdb::RestoreError::BadData) => return Frame::error("ERR Bad data format"),
        Err(crate::rdb::RestoreError::Unsupported(what)) => {
            return Frame::error(format!("ERR unsupported in this version: {what}"));
        }
    };
    let now_ms = crate::clock::unix_now().as_millis() as i64;
    let at_ms = match (ttl, absttl) {
        (0, _) => None,
        (t, true) => Some(t),
        (t, false) => Some(now_ms.saturating_add(t)),
    };
    let before = type_before(s, &a[1]);
    let replaced = s.remove(&a[1]);
    if at_ms.is_some_and(|at| at <= now_ms) {
        if replaced {
            notify::event(GENERIC, "del", &a[1]);
        }
        // Already expired: nothing to store (a replaced key is gone).
        return Frame::ok();
    }
    let expires = at_ms
        .map(|at| crate::clock::instant_from_unix(std::time::Duration::from_millis(at as u64)));
    let now = value.type_name();
    let stamp = crate::evict::restored(idle, freq, crate::evict::now());
    s.set(
        a[1].clone(),
        Entry::with_expiry(value, expires).with_access(stamp),
    );
    notify::event(GENERIC, "restore", &a[1]);
    note_overwritten(&a[1], before, now);
    Frame::ok()
}
