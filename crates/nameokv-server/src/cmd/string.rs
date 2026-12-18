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

/// A condition on a key's current value: `SET`'s and `DELEX`'s `IFEQ`,
/// `IFNE`, `IFDEQ` and `IFDNE`.
#[derive(Clone, Copy, PartialEq)]
enum CondKind {
    Eq,
    Ne,
    DigestEq,
    DigestNe,
}

impl CondKind {
    fn parse(word: &[u8]) -> Option<CondKind> {
        let upper = word.to_ascii_uppercase();
        Some(match upper.as_slice() {
            b"IFEQ" => CondKind::Eq,
            b"IFNE" => CondKind::Ne,
            b"IFDEQ" => CondKind::DigestEq,
            b"IFDNE" => CondKind::DigestNe,
            _ => return None,
        })
    }

    /// Whether the condition holds for `current` (`None`: no such key).
    /// A digest must be 16 characters, checked only against a value.
    fn holds(self, arg: &[u8], current: Option<&[u8]>) -> Result<bool, Frame> {
        let Some(value) = current else {
            return Ok(matches!(self, CondKind::Ne | CondKind::DigestNe));
        };
        Ok(match self {
            CondKind::Eq => value == arg,
            CondKind::Ne => value != arg,
            CondKind::DigestEq | CondKind::DigestNe => {
                if arg.len() != 16 {
                    return Err(Frame::error(
                        "ERR must be exactly 16 hexadecimal characters",
                    ));
                }
                let same = digest_hex(value).eq_ignore_ascii_case(arg);
                same == (self == CondKind::DigestEq)
            }
        })
    }
}

/// The XXH3 digest of a string value, as `DIGEST` shows it: 16 lowercase
/// hexadecimal digits.
pub(super) fn digest_hex(value: &[u8]) -> Vec<u8> {
    format!("{:016x}", xxhash_rust::xxh3::xxh3_64(value)).into_bytes()
}

/// The options of `SET` (and, without `GET` and conditions, `MSETEX`).
#[derive(Default)]
struct SetOptions {
    nx: bool,
    xx: bool,
    get: bool,
    keep_ttl: bool,
    expires_at: Option<Instant>,
    cond: Option<(CondKind, Vec<u8>)>,
}

/// Parses `[NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ts-ms|KEEPTTL]
/// [IFEQ v|IFNE v|IFDEQ d|IFDNE d]` from `a[from..]` as the reference
/// server does: an option may repeat (the last value wins), two of a kind
/// are a syntax error, and the expiry's number is checked only once every
/// option has been read. `full` allows `GET` and the conditions.
fn parse_set_options(a: &Args, from: usize, full: bool) -> Result<SetOptions, Frame> {
    #[derive(Clone, Copy, PartialEq)]
    enum Unit {
        Ex,
        Px,
        ExAt,
        PxAt,
    }
    let mut o = SetOptions::default();
    let mut expiry: Option<(Unit, &[u8])> = None;
    let mut i = from;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        let next = a.get(i + 1);
        let unit = match opt.as_slice() {
            b"EX" => Some(Unit::Ex),
            b"PX" => Some(Unit::Px),
            b"EXAT" => Some(Unit::ExAt),
            b"PXAT" => Some(Unit::PxAt),
            _ => None,
        };
        let cond = if full { CondKind::parse(&opt) } else { None };
        match opt.as_slice() {
            b"NX" if !o.xx => o.nx = true,
            b"XX" if !o.nx => o.xx = true,
            b"GET" if full => o.get = true,
            b"KEEPTTL" if expiry.is_none() => o.keep_ttl = true,
            _ if unit.is_some() && next.is_some() => {
                let unit = unit.expect("checked");
                if o.keep_ttl || expiry.is_some_and(|(u, _)| u != unit) {
                    return Err(syntax_error());
                }
                expiry = Some((unit, next.expect("checked")));
                i += 1;
            }
            _ if cond.is_some() && next.is_some() => {
                let kind = cond.expect("checked");
                if o.cond.as_ref().is_some_and(|(k, _)| *k != kind) {
                    return Err(syntax_error());
                }
                o.cond = Some((kind, next.expect("checked").clone()));
                i += 1;
            }
            _ => return Err(syntax_error()),
        }
        i += 1;
    }
    if let Some((unit, raw)) = expiry {
        let n = parse_i64(raw).ok_or_else(not_integer)?;
        let seconds = matches!(unit, Unit::Ex | Unit::ExAt);
        if n <= 0 || (seconds && n > i64::MAX / 1000) {
            let name = String::from_utf8_lossy(&a[0]).to_lowercase();
            return Err(Frame::error(format!(
                "ERR invalid expire time in '{name}' command"
            )));
        }
        let n = n as u64;
        o.expires_at = Some(match unit {
            Unit::Ex => deadline_in(Duration::from_secs(n)),
            Unit::Px => deadline_in(Duration::from_millis(n)),
            Unit::ExAt => instant_from_unix(Duration::from_secs(n)),
            Unit::PxAt => instant_from_unix(Duration::from_millis(n)),
        });
    }
    Ok(o)
}

/// `SET key value [NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ts-ms|KEEPTTL]
/// [IFEQ v|IFNE v|IFDEQ digest|IFDNE digest]`
pub(super) fn set(s: &mut dyn Keys, a: &Args) -> Frame {
    let (key, value) = (&a[1], &a[2]);
    let o = tri!(parse_set_options(a, 3, true));

    let (exists, old_value, old_expiry) = match s.get(key) {
        Some(e) => {
            let old_expiry = e.expires_at();
            let old_value = match &e.value {
                Value::Str(v) if o.get || o.cond.is_some() => Some(v.to_vec()),
                Value::Str(_) => None,
                _ if o.get || o.cond.is_some() => return wrong_type(),
                _ => None,
            };
            (true, old_value, old_expiry)
        }
        None => (false, None, None),
    };
    if o.get && !exists {
        note_if_missing(s, key);
    }
    let old_reply = || old_value.clone().map_or(Frame::Null, Frame::Bulk);
    let cond_holds = match &o.cond {
        Some((kind, arg)) => tri!(kind.holds(arg, old_value.as_deref())),
        None => true,
    };

    if (o.nx && exists) || (o.xx && !exists) || !cond_holds {
        return if o.get { old_reply() } else { Frame::Null };
    }
    let expiry = if o.keep_ttl { old_expiry } else { o.expires_at };
    let entry = Entry::with_expiry(Value::Str(value.clone().into()), expiry);
    replace(s, key, entry, STRING, "set");
    if o.expires_at.is_some() {
        notify::event(GENERIC, "expire", key);
    }
    if o.get { old_reply() } else { Frame::ok() }
}

/// `MSETEX numkeys key value [key value ...] [NX|XX] [EX s|PX ms|EXAT ts|
/// PXAT ts-ms|KEEPTTL]`: sets every key, or (`NX`, `XX`) none of them.
pub(super) fn msetex(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(n) = msetex_numkeys(a) else {
        return Frame::error("ERR invalid numkeys value");
    };
    let Some(opts_at) = n.checked_mul(2).map(|k| k + 2).filter(|&at| at <= a.len()) else {
        return Frame::error("ERR wrong number of key-value pairs");
    };
    let o = tri!(parse_set_options(a, opts_at, false));
    let pairs = &a[2..opts_at];
    let keys = || pairs.iter().step_by(2);
    if (o.nx && keys().any(|k| s.contains(k))) || (o.xx && !keys().all(|k| s.contains(k))) {
        return Frame::Integer(0);
    }
    for pair in pairs.chunks_exact(2) {
        let expiry = if o.keep_ttl {
            s.get(&pair[0]).and_then(|e| e.expires_at())
        } else {
            o.expires_at
        };
        // As upstream: new or overwritten, then expire, then set.
        let before = super::type_before(s, &pair[0]);
        s.set(
            pair[0].clone(),
            Entry::with_expiry(Value::Str(pair[1].clone().into()), expiry),
        );
        super::note_overwritten(&pair[0], before, "string");
        if o.expires_at.is_some() {
            notify::event(GENERIC, "expire", &pair[0]);
        }
        notify::event(STRING, "set", &pair[0]);
    }
    Frame::Integer(1)
}

/// `MSETEX`'s key count: 1 to `i32::MAX`, as in the reference server.
pub(super) fn msetex_numkeys(a: &Args) -> Option<usize> {
    parse_i64(a.get(1)?)
        .filter(|&n| (1..=i32::MAX as i64).contains(&n))
        .map(|n| n as usize)
}

/// `DIGEST key`: the XXH3 digest of a string value, or nil.
pub(super) fn digest(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(lookup(s, &a[1], Value::as_str_mut)) {
        Some(v) => Frame::Bulk(digest_hex(v)),
        None => Frame::Null,
    }
}

/// `DELEX key [IFEQ value|IFNE value|IFDEQ digest|IFDNE digest]`: deletes
/// the key (of any type), or with a condition a string key that meets it.
pub(super) fn delex(s: &mut dyn Keys, a: &Args) -> Frame {
    let key = &a[1];
    match a.len() {
        2 => return Frame::Integer(delete(s, key) as i64),
        4 => {}
        _ => return wrong_args(&a[0]),
    }
    let current = match s.get(key) {
        None => {
            note_if_missing(s, key);
            return Frame::Integer(0);
        }
        Some(e) => match e.value.as_str_mut() {
            Some(v) => v.to_vec(),
            None => {
                return Frame::error(
                    "ERR Key should be of string type if conditions are specified",
                );
            }
        },
    };
    let Some(kind) = CondKind::parse(&a[2]) else {
        return Frame::error("ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE");
    };
    if tri!(kind.holds(&a[3], Some(&current))) {
        Frame::Integer(delete(s, key) as i64)
    } else {
        Frame::Integer(0)
    }
}

/// `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]`: the
/// longest common subsequence of two strings, computed and walked back as
/// the reference server does, so `IDX` lists the same ranges.
pub(super) fn lcs(s: &mut dyn Keys, a: &Args) -> Frame {
    let mut value = |key: &[u8]| -> Result<Vec<u8>, ()> {
        match s.get(key) {
            None => Ok(Vec::new()),
            Some(e) => e.value.as_str_mut().map(|v| v.to_vec()).ok_or(()),
        }
    };
    let (x, y) = (value(&a[1]), value(&a[2]));
    let (Ok(x), Ok(y)) = (x, y) else {
        return Frame::error("ERR The specified keys must contain string values");
    };
    let (mut get_len, mut get_idx, mut with_len) = (false, false, false);
    let mut min_len: u64 = 0;
    let mut i = 3;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"IDX" => get_idx = true,
            b"LEN" => get_len = true,
            b"WITHMATCHLEN" => with_len = true,
            b"MINMATCHLEN" if i + 1 < a.len() => {
                let Some(n) = parse_i64(&a[i + 1]) else {
                    return not_integer();
                };
                min_len = n.max(0) as u64;
                i += 1;
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    if get_idx && get_len {
        return Frame::error("ERR If you want both the length and indexes, please just use IDX.");
    }
    let (alen, blen) = (x.len(), y.len());
    if alen >= u32::MAX as usize - 1 || blen >= u32::MAX as usize - 1 {
        return Frame::error("ERR String too long for LCS");
    }
    let cells = (alen as u64 + 1) * (blen as u64 + 1);
    if cells * 4 > MAX_STRING_LEN as u64 {
        return Frame::error(
            "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
        );
    }
    let width = blen + 1;
    let mut table = vec![0u32; cells as usize];
    for i in 1..=alen {
        for j in 1..=blen {
            table[i * width + j] = if x[i - 1] == y[j - 1] {
                table[(i - 1) * width + j - 1] + 1
            } else {
                table[(i - 1) * width + j].max(table[i * width + j - 1])
            };
        }
    }
    let total = table[alen * width + blen] as usize;
    if get_len {
        return Frame::Integer(total as i64);
    }

    // Walk back from the end, collecting the string and the ranges.
    let mut result = vec![0u8; total];
    let mut matches = Vec::new();
    let mut left = total;
    let (mut i, mut j) = (alen, blen);
    // a_start == alen: no range open.
    let (mut a_start, mut a_end, mut b_start, mut b_end) = (alen, 0, 0, 0);
    while i > 0 && j > 0 {
        let mut emit = false;
        if x[i - 1] == y[j - 1] {
            result[left - 1] = x[i - 1];
            if a_start == alen {
                (a_start, a_end, b_start, b_end) = (i - 1, i - 1, j - 1, j - 1);
            } else if a_start == i && b_start == j {
                a_start -= 1;
                b_start -= 1;
            } else {
                emit = true;
            }
            if a_start == 0 || b_start == 0 {
                emit = true;
            }
            left -= 1;
            i -= 1;
            j -= 1;
        } else {
            if table[(i - 1) * width + j] > table[i * width + j - 1] {
                i -= 1;
            } else {
                j -= 1;
            }
            if a_start != alen {
                emit = true;
            }
        }
        if emit {
            let len = (a_end - a_start + 1) as u64;
            if get_idx && (min_len == 0 || len >= min_len) {
                let range = |from: usize, to: usize| {
                    Frame::Array(vec![Frame::Integer(from as i64), Frame::Integer(to as i64)])
                };
                let mut item = vec![range(a_start, a_end), range(b_start, b_end)];
                if with_len {
                    item.push(Frame::Integer(len as i64));
                }
                matches.push(Frame::Array(item));
            }
            a_start = alen;
        }
    }
    if get_idx {
        Frame::Map(vec![
            Frame::bulk("matches"),
            Frame::Array(matches),
            Frame::bulk("len"),
            Frame::Integer(total as i64),
        ])
    } else {
        Frame::Bulk(result)
    }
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
