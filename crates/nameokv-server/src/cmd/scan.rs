//! `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` and `RANDOMKEY`.

use nameokv_protocol::Frame;

use super::{Args, fmt_f64, lookup, not_integer, parse_i64, syntax_error};
use crate::db::{Store, Value};
use crate::glob::glob_match;
use crate::scan::{hash, scan_range};

struct Options<'a> {
    cursor: u64,
    count: usize,
    pattern: Option<&'a [u8]>,
    type_name: Option<String>,
    no_values: bool,
}

/// Parses `cursor [MATCH p] [COUNT n] ...` starting at `a[at]`. `TYPE` is
/// accepted by SCAN only, `NOVALUES` by HSCAN only.
fn options<'a>(a: &'a Args, at: usize, command: &[u8]) -> Result<Options<'a>, Frame> {
    let cursor = std::str::from_utf8(&a[at])
        .ok()
        .and_then(|c| c.parse::<u64>().ok())
        .ok_or_else(|| Frame::error("ERR invalid cursor"))?;
    let mut o = Options {
        cursor,
        count: 10,
        pattern: None,
        type_name: None,
        no_values: false,
    };
    let mut i = at + 1;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        let value = a.get(i + 1);
        match (opt.as_slice(), value) {
            (b"MATCH", Some(p)) => o.pattern = Some(p),
            (b"COUNT", Some(n)) => {
                o.count = match parse_i64(n) {
                    Some(n) if n >= 1 => n as usize,
                    Some(_) => return Err(syntax_error()),
                    None => return Err(not_integer()),
                }
            }
            (b"TYPE", Some(t)) if command == b"SCAN" => {
                o.type_name = Some(String::from_utf8_lossy(t).to_ascii_lowercase());
            }
            (b"NOVALUES", _) if command == b"HSCAN" => {
                o.no_values = true;
                i += 1;
                continue;
            }
            _ => return Err(syntax_error()),
        }
        i += 2;
    }
    Ok(o)
}

fn reply(cursor: u64, items: Vec<Frame>) -> Frame {
    Frame::Array(vec![Frame::bulk(cursor.to_string()), Frame::Array(items)])
}

fn matches(pattern: Option<&[u8]>, item: &[u8]) -> bool {
    pattern.is_none_or(|p| glob_match(p, item))
}

pub(super) fn scan(s: &mut Store, a: &Args) -> Frame {
    let o = tri!(options(a, 1, b"SCAN"));
    let (keys, next) = s.scan(o.cursor, o.count);
    let items = keys
        .into_iter()
        .filter(|k| matches(o.pattern, k))
        .filter(|k| {
            o.type_name
                .as_deref()
                .is_none_or(|t| s.get(k).is_some_and(|e| e.value.type_name() == t))
        })
        .map(Frame::Bulk)
        .collect();
    reply(next, items)
}

pub(super) fn hscan(s: &mut Store, a: &Args) -> Frame {
    let o = tri!(options(a, 2, b"HSCAN"));
    let Some(h) = tri!(lookup(s, &a[1], Value::as_hash_mut)) else {
        return reply(0, vec![]);
    };
    let (pairs, next) = scan_range(h.iter(), |(f, _)| hash(f), h.len(), o.cursor, o.count);
    let mut items = Vec::new();
    for (field, value) in pairs.into_iter().filter(|(f, _)| matches(o.pattern, f)) {
        items.push(Frame::Bulk(field.clone()));
        if !o.no_values {
            items.push(Frame::Bulk(value.clone()));
        }
    }
    reply(next, items)
}

pub(super) fn sscan(s: &mut Store, a: &Args) -> Frame {
    let o = tri!(options(a, 2, b"SSCAN"));
    let Some(set) = tri!(lookup(s, &a[1], Value::as_set_mut)) else {
        return reply(0, vec![]);
    };
    let (members, next) = scan_range(set.iter(), |m| hash(m), set.len(), o.cursor, o.count);
    let items = members
        .into_iter()
        .filter(|m| matches(o.pattern, m))
        .map(|m| Frame::Bulk(m.clone()))
        .collect();
    reply(next, items)
}

pub(super) fn zscan(s: &mut Store, a: &Args) -> Frame {
    let o = tri!(options(a, 2, b"ZSCAN"));
    let Some(z) = tri!(lookup(s, &a[1], Value::as_zset_mut)) else {
        return reply(0, vec![]);
    };
    let (members, next) = scan_range(z.iter(), |(m, _)| hash(m), z.len(), o.cursor, o.count);
    let mut items = Vec::new();
    for (member, score) in members.into_iter().filter(|(m, _)| matches(o.pattern, m)) {
        items.push(Frame::Bulk(member.to_vec()));
        items.push(Frame::Bulk(fmt_f64(score)));
    }
    reply(next, items)
}

pub(super) fn randomkey(s: &mut Store) -> Frame {
    s.random_key().map_or(Frame::Null, Frame::Bulk)
}
