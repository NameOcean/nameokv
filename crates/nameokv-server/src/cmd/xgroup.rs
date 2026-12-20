//! Stream consumer groups: `XGROUP`, `XREADGROUP`, `XACK`, `XPENDING`,
//! `XCLAIM`, `XAUTOCLAIM`, plus `XSETID` and `XINFO`. Arguments are parsed
//! and checked in the reference server's order, so a bad call fails with
//! the same error there and here.
//!
//! What a group command changes depends on the time and on what was
//! pending, so it isn't logged as given: like the reference server, it
//! logs its effects (an `XCLAIM ... FORCE JUSTID` per entry it handed out,
//! then `XGROUP SETID`), collected with [`effect`] and taken by the AOF
//! writer with [`take_effects`].

use std::cell::RefCell;

use nameokv_protocol::Frame;

use super::stream::{
    entry_frame, invalid_id, parse_id, parse_read, range_bound, stream_at, strict_id,
};
use super::{Args, not_integer, parse_i64, syntax_error, wrong_type};
use crate::db::{Bytes, Entry, Keys, Value};
use crate::notify::{self, STREAM};
use crate::stream::{Group, Pending, Stream, StreamId};

thread_local! {
    static EFFECTS: RefCell<Vec<Vec<Bytes>>> = const { RefCell::new(Vec::new()) };
}

fn effect(entry: Vec<Bytes>) {
    EFFECTS.with(|e| e.borrow_mut().push(entry));
}

fn clear_effects() {
    EFFECTS.with(|e| e.borrow_mut().clear());
}

/// What the group command that just ran on this thread changed, as
/// commands to log in its place.
pub(super) fn take_effects() -> Vec<Vec<Bytes>> {
    EFFECTS.with(|e| std::mem::take(&mut *e.borrow_mut()))
}

/// The event of a consumer made by its first use, or asked for.
fn note_consumer(created: bool, key: &[u8]) {
    if created {
        notify::event(STREAM, "xgroup-createconsumer", key);
    }
}

fn now_ms() -> u64 {
    crate::clock::unix_now().as_millis() as u64
}

fn text(b: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(b)
}

fn b(s: &str) -> Bytes {
    s.as_bytes().to_vec()
}

fn num(n: impl ToString) -> Bytes {
    n.to_string().into_bytes()
}

fn no_key() -> Frame {
    Frame::error("ERR no such key")
}

/// `-NOGROUP` as XPENDING, XCLAIM and XAUTOCLAIM give it.
fn no_key_or_group(key: &[u8], group: &[u8]) -> Frame {
    Frame::error(format!(
        "NOGROUP No such key '{}' or consumer group '{}'",
        text(key),
        text(group)
    ))
}

/// `-NOGROUP` as XGROUP and XINFO give it.
fn no_group(key: &[u8], group: &[u8]) -> Frame {
    Frame::error(format!(
        "NOGROUP No such consumer group '{}' for key name '{}'",
        text(group),
        text(key)
    ))
}

fn subcommand_syntax(cmd: &str, a: &Args) -> Frame {
    Frame::error(format!(
        "ERR unknown subcommand or wrong number of arguments for '{}'. Try {cmd} HELP.",
        text(&a[1])
    ))
}

fn help(cmd: &str, lines: &[&str]) -> Frame {
    let mut out = vec![Frame::Simple(
        format!("{cmd} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:").into(),
    )];
    out.extend(lines.iter().map(|l| Frame::Simple(l.to_string().into())));
    out.push(Frame::Simple("HELP".into()));
    out.push(Frame::Simple("    Print this help.".into()));
    Frame::Array(out)
}

fn id_frame(id: StreamId) -> Frame {
    Frame::Bulk(id.to_bytes())
}

/// `-1` for an unknown read count, as the reference server logs it.
fn entries_read_arg(g: &Group) -> Bytes {
    match g.entries_read {
        Some(n) => num(n),
        None => b("-1"),
    }
}

/// The `XCLAIM` that makes a replica (or the log) hand `id` to the
/// consumer that has it now, as the reference server logs it.
fn claim_effect(
    key: &[u8],
    group: &[u8],
    id: StreamId,
    p: &Pending,
    last_id: StreamId,
) -> Vec<Bytes> {
    vec![
        b("XCLAIM"),
        key.to_vec(),
        group.to_vec(),
        p.consumer.clone(),
        b("0"),
        id.to_bytes(),
        b("TIME"),
        num(p.delivered_ms),
        b("RETRYCOUNT"),
        num(p.deliveries),
        b("FORCE"),
        b("JUSTID"),
        b("LASTID"),
        last_id.to_bytes(),
    ]
}

fn setid_effect(key: &[u8], name: &[u8], g: &Group) -> Vec<Bytes> {
    vec![
        b("XGROUP"),
        b("SETID"),
        key.to_vec(),
        name.to_vec(),
        g.last_id.to_bytes(),
        b("ENTRIESREAD"),
        entries_read_arg(g),
    ]
}

/// Runs `f` on the group `name` of `st`, taken out of the stream for the
/// time, so `f` can read the stream while changing the group.
fn with_group<R>(st: &mut Stream, name: &[u8], f: impl FnOnce(&Stream, &mut Group) -> R) -> R {
    let mut g = st.groups.remove(name).expect("caller checked the group");
    let r = f(st, &mut g);
    st.groups.insert(name.to_vec(), g);
    r
}

/// `XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER|HELP ...`.
pub(super) fn xgroup(s: &mut dyn Keys, a: &Args) -> Frame {
    if let Err(e) = super::introspect::subcommand("xgroup", a) {
        return e;
    }
    let sub = a[1].to_ascii_uppercase();
    let mut mkstream = false;
    let mut entries_read: i64 = -1;
    let mut exists = false;
    if a.len() >= 4 {
        let create = sub == b"CREATE";
        let setid = sub == b"SETID";
        let mut i = 5;
        while i < a.len() {
            if create && a[i].eq_ignore_ascii_case(b"MKSTREAM") {
                mkstream = true;
                i += 1;
            } else if (create || setid)
                && a[i].eq_ignore_ascii_case(b"ENTRIESREAD")
                && i + 1 < a.len()
            {
                entries_read = tri!(parse_i64(&a[i + 1]).ok_or_else(not_integer));
                if entries_read < 0 && entries_read != -1 {
                    return Frame::error("ERR value for ENTRIESREAD must be positive or -1");
                }
                i += 2;
            } else {
                return subcommand_syntax("XGROUP", a);
            }
        }
        exists = tri!(stream_at(s, &a[2])).is_some();
    }
    if a.len() >= 4 && !mkstream {
        let Some(st) = tri!(stream_at(s, &a[2])) else {
            return Frame::error(
                "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
            );
        };
        let needs_group = matches!(
            sub.as_slice(),
            b"SETID" | b"CREATECONSUMER" | b"DELCONSUMER"
        );
        if needs_group && !st.groups.contains_key(&a[3]) {
            return no_group(&a[2], &a[3]);
        }
    }
    let n = a.len();
    match sub.as_slice() {
        b"HELP" if n == 2 => help(
            "XGROUP",
            &[
                "CREATE <key> <groupname> <id|$> [option]",
                "    Create a new consumer group. Options are:",
                "    * MKSTREAM",
                "      Create the empty stream if it does not exist.",
                "    * ENTRIESREAD entries_read",
                "      Set the group's entries_read counter (internal use).",
                "CREATECONSUMER <key> <groupname> <consumer>",
                "    Create a new consumer in the specified group.",
                "DELCONSUMER <key> <groupname> <consumer>",
                "    Remove the specified consumer.",
                "DESTROY <key> <groupname>",
                "    Remove the specified group.",
                "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                "    Set the current group ID and entries_read counter.",
            ],
        ),
        b"CREATE" if (5..=8).contains(&n) => {
            let id = if a[4] == b"$" {
                None
            } else {
                Some(tri!(strict_id(&a[4])))
            };
            if !exists {
                s.set(a[2].to_vec(), Entry::new(Value::Stream(Box::default())));
            }
            let st = tri!(stream_at(s, &a[2])).expect("there or just made");
            let id = id.unwrap_or(st.last_id);
            if st.groups.contains_key(&a[3]) {
                return Frame::error("BUSYGROUP Consumer Group name already exists");
            }
            let read = u64::try_from(entries_read)
                .ok()
                .map(|r| r.min(st.entries_added));
            st.groups.insert(
                a[3].to_vec(),
                Group {
                    last_id: id,
                    entries_read: read,
                    ..Group::default()
                },
            );
            notify::event(STREAM, "xgroup-create", &a[2]);
            Frame::ok()
        }
        b"SETID" if n == 5 || n == 7 => {
            let st = tri!(stream_at(s, &a[2])).expect("checked above");
            let id = if a[4] == b"$" {
                st.last_id
            } else {
                match parse_id(&a[4], 0, false, false) {
                    Some((id, _)) => id,
                    None => return invalid_id(),
                }
            };
            let read = u64::try_from(entries_read)
                .ok()
                .map(|r| r.min(st.entries_added));
            let g = st.groups.get_mut(&a[3]).expect("checked above");
            g.last_id = id;
            g.entries_read = read;
            notify::event(STREAM, "xgroup-setid", &a[2]);
            Frame::ok()
        }
        b"DESTROY" if n == 4 => {
            let st = tri!(stream_at(s, &a[2])).expect("checked above");
            let found = st.groups.remove(&a[3]).is_some();
            if found {
                notify::event(STREAM, "xgroup-destroy", &a[2]);
            }
            Frame::Integer(found as i64)
        }
        b"CREATECONSUMER" if n == 5 => {
            let st = tri!(stream_at(s, &a[2])).expect("checked above");
            let g = st.groups.get_mut(&a[3]).expect("checked above");
            let (_, created) = g.consumer(&a[4], now_ms());
            note_consumer(created, &a[2]);
            Frame::Integer(created as i64)
        }
        b"DELCONSUMER" if n == 5 => {
            let st = tri!(stream_at(s, &a[2])).expect("checked above");
            let g = st.groups.get_mut(&a[3]).expect("checked above");
            let pending = g.remove_consumer(&a[4]);
            if pending.is_some() {
                notify::event(STREAM, "xgroup-delconsumer", &a[2]);
            }
            Frame::Integer(pending.unwrap_or(0) as i64)
        }
        _ => subcommand_syntax("XGROUP", a),
    }
}

/// `XSETID key last-id [ENTRIESADDED n] [MAXDELETEDID id]`.
pub(super) fn xsetid(s: &mut dyn Keys, a: &Args) -> Frame {
    let id = tri!(strict_id(&a[2]));
    let mut added: Option<u64> = None;
    let mut max_deleted = StreamId::MIN;
    let mut i = 3;
    while i < a.len() {
        let more = a.len() - 1 - i;
        if a[i].eq_ignore_ascii_case(b"ENTRIESADDED") && more > 0 {
            let n = tri!(parse_i64(&a[i + 1]).ok_or_else(not_integer));
            if n < 0 {
                return Frame::error("ERR entries_added must be positive");
            }
            added = Some(n as u64);
        } else if a[i].eq_ignore_ascii_case(b"MAXDELETEDID") && more > 0 {
            max_deleted = tri!(strict_id(&a[i + 1]));
            if id < max_deleted {
                return Frame::error(
                    "ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
                );
            }
        } else {
            return syntax_error();
        }
        i += 2;
    }
    let Some(st) = tri!(stream_at(s, &a[1])) else {
        return no_key();
    };
    if id < st.max_deleted {
        return Frame::error(
            "ERR The ID specified in XSETID is smaller than current max_deleted_entry_id",
        );
    }
    if let Some(&top) = st.entries.keys().next_back() {
        if id < top {
            return Frame::error(
                "ERR The ID specified in XSETID is smaller than the target stream top item",
            );
        }
        if added.is_some_and(|n| (st.len() as u64) > n) {
            return Frame::error(
                "ERR The entries_added specified in XSETID is smaller than the target stream length",
            );
        }
    }
    st.last_id = id;
    if let Some(n) = added {
        st.entries_added = n;
    }
    if max_deleted != StreamId::MIN {
        st.max_deleted = max_deleted;
    }
    notify::event(STREAM, "xsetid", &a[1]);
    Frame::ok()
}

/// The stream at `key` and whether it has group `group`.
fn stream_with_group<'a>(
    s: &'a mut dyn Keys,
    key: &[u8],
    group: &[u8],
) -> Result<Option<&'a mut Stream>, Frame> {
    Ok(stream_at(s, key)?.filter(|st| st.groups.contains_key(group)))
}

/// `XACK key group id [id ...]`.
pub(super) fn xack(s: &mut dyn Keys, a: &Args) -> Frame {
    let Some(st) = tri!(stream_with_group(s, &a[1], &a[2])) else {
        return Frame::Integer(0);
    };
    let mut ids = Vec::with_capacity(a.len() - 3);
    for raw in &a[3..] {
        ids.push(tri!(strict_id(raw)));
    }
    let g = st.groups.get_mut(&a[2]).expect("checked above");
    Frame::Integer(ids.into_iter().filter(|&id| g.ack(id)).count() as i64)
}

/// `XPENDING key group [[IDLE min-idle] start end count [consumer]]`.
pub(super) fn xpending(s: &mut dyn Keys, a: &Args) -> Frame {
    let n = a.len();
    if n != 3 && !(6..=9).contains(&n) {
        return syntax_error();
    }
    let mut range = None;
    if n >= 6 {
        let mut at = 3;
        let mut min_idle = 0;
        if a[3].eq_ignore_ascii_case(b"IDLE") {
            min_idle = tri!(parse_i64(&a[4]).ok_or_else(not_integer));
            if n < 8 {
                return syntax_error();
            }
            at += 2;
        }
        let count = tri!(parse_i64(&a[at + 2]).ok_or_else(not_integer)).max(0) as usize;
        let start = tri!(range_bound(&a[at], true));
        let end = tri!(range_bound(&a[at + 1], false));
        let consumer = a.get(at + 3).cloned();
        range = Some((min_idle, start, end, count, consumer));
    }
    let Some(st) = tri!(stream_with_group(s, &a[1], &a[2])) else {
        return no_key_or_group(&a[1], &a[2]);
    };
    let g = &st.groups[&a[2]];
    let Some((min_idle, start, end, count, consumer)) = range else {
        let (Some(first), Some(last)) = (g.pending.keys().next(), g.pending.keys().next_back())
        else {
            return Frame::Array(vec![
                Frame::Integer(0),
                Frame::Null,
                Frame::Null,
                Frame::NullArray,
            ]);
        };
        let per_consumer = g
            .consumers
            .iter()
            .filter(|(_, c)| !c.pending.is_empty())
            .map(|(name, c)| {
                Frame::Array(vec![
                    Frame::Bulk(name.clone()),
                    Frame::Bulk(num(c.pending.len())),
                ])
            })
            .collect();
        return Frame::Array(vec![
            Frame::Integer(g.pending.len() as i64),
            id_frame(*first),
            id_frame(*last),
            Frame::Array(per_consumer),
        ]);
    };
    let ids: Box<dyn Iterator<Item = StreamId>> = match &consumer {
        Some(name) => match g.consumers.get(name) {
            Some(c) => Box::new(c.pending.iter().copied()),
            None => return Frame::Array(Vec::new()),
        },
        None => Box::new(g.pending.keys().copied()),
    };
    if start > end {
        return Frame::Array(Vec::new());
    }
    let now = now_ms() as i64;
    let out = ids
        .skip_while(|&id| id < start)
        .take_while(|&id| id <= end)
        .filter_map(|id| {
            let p = &g.pending[&id];
            let idle = now - p.delivered_ms as i64;
            if min_idle != 0 && idle < min_idle {
                return None;
            }
            Some(Frame::Array(vec![
                id_frame(id),
                Frame::Bulk(p.consumer.clone()),
                Frame::Integer(idle.max(0)),
                Frame::Integer(p.deliveries as i64),
            ]))
        })
        .take(count)
        .collect();
    Frame::Array(out)
}

/// `XCLAIM key group consumer min-idle id [id ...] [IDLE ms] [TIME ms]
/// [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id]`.
pub(super) fn xclaim(s: &mut dyn Keys, a: &Args) -> Frame {
    clear_effects();
    let (key, name, consumer) = (&a[1], &a[2], &a[3]);
    if tri!(stream_with_group(s, key, name)).is_none() {
        return no_key_or_group(key, name);
    }
    let Some(min_idle) = parse_i64(&a[4]) else {
        return Frame::error("ERR Invalid min-idle-time argument for XCLAIM");
    };
    let min_idle = min_idle.max(0);
    let mut ids = Vec::new();
    let mut j = 5;
    while j < a.len() {
        match parse_id(&a[j], 0, true, false) {
            Some((id, _)) => ids.push(id),
            None => break,
        }
        j += 1;
    }
    let now = now_ms() as i64;
    let mut retrycount: Option<i64> = None;
    let mut delivery: Option<i64> = None;
    let mut force = false;
    let mut justid = false;
    let mut last_id = StreamId::MIN;
    while j < a.len() {
        let more = a.len() - 1 - j;
        let opt = a[j].to_ascii_uppercase();
        let int = |raw: &[u8], what: &str| {
            parse_i64(raw).ok_or_else(|| {
                Frame::error(format!("ERR Invalid {what} option argument for XCLAIM"))
            })
        };
        match opt.as_slice() {
            b"FORCE" => force = true,
            b"JUSTID" => justid = true,
            b"IDLE" if more > 0 => {
                j += 1;
                delivery = Some(now - tri!(int(&a[j], "IDLE")));
            }
            b"TIME" if more > 0 => {
                j += 1;
                delivery = Some(tri!(int(&a[j], "TIME")));
            }
            b"RETRYCOUNT" if more > 0 => {
                j += 1;
                retrycount = Some(tri!(int(&a[j], "RETRYCOUNT")));
            }
            b"LASTID" if more > 0 => {
                j += 1;
                last_id = tri!(strict_id(&a[j]));
            }
            _ => {
                return Frame::error(format!("ERR Unrecognized XCLAIM option '{}'", text(&a[j])));
            }
        }
        j += 1;
    }
    let delivery = match delivery {
        Some(t) if (0..=now).contains(&t) => t as u64,
        _ => now as u64,
    };
    let st = tri!(stream_at(s, key)).expect("checked above");
    with_group(st, name, |st, g| {
        let mut propagate_last_id = false;
        if last_id > g.last_id {
            g.last_id = last_id;
            propagate_last_id = true;
        }
        let (c, created) = g.consumer(consumer, now as u64);
        c.seen_ms = now as u64;
        note_consumer(created, key);
        let mut out = Vec::new();
        for id in ids {
            let had = g.pending.get(&id).cloned();
            let Some(fields) = st.entries.get(&id) else {
                if let Some(p) = had {
                    effect(claim_effect(key, name, id, &p, g.last_id));
                    propagate_last_id = false;
                    g.ack(id);
                }
                continue;
            };
            let p = match had {
                Some(p) => p,
                None if force => Pending {
                    consumer: Vec::new(),
                    delivered_ms: now as u64,
                    deliveries: 1,
                },
                None => continue,
            };
            // An entry forced in has no owner yet: it is always taken.
            if !p.consumer.is_empty() && min_idle != 0 && now - (p.delivered_ms as i64) < min_idle {
                continue;
            }
            let deliveries = match retrycount {
                Some(n) if n >= 0 => n as u64,
                _ if justid => p.deliveries,
                _ => p.deliveries + 1,
            };
            g.assign(id, consumer, delivery, deliveries);
            out.push(if justid {
                id_frame(id)
            } else {
                entry_frame(id, fields)
            });
            g.consumers
                .get_mut(&consumer[..])
                .expect("made above")
                .active_ms = Some(now as u64);
            effect(claim_effect(key, name, id, &g.pending[&id], g.last_id));
            propagate_last_id = false;
        }
        if propagate_last_id {
            effect(setid_effect(key, name, g));
        }
        Frame::Array(out)
    })
}

/// `XAUTOCLAIM key group consumer min-idle start [COUNT n] [JUSTID]`.
pub(super) fn xautoclaim(s: &mut dyn Keys, a: &Args) -> Frame {
    clear_effects();
    let (key, name, consumer) = (&a[1], &a[2], &a[3]);
    let Some(min_idle) = parse_i64(&a[4]) else {
        return Frame::error("ERR Invalid min-idle-time argument for XAUTOCLAIM");
    };
    let min_idle = min_idle.max(0);
    let start = tri!(range_bound(&a[5], true));
    let mut count: i64 = 100;
    let mut justid = false;
    let mut j = 6;
    while j < a.len() {
        let more = a.len() - 1 - j;
        if a[j].eq_ignore_ascii_case(b"COUNT") && more > 0 {
            // LONG_MAX / 16, as upstream.
            count = match parse_i64(&a[j + 1]) {
                Some(n) if (1..=i64::MAX / 16).contains(&n) => n,
                _ => return Frame::error("ERR COUNT must be > 0"),
            };
            j += 1;
        } else if a[j].eq_ignore_ascii_case(b"JUSTID") {
            justid = true;
        } else {
            return syntax_error();
        }
        j += 1;
    }
    let Some(st) = tri!(stream_with_group(s, key, name)) else {
        return no_key_or_group(key, name);
    };
    let now = now_ms();
    with_group(st, name, |st, g| {
        let (c, created) = g.consumer(consumer, now);
        c.seen_ms = now;
        note_consumer(created, key);
        let mut attempts = count.saturating_mul(10);
        let mut count = count;
        let mut claimed = Vec::new();
        let mut deleted = Vec::new();
        // Where to look next; `None` once past the last possible ID.
        let mut next = Some(start);
        let mut cursor = StreamId::MIN;
        while let Some(id) = next.and_then(|n| g.pending.range(n..).next().map(|(id, _)| *id)) {
            if attempts == 0 || count == 0 {
                cursor = id;
                break;
            }
            attempts -= 1;
            next = id.next();
            let p = g.pending[&id].clone();
            let Some(fields) = st.entries.get(&id) else {
                effect(claim_effect(key, name, id, &p, g.last_id));
                g.ack(id);
                deleted.push(id_frame(id));
                count -= 1;
                continue;
            };
            if min_idle != 0 && (now as i64) - (p.delivered_ms as i64) < min_idle {
                continue;
            }
            let deliveries = if justid {
                p.deliveries
            } else {
                p.deliveries + 1
            };
            g.assign(id, consumer, now, deliveries);
            claimed.push(if justid {
                id_frame(id)
            } else {
                entry_frame(id, fields)
            });
            count -= 1;
            g.consumers
                .get_mut(&consumer[..])
                .expect("made above")
                .active_ms = Some(now);
            effect(claim_effect(key, name, id, &g.pending[&id], g.last_id));
        }
        Frame::Array(vec![
            id_frame(cursor),
            Frame::Array(claimed),
            Frame::Array(deleted),
        ])
    })
}

/// `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS
/// key ... id ...` without waiting: what there is now, or the null array.
pub(super) fn xreadgroup(s: &mut dyn Keys, a: &Args) -> Frame {
    clear_effects();
    let r = tri!(parse_read(a));
    let (name, consumer) = r.group.clone().expect("parse_read checks GROUP");
    let keys = r.keys(a);
    let mut ids = Vec::with_capacity(keys.len());
    for (key, raw) in keys.iter().zip(&a[r.streams_at + r.streams..]) {
        if tri!(stream_with_group(s, key, &name)).is_none() {
            return Frame::error(format!(
                "NOGROUP No such key '{}' or consumer group '{}' in XREADGROUP with GROUP option",
                text(key),
                text(&name)
            ));
        }
        let id = match raw.as_slice() {
            b"$" | b"+" => {
                let which = text(raw);
                return Frame::error(format!(
                    "ERR The {which} ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The {which} ID would just return an empty result set."
                ));
            }
            b">" => StreamId::MAX,
            _ => tri!(strict_id(raw)),
        };
        ids.push(id);
    }
    let now = now_ms();
    let mut out = Vec::new();
    for (key, gt) in keys.iter().zip(ids) {
        let st = tri!(stream_at(s, key)).expect("checked above");
        let served = with_group(st, &name, |st, g| {
            let history = gt != StreamId::MAX;
            let top = st.entries.keys().next_back().copied();
            let serve = history || top.is_some_and(|top| top > g.last_id);
            let (c, created) = g.consumer(&consumer, now);
            c.seen_ms = now;
            note_consumer(created, key);
            if created && r.noack {
                effect(vec![
                    b("XGROUP"),
                    b("CREATECONSUMER"),
                    key.clone(),
                    name.clone(),
                    consumer.clone(),
                ]);
            }
            if !serve {
                return None;
            }
            if history {
                return Some(read_history(st, g, &consumer, gt, r.count, now));
            }
            Some(read_new(
                st, g, key, &name, &consumer, r.count, r.noack, now,
            ))
        });
        if let Some(entries) = served {
            out.push(Frame::Bulk(key.clone()));
            out.push(entries);
        }
    }
    if out.is_empty() {
        Frame::NullArray
    } else {
        Frame::PairMap(out)
    }
}

/// A consumer's own pending entries after `after`: each delivered once
/// more; one deleted from the stream since comes back with no fields.
fn read_history(
    st: &Stream,
    g: &mut Group,
    consumer: &[u8],
    after: StreamId,
    count: usize,
    now: u64,
) -> Frame {
    let Some(start) = after.next() else {
        return Frame::Array(Vec::new());
    };
    let take = if count == 0 { usize::MAX } else { count };
    let ids: Vec<StreamId> = g.consumers[consumer]
        .pending
        .range(start..)
        .take(take)
        .copied()
        .collect();
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        match st.entries.get(&id) {
            Some(fields) => {
                out.push(entry_frame(id, fields));
                let p = g.pending.get_mut(&id).expect("in the consumer's list");
                p.deliveries += 1;
                p.delivered_ms = now;
            }
            None => out.push(Frame::Array(vec![id_frame(id), Frame::NullArray])),
        }
    }
    Frame::Array(out)
}

/// Entries after the group's last delivered one, handed to `consumer`
/// (and made pending unless `noack`).
#[allow(clippy::too_many_arguments)]
fn read_new(
    st: &Stream,
    g: &mut Group,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    count: usize,
    noack: bool,
    now: u64,
) -> Frame {
    let last_at_start = g.last_id;
    let Some(start) = g.last_id.next() else {
        return Frame::Array(Vec::new());
    };
    let entries = st.range(start, StreamId::MAX, false, count);
    let mut out = Vec::with_capacity(entries.len());
    for (id, fields) in &entries {
        st.advance_group(g, *id);
        out.push(entry_frame(*id, fields));
        if !noack {
            g.assign(*id, consumer, now, 1);
            g.consumers
                .get_mut(consumer)
                .expect("made by the caller")
                .active_ms = Some(now);
            effect(claim_effect(key, name, *id, &g.pending[id], last_at_start));
        }
    }
    if !entries.is_empty() {
        effect(setid_effect(key, name, g));
    }
    Frame::Array(out)
}

fn map(pairs: Vec<(&str, Frame)>) -> Frame {
    Frame::Map(
        pairs
            .into_iter()
            .flat_map(|(k, v)| [Frame::Bulk(b(k)), v])
            .collect(),
    )
}

fn opt_int(v: Option<impl Into<i64>>) -> Frame {
    v.map_or(Frame::Null, |n| Frame::Integer(n.into()))
}

fn entries_read_frame(g: &Group) -> Frame {
    opt_int(g.entries_read.map(|n| n as i64))
}

/// `XINFO STREAM key [FULL [COUNT n]]`, `XINFO GROUPS key`, `XINFO
/// CONSUMERS key group`, `XINFO HELP`.
pub(super) fn xinfo(s: &mut dyn Keys, a: &Args) -> Frame {
    if let Err(e) = super::introspect::subcommand("xinfo", a) {
        return e;
    }
    let sub = a[1].to_ascii_uppercase();
    if sub == b"HELP" {
        return help(
            "XINFO",
            &[
                "CONSUMERS <key> <groupname>",
                "    Show consumers of <groupname>.",
                "GROUPS <key>",
                "    Show the stream consumer groups.",
                "STREAM <key> [FULL [COUNT <count>]",
                "    Show information about the stream.",
            ],
        );
    }
    let st = match s.get(&a[2]) {
        None => return no_key(),
        Some(e) => match e.value.as_stream_mut() {
            Some(st) => &*st,
            None => return wrong_type(),
        },
    };
    let now = now_ms() as i64;
    match sub.as_slice() {
        b"CONSUMERS" if a.len() == 4 => {
            let Some(g) = st.groups.get(&a[3]) else {
                return no_group(&a[2], &a[3]);
            };
            Frame::Array(
                g.consumers
                    .iter()
                    .map(|(name, c)| {
                        map(vec![
                            ("name", Frame::Bulk(name.clone())),
                            ("pending", Frame::Integer(c.pending.len() as i64)),
                            ("idle", Frame::Integer((now - c.seen_ms as i64).max(0))),
                            (
                                "inactive",
                                Frame::Integer(c.active_ms.map_or(-1, |t| now - t as i64)),
                            ),
                        ])
                    })
                    .collect(),
            )
        }
        b"GROUPS" if a.len() == 3 => Frame::Array(
            st.groups
                .iter()
                .map(|(name, g)| {
                    map(vec![
                        ("name", Frame::Bulk(name.clone())),
                        ("consumers", Frame::Integer(g.consumers.len() as i64)),
                        ("pending", Frame::Integer(g.pending.len() as i64)),
                        ("last-delivered-id", id_frame(g.last_id)),
                        ("entries-read", entries_read_frame(g)),
                        ("lag", opt_int(st.lag(g))),
                    ])
                })
                .collect(),
        ),
        b"STREAM" => xinfo_stream(st, a),
        _ => subcommand_syntax("XINFO", a),
    }
}

fn xinfo_stream(st: &Stream, a: &Args) -> Frame {
    let opts = &a[3..];
    let mut full = None;
    if !opts.is_empty() {
        if (opts.len() != 1 && opts.len() != 3) || !opts[0].eq_ignore_ascii_case(b"FULL") {
            return subcommand_syntax("XINFO", a);
        }
        let mut count = 10;
        if opts.len() == 3 {
            if !opts[1].eq_ignore_ascii_case(b"COUNT") {
                return subcommand_syntax("XINFO", a);
            }
            count = tri!(parse_i64(&opts[2]).ok_or_else(not_integer));
            if count < 0 {
                count = 10;
            }
        }
        full = Some(count as usize);
    }
    let mut out = vec![
        ("length", Frame::Integer(st.len() as i64)),
        ("radix-tree-keys", Frame::Integer(st.nodes.len() as i64)),
        ("radix-tree-nodes", Frame::Integer(st.radix_nodes() as i64)),
        ("last-generated-id", id_frame(st.last_id)),
        ("max-deleted-entry-id", id_frame(st.max_deleted)),
        ("entries-added", Frame::Integer(st.entries_added as i64)),
        ("recorded-first-entry-id", id_frame(st.first_or_zero())),
        // Idempotent adds (IDMP) aren't supported: the reference server's
        // defaults, nothing tracked.
        ("idmp-duration", Frame::Integer(100)),
        ("idmp-maxsize", Frame::Integer(100)),
        ("pids-tracked", Frame::Integer(0)),
        ("iids-tracked", Frame::Integer(0)),
        ("iids-added", Frame::Integer(0)),
        ("iids-duplicates", Frame::Integer(0)),
    ];
    let Some(count) = full else {
        let edge = |e: Option<(&StreamId, &Box<[Bytes]>)>| {
            e.map_or(Frame::Null, |(id, f)| entry_frame(*id, f))
        };
        out.push(("groups", Frame::Integer(st.groups.len() as i64)));
        out.push(("first-entry", edge(st.entries.iter().next())));
        out.push(("last-entry", edge(st.entries.iter().next_back())));
        return map(out);
    };
    let limit = if count == 0 { usize::MAX } else { count };
    out.push((
        "entries",
        Frame::Array(
            st.entries
                .iter()
                .take(limit)
                .map(|(id, f)| entry_frame(*id, f))
                .collect(),
        ),
    ));
    let groups = st
        .groups
        .iter()
        .map(|(name, g)| {
            let pending = g
                .pending
                .iter()
                .take(limit)
                .map(|(id, p)| {
                    Frame::Array(vec![
                        id_frame(*id),
                        Frame::Bulk(p.consumer.clone()),
                        Frame::Integer(p.delivered_ms as i64),
                        Frame::Integer(p.deliveries as i64),
                    ])
                })
                .collect();
            let consumers = g
                .consumers
                .iter()
                .map(|(cname, c)| {
                    let pending = c
                        .pending
                        .iter()
                        .take(limit)
                        .map(|id| {
                            let p = &g.pending[id];
                            Frame::Array(vec![
                                id_frame(*id),
                                Frame::Integer(p.delivered_ms as i64),
                                Frame::Integer(p.deliveries as i64),
                            ])
                        })
                        .collect();
                    map(vec![
                        ("name", Frame::Bulk(cname.clone())),
                        ("seen-time", Frame::Integer(c.seen_ms as i64)),
                        (
                            "active-time",
                            Frame::Integer(c.active_ms.map_or(-1, |t| t as i64)),
                        ),
                        ("pel-count", Frame::Integer(c.pending.len() as i64)),
                        ("pending", Frame::Array(pending)),
                    ])
                })
                .collect();
            map(vec![
                ("name", Frame::Bulk(name.clone())),
                ("last-delivered-id", id_frame(g.last_id)),
                ("entries-read", entries_read_frame(g)),
                ("lag", opt_int(st.lag(g))),
                ("pel-count", Frame::Integer(g.pending.len() as i64)),
                ("pending", Frame::Array(pending)),
                ("consumers", Frame::Array(consumers)),
            ])
        })
        .collect();
    out.push(("groups", Frame::Array(groups)));
    map(out)
}
