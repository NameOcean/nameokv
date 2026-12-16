//! Stream commands: `XADD`, `XLEN`, `XRANGE`, `XREVRANGE`, `XDEL`, `XTRIM`
//! and `XREAD` (blocking reads go through `blocking`). Arguments are parsed
//! in the reference server's order, so a bad call fails with the same
//! error there and here.

use nameokv_protocol::Frame;

use super::{Args, not_integer, parse_i64, syntax_error, wrong_args, wrong_type};
use crate::db::{Bytes, Entry, Keys, Value};
use crate::notify::{self, STREAM};
use crate::stream::{Stream, StreamId, Threshold, Trim};

pub(super) fn invalid_id() -> Frame {
    Frame::error("ERR Invalid stream ID specified as stream command argument")
}

/// `ms` or `ms-seq` (`missing_seq` when there is no sequence part). With
/// `allow_star`, `ms-*` gives `(id, false)`: the sequence is to be chosen.
/// `-` and `+` only when not `strict`.
pub(super) fn parse_id(
    raw: &[u8],
    missing_seq: u64,
    strict: bool,
    allow_star: bool,
) -> Option<(StreamId, bool)> {
    if raw.len() > 127 {
        return None;
    }
    match raw {
        b"-" | b"+" if strict => return None,
        b"-" => return Some((StreamId::MIN, true)),
        b"+" => return Some((StreamId::MAX, true)),
        _ => {}
    }
    let num = |s: &[u8]| -> Option<u64> {
        if s.is_empty() || !s.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(s).ok()?.parse().ok()
    };
    match raw.iter().position(|&b| b == b'-') {
        None => Some((StreamId::new(num(raw)?, missing_seq), true)),
        Some(dash) => {
            let ms = num(&raw[..dash])?;
            let rest = &raw[dash + 1..];
            if allow_star && rest == b"*" {
                return Some((StreamId::new(ms, 0), false));
            }
            Some((StreamId::new(ms, num(rest)?), true))
        }
    }
}

pub(super) fn strict_id(raw: &[u8]) -> Result<StreamId, Frame> {
    parse_id(raw, 0, true, false)
        .map(|(id, _)| id)
        .ok_or_else(invalid_id)
}

pub(super) fn entry_frame(id: StreamId, fields: &[Bytes]) -> Frame {
    Frame::Array(vec![
        Frame::Bulk(id.to_bytes()),
        Frame::Array(fields.iter().cloned().map(Frame::Bulk).collect()),
    ])
}

pub(super) fn entries_frame(entries: Vec<(StreamId, &[Bytes])>) -> Frame {
    Frame::Array(
        entries
            .into_iter()
            .map(|(id, f)| entry_frame(id, f))
            .collect(),
    )
}

/// The stream at `key`: `Ok(None)` if missing, WRONGTYPE for another type.
pub(super) fn stream_at<'a>(
    s: &'a mut dyn Keys,
    key: &[u8],
) -> Result<Option<&'a mut Stream>, Frame> {
    match s.get(key) {
        None => Ok(None),
        Some(e) => e.value.as_stream_mut().map(Some).ok_or_else(wrong_type),
    }
}

/// The options of `XADD` and `XTRIM` (`streamParseAddOrTrimArgsOrReply`).
struct AddTrim {
    trim: Option<Trim>,
    nomkstream: bool,
    /// XADD: where the ID is.
    id_pos: usize,
}

fn parse_add_trim(a: &Args, xadd: bool) -> Result<AddTrim, Frame> {
    let mut trim: Option<(Threshold, bool)> = None;
    let mut limit: Option<u64> = None;
    let mut nomkstream = false;
    let mut i = 2;
    while i < a.len() {
        let more = a.len() - 1 - i;
        let opt = a[i].to_ascii_uppercase();
        if xadd && a[i] == b"*" {
            break;
        } else if (opt == b"MAXLEN" || opt == b"MINID") && more > 0 {
            if trim.is_some() {
                return Err(Frame::error(
                    "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
                ));
            }
            let mut approx = false;
            if more >= 2 && a[i + 1] == b"~" {
                approx = true;
                i += 1;
            } else if more >= 2 && a[i + 1] == b"=" {
                i += 1;
            }
            let arg = a.get(i + 1).ok_or_else(syntax_error)?;
            let threshold = if opt == b"MAXLEN" {
                let n = parse_i64(arg).ok_or_else(not_integer)?;
                if n < 0 {
                    return Err(Frame::error("ERR The MAXLEN argument must be >= 0."));
                }
                Threshold::MaxLen(n as u64)
            } else {
                Threshold::MinId(strict_id(arg)?)
            };
            trim = Some((threshold, approx));
            i += 1;
        } else if opt == b"LIMIT" && more > 0 {
            let n = parse_i64(&a[i + 1]).ok_or_else(not_integer)?;
            if n < 0 {
                return Err(Frame::error("ERR The LIMIT argument must be >= 0."));
            }
            limit = Some(n as u64);
            i += 1;
        } else if xadd && opt == b"NOMKSTREAM" {
            nomkstream = true;
        } else if xadd {
            // The ID: checked by the caller.
            break;
        } else {
            return Err(syntax_error());
        }
        i += 1;
    }
    if limit.is_some_and(|l| l > 0) && trim.is_none() {
        return Err(Frame::error(
            "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
        ));
    }
    if limit.is_some() && !trim.is_some_and(|(_, approx)| approx) {
        return Err(Frame::error(
            "ERR syntax error, LIMIT cannot be used without the special ~ option",
        ));
    }
    if !xadd && trim.is_none() {
        return Err(Frame::error(
            "ERR syntax error, XTRIM must be called with a trimming strategy",
        ));
    }
    let trim = match trim {
        None => None,
        Some((threshold, approx)) => {
            let limit = match limit {
                Some(l) => l,
                // 100 * stream-node-max-entries, as upstream.
                None if approx => 100 * crate::stream::NODE_ENTRIES as u64,
                None => 0,
            };
            Some(Trim {
                threshold,
                approx,
                limit,
            })
        }
    };
    Ok(AddTrim {
        trim,
        nomkstream,
        id_pos: i,
    })
}

/// Where `XADD`'s ID is (for the AOF, which logs the ID that was used).
pub(super) fn xadd_id_pos(a: &Args) -> Option<usize> {
    parse_add_trim(a, true).ok().map(|p| p.id_pos)
}

/// `XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold [LIMIT n]] *|id field value ...`
pub(super) fn xadd(s: &mut dyn Keys, a: &Args) -> Frame {
    let opts = tri!(parse_add_trim(a, true));
    let id_arg = match a.get(opts.id_pos) {
        Some(raw) => raw,
        None => return wrong_args(b"xadd"),
    };
    // `*`, or an explicit ID (`ms-*`: the sequence is chosen).
    let given = if id_arg == b"*" {
        None
    } else {
        match parse_id(id_arg, 0, true, true) {
            Some(id) => Some(id),
            None => return invalid_id(),
        }
    };
    let fields = &a[opts.id_pos + 1..];
    if fields.len() < 2 || fields.len() % 2 == 1 {
        return wrong_args(b"xadd");
    }
    if given == Some((StreamId::MIN, true)) {
        return Frame::error("ERR The ID specified in XADD must be greater than 0-0");
    }
    let key = &a[1];
    if !s.contains(key) {
        if opts.nomkstream {
            return Frame::Null;
        }
        s.set(key.to_vec(), Entry::new(Value::Stream(Box::default())));
    }
    let st = match tri!(stream_at(s, key)) {
        Some(st) => st,
        None => unreachable!("created above"),
    };
    if st.last_id == StreamId::MAX {
        return Frame::error(
            "ERR The stream has exhausted the last possible ID, unable to add more items",
        );
    }
    let id = match given {
        None => st.auto_id(crate::clock::unix_now().as_millis() as u64),
        Some((id, true)) => Some(id),
        Some((id, false)) => st.seq_id(id.ms),
    };
    let id = match id.filter(|&id| id > st.last_id) {
        Some(id) => id,
        None => {
            return Frame::error(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
            );
        }
    };
    st.push(id, fields.to_vec().into_boxed_slice());
    notify::event(STREAM, "xadd", key);
    if let Some(trim) = &opts.trim {
        if st.trim(trim) > 0 {
            notify::event(STREAM, "xtrim", key);
        }
    }
    Frame::Bulk(id.to_bytes())
}

/// `XLEN key`.
pub(super) fn xlen(s: &mut dyn Keys, a: &Args) -> Frame {
    match tri!(stream_at(s, &a[1])) {
        Some(st) => Frame::Integer(st.len() as i64),
        None => Frame::Integer(0),
    }
}

/// One end of an `XRANGE` interval: `-`, `+`, an ID, or `(id` (exclusive).
pub(super) fn range_bound(raw: &[u8], start: bool) -> Result<StreamId, Frame> {
    let missing = if start { 0 } else { u64::MAX };
    if raw.len() > 1 && raw[0] == b'(' {
        let (id, _) = parse_id(&raw[1..], missing, true, false).ok_or_else(invalid_id)?;
        let moved = if start { id.next() } else { id.prev() };
        return moved.ok_or_else(|| {
            Frame::error(if start {
                "ERR invalid start ID for the interval"
            } else {
                "ERR invalid end ID for the interval"
            })
        });
    }
    parse_id(raw, missing, false, false)
        .map(|(id, _)| id)
        .ok_or_else(invalid_id)
}

/// `XRANGE key start end [COUNT n]`, `XREVRANGE key end start [COUNT n]`.
pub(super) fn xrange(s: &mut dyn Keys, a: &Args, rev: bool) -> Frame {
    let (start_arg, end_arg) = if rev { (&a[3], &a[2]) } else { (&a[2], &a[3]) };
    let start = tri!(range_bound(start_arg, true));
    let end = tri!(range_bound(end_arg, false));
    let mut count: Option<i64> = None;
    let mut j = 4;
    while j < a.len() {
        if a[j].eq_ignore_ascii_case(b"COUNT") && j + 1 < a.len() {
            let n = match parse_i64(&a[j + 1]) {
                Some(n) => n,
                None => return not_integer(),
            };
            count = Some(n.max(0));
            j += 2;
        } else {
            return syntax_error();
        }
    }
    let st = match tri!(stream_at(s, &a[1])) {
        Some(st) => st,
        None => return Frame::Array(Vec::new()),
    };
    if count == Some(0) {
        return Frame::NullArray;
    }
    entries_frame(st.range(start, end, rev, count.unwrap_or(0) as usize))
}

/// `XDEL key id [id ...]`.
pub(super) fn xdel(s: &mut dyn Keys, a: &Args) -> Frame {
    let st = match tri!(stream_at(s, &a[1])) {
        Some(st) => st,
        None => return Frame::Integer(0),
    };
    let mut ids = Vec::with_capacity(a.len() - 2);
    for raw in &a[2..] {
        ids.push(tri!(strict_id(raw)));
    }
    let deleted = ids.into_iter().filter(|&id| st.delete(id)).count();
    if deleted > 0 {
        notify::event(STREAM, "xdel", &a[1]);
    }
    Frame::Integer(deleted as i64)
}

/// `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT n]`.
pub(super) fn xtrim(s: &mut dyn Keys, a: &Args) -> Frame {
    if tri!(stream_at(s, &a[1])).is_none() {
        return Frame::Integer(0);
    }
    let opts = tri!(parse_add_trim(a, false));
    let st = tri!(stream_at(s, &a[1])).expect("checked above");
    let trim = opts.trim.expect("XTRIM always has a strategy");
    let deleted = st.trim(&trim);
    if deleted > 0 {
        notify::event(STREAM, "xtrim", &a[1]);
    }
    Frame::Integer(deleted as i64)
}

/// A parsed `XREAD`: options and where the keys and IDs are.
pub(super) struct Read {
    pub count: usize,
    /// XREADGROUP: the group and consumer.
    pub group: Option<(Bytes, Bytes)>,
    pub noack: bool,
    /// `Some(None)`: block forever; `None`: don't block.
    pub block: Option<Option<std::time::Duration>>,
    /// Index of the first key; the IDs follow the keys.
    pub streams_at: usize,
    pub streams: usize,
}

impl Read {
    pub fn keys<'a>(&self, a: &'a Args) -> &'a [Bytes] {
        &a[self.streams_at..self.streams_at + self.streams]
    }
}

/// Parses `XREAD [COUNT n] [BLOCK ms] STREAMS key ... id ...` and
/// `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS ...`
/// (which one is told by the name in `a[0]`).
pub(super) fn parse_read(a: &Args) -> Result<Read, Frame> {
    let group_cmd = a[0].eq_ignore_ascii_case(b"XREADGROUP");
    let mut count = 0usize;
    let mut block = None;
    let mut group = None;
    let mut noack = false;
    let mut i = 1;
    while i < a.len() {
        let more = a.len() - i - 1;
        let opt = a[i].to_ascii_uppercase();
        if opt == b"BLOCK" && more > 0 {
            i += 1;
            let ms = parse_i64(&a[i])
                .ok_or_else(|| Frame::error("ERR timeout is not an integer or out of range"))?;
            if ms < 0 {
                return Err(Frame::error("ERR timeout is negative"));
            }
            block = Some((ms > 0).then(|| std::time::Duration::from_millis(ms as u64)));
        } else if opt == b"COUNT" && more > 0 {
            i += 1;
            count = parse_i64(&a[i]).ok_or_else(not_integer)?.max(0) as usize;
        } else if opt == b"STREAMS" && more > 0 {
            let rest = a.len() - (i + 1);
            if rest % 2 != 0 {
                return Err(Frame::error(if group_cmd {
                    "ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified."
                } else {
                    "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified."
                }));
            }
            if group_cmd && group.is_none() {
                return Err(Frame::error("ERR Missing GROUP option for XREADGROUP"));
            }
            return Ok(Read {
                count,
                group,
                noack,
                block,
                streams_at: i + 1,
                streams: rest / 2,
            });
        } else if opt == b"GROUP" && more >= 2 {
            if !group_cmd {
                return Err(Frame::error(
                    "ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.",
                ));
            }
            group = Some((a[i + 1].clone(), a[i + 2].clone()));
            i += 2;
        } else if opt == b"NOACK" {
            if !group_cmd {
                return Err(Frame::error(
                    "ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.",
                ));
            }
            noack = true;
        } else {
            return Err(syntax_error());
        }
        i += 1;
    }
    Err(syntax_error())
}

/// Whether a call is `XREAD ... BLOCK ...` or `XREADGROUP ... BLOCK ...`
/// (it may wait).
pub(super) fn read_blocks(a: &Args) -> bool {
    parse_read(a).is_ok_and(|r| r.block.is_some())
}

/// The IDs to read after, one per key, with `$` as the stream's last ID
/// and `+` as the one before it (so the last entry is read).
pub(super) fn read_ids(s: &mut dyn Keys, a: &Args, r: &Read) -> Result<Vec<StreamId>, Frame> {
    let mut ids = Vec::with_capacity(r.streams);
    for (key, raw) in r.keys(a).iter().zip(&a[r.streams_at + r.streams..]) {
        let st = stream_at(s, key)?;
        let id = match raw.as_slice() {
            b"$" => st.map_or(StreamId::MIN, |st| st.last_id),
            // The last entry that is there (not the last ID ever added).
            b"+" => st
                .and_then(|st| st.entries.keys().next_back().copied())
                .and_then(StreamId::prev)
                .unwrap_or(StreamId::MIN),
            b">" => {
                return Err(Frame::error(
                    "ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.",
                ));
            }
            _ => strict_id(raw)?,
        };
        ids.push(id);
    }
    Ok(ids)
}

/// `XREAD` without waiting: what is there now, or the null array.
pub(super) fn xread(s: &mut dyn Keys, a: &Args) -> Frame {
    let r = tri!(parse_read(a));
    let ids = tri!(read_ids(s, a, &r));
    let mut out = Vec::new();
    for (key, after) in r.keys(a).iter().zip(ids) {
        let Some(st) = tri!(stream_at(s, key)) else {
            continue;
        };
        let Some(start) = after.next() else {
            continue;
        };
        let entries = st.range(start, StreamId::MAX, false, r.count);
        if entries.is_empty() {
            continue;
        }
        out.push(Frame::Bulk(key.clone()));
        out.push(entries_frame(entries));
    }
    if out.is_empty() {
        Frame::NullArray
    } else {
        Frame::PairMap(out)
    }
}

/// The arguments a blocked `XREAD` is retried with: `$` replaced by the
/// last ID at the time it blocked, so it waits for entries after that.
pub(super) fn pin_read_ids(s: &mut dyn Keys, a: &Args) -> Vec<Bytes> {
    let mut out = a.to_vec();
    let Ok(r) = parse_read(a) else {
        return out;
    };
    let Ok(ids) = read_ids(s, a, &r) else {
        return out;
    };
    for (i, id) in ids.into_iter().enumerate() {
        let at = r.streams_at + r.streams + i;
        if out[at] == b"$" {
            out[at] = id.to_bytes();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_forms() {
        assert_eq!(
            parse_id(b"5", 0, true, false),
            Some((StreamId::new(5, 0), true))
        );
        assert_eq!(
            parse_id(b"5", u64::MAX, true, false),
            Some((StreamId::new(5, u64::MAX), true))
        );
        assert_eq!(
            parse_id(b"5-3", 0, true, false),
            Some((StreamId::new(5, 3), true))
        );
        assert_eq!(
            parse_id(b"5-*", 0, true, true),
            Some((StreamId::new(5, 0), false))
        );
        assert_eq!(parse_id(b"5-*", 0, true, false), None);
        assert_eq!(parse_id(b"-", 0, true, false), None);
        assert_eq!(parse_id(b"+", 0, false, false), Some((StreamId::MAX, true)));
        assert_eq!(parse_id(b"-1", 0, true, false), None);
        assert_eq!(parse_id(b"1-", 0, true, false), None);
        assert_eq!(parse_id(b"18446744073709551616", 0, true, false), None);
    }
}
