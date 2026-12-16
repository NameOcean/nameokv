//! Blocking pops (`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`,
//! `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`) and their multi-key non-blocking
//! relatives `LMPOP` and `ZMPOP`, and `XREAD ... BLOCK`, which reads
//! without taking anything: every client waiting on a stream gets its new
//! entries.
//!
//! A pop is always carried out by running the plain command (`LPOP`,
//! `LMOVE`, `ZPOPMIN`, ...) through the normal write path, so the AOF, WATCH
//! and keyspace bookkeeping see exactly what happened. When nothing can be
//! popped, the client is registered as a waiter under the same keyspace
//! lock, so no push can slip in between. Whoever later writes to a key with
//! waiters serves them, oldest first, before releasing the lock.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nameokv_protocol::Frame;
use tokio::sync::oneshot;

use super::{
    Args, Outcome, parse_i64, run_locked, stream, syntax_error, table, wrong_args, wrong_type,
};
use crate::block::{Wait, Waiter};
use crate::db::{Db, Keyspace};
use crate::pubsub::Client;

/// Commands that may block.
pub(super) const BLOCKING: &[&[u8]] = &[
    b"BLPOP",
    b"BRPOP",
    b"BLMOVE",
    b"BRPOPLPUSH",
    b"BLMPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"BZMPOP",
];

/// Whether this call may wait: the blocking pops, and `XREAD` and
/// `XREADGROUP` with `BLOCK`.
pub(super) fn blocks(name: &[u8], a: &Args) -> bool {
    BLOCKING.contains(&name) || (matches!(name, b"XREAD" | b"XREADGROUP") && stream::read_blocks(a))
}

/// Every command handled here (they all pop, so they all write).
pub(super) const POPS: &[&[u8]] = &[
    b"BLPOP",
    b"BRPOP",
    b"BLMOVE",
    b"BRPOPLPUSH",
    b"BLMPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"BZMPOP",
    b"LMPOP",
    b"ZMPOP",
];

#[derive(Clone, Copy)]
enum Kind {
    /// BLPOP/BRPOP: `[key, value]`.
    Pop { left: bool },
    /// BLMOVE/BRPOPLPUSH: the moved value.
    Move { from_left: bool, to_left: bool },
    /// LMPOP/BLMPOP: `[key, [values]]`.
    MPop { left: bool, count: usize },
    /// BZPOPMIN/BZPOPMAX: `[key, member, score]`.
    ZPop { max: bool },
    /// ZMPOP/BZMPOP: `[key, [[member, score], ...]]`.
    ZMPop { max: bool, count: usize },
    /// XREAD BLOCK: the reply of XREAD (the call is in `Spec::args`).
    XRead,
    /// XREADGROUP BLOCK: run again through the write path, since it
    /// hands entries out. Also answers when the key or the group goes
    /// (with the error a fresh call would give).
    XReadGroup,
}

struct Spec {
    kind: Kind,
    keys: Vec<Vec<u8>>,
    /// Destination of a move.
    dst: Option<Vec<u8>>,
    /// `None` for non-blocking commands; `Some(None)` blocks forever.
    timeout: Option<Option<Duration>>,
    /// The whole call, for the kinds that rerun it (XREAD).
    args: Vec<Vec<u8>>,
}

impl Spec {
    fn null(&self) -> Frame {
        match self.kind {
            Kind::Move { .. } => Frame::Null,
            _ => Frame::NullArray,
        }
    }

    fn wants_zset(&self) -> bool {
        matches!(self.kind, Kind::ZPop { .. } | Kind::ZMPop { .. })
    }
}

/// A decimal float, or a hexadecimal integer as C's `strtold` also takes.
fn parse_seconds(s: &str) -> Option<f64> {
    let hex = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"));
    match hex {
        Some(digits) => u64::from_str_radix(digits, 16).ok().map(|n| n as f64),
        None => s.parse().ok(),
    }
}

fn parse_timeout(raw: &[u8]) -> Result<Option<Duration>, Frame> {
    let secs = std::str::from_utf8(raw)
        .ok()
        .and_then(parse_seconds)
        .filter(|s| !s.is_nan())
        .ok_or_else(|| Frame::error("ERR timeout is not a float or out of range"))?;
    if secs < 0.0 {
        return Err(Frame::error("ERR timeout is negative"));
    }
    // The reference server keeps timeouts in milliseconds in an i64.
    if secs * 1000.0 > i64::MAX as f64 {
        return Err(Frame::error("ERR timeout is out of range"));
    }
    Ok((secs > 0.0).then(|| Duration::from_secs_f64(secs)))
}

fn direction(raw: &[u8]) -> Result<bool, Frame> {
    match raw.to_ascii_uppercase().as_slice() {
        b"LEFT" => Ok(true),
        b"RIGHT" => Ok(false),
        _ => Err(syntax_error()),
    }
}

/// The keys, the `LEFT`/`RIGHT`/`MIN`/`MAX` word and the count of an MPOP.
type MPopArgs = (Vec<Vec<u8>>, Vec<u8>, usize);

/// `numkeys key [key ...] WHERE [COUNT n]` starting at `a[at]`, for the
/// MPOP family.
fn mpop_args(a: &Args, at: usize) -> Result<MPopArgs, Frame> {
    let numkeys = match a.get(at).and_then(|n| parse_i64(n)) {
        Some(n) if n > 0 => n as usize,
        _ => return Err(Frame::error("ERR numkeys should be greater than 0")),
    };
    let keys_end = at + 1 + numkeys;
    if keys_end >= a.len() {
        return Err(syntax_error());
    }
    let keys = a[at + 1..keys_end].to_vec();
    let where_ = a[keys_end].to_ascii_uppercase();
    let count = match &a[keys_end + 1..] {
        [] => 1,
        [opt, n] if opt.eq_ignore_ascii_case(b"COUNT") => match parse_i64(n) {
            Some(n) if n > 0 => n as usize,
            _ => return Err(Frame::error("ERR count should be greater than 0")),
        },
        _ => return Err(syntax_error()),
    };
    Ok((keys, where_, count))
}

fn parse(name: &[u8], a: &Args) -> Result<Spec, Frame> {
    let last = a.len() - 1;
    let spec = |kind, keys, timeout| Spec {
        kind,
        keys,
        dst: None,
        timeout,
        args: Vec::new(),
    };
    Ok(match name {
        b"BLPOP" | b"BRPOP" => spec(
            Kind::Pop {
                left: name == b"BLPOP",
            },
            a[1..last].to_vec(),
            Some(parse_timeout(&a[last])?),
        ),
        b"BZPOPMIN" | b"BZPOPMAX" => spec(
            Kind::ZPop {
                max: name == b"BZPOPMAX",
            },
            a[1..last].to_vec(),
            Some(parse_timeout(&a[last])?),
        ),
        b"BRPOPLPUSH" | b"BLMOVE" => {
            let (from_left, to_left) = if name == b"BLMOVE" {
                (direction(&a[3])?, direction(&a[4])?)
            } else {
                (false, true)
            };
            Spec {
                kind: Kind::Move { from_left, to_left },
                keys: vec![a[1].clone()],
                dst: Some(a[2].clone()),
                timeout: Some(parse_timeout(&a[last])?),
                args: Vec::new(),
            }
        }
        b"LMPOP" | b"BLMPOP" | b"ZMPOP" | b"BZMPOP" => {
            let blocking = name[0] == b'B';
            let timeout = if blocking {
                Some(parse_timeout(&a[1])?)
            } else {
                None
            };
            let (keys, where_, count) = mpop_args(a, if blocking { 2 } else { 1 })?;
            let kind = if name.ends_with(b"LMPOP") {
                Kind::MPop {
                    left: direction(&where_)?,
                    count,
                }
            } else {
                let max = match where_.as_slice() {
                    b"MIN" => false,
                    b"MAX" => true,
                    _ => return Err(syntax_error()),
                };
                Kind::ZMPop { max, count }
            };
            spec(kind, keys, timeout)
        }
        b"XREAD" | b"XREADGROUP" => {
            let r = stream::parse_read(a)?;
            Spec {
                kind: if name == b"XREAD" {
                    Kind::XRead
                } else {
                    Kind::XReadGroup
                },
                keys: r.keys(a).to_vec(),
                dst: None,
                timeout: r.block,
                args: a.to_vec(),
            }
        }
        _ => unreachable!("not a pop command"),
    })
}

fn side(left: bool) -> Vec<u8> {
    if left {
        b"LEFT".to_vec()
    } else {
        b"RIGHT".to_vec()
    }
}

/// Pops from the first key that has something. `None` means the client
/// would block. When serving waiters (`serving`), keys of the wrong type
/// are skipped instead of failing, so the client keeps waiting.
fn try_serve(
    spec: &Spec,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
    serving: bool,
) -> Option<Frame> {
    if let Kind::XReadGroup = spec.kind {
        return match run_locked(b"XREADGROUP", &spec.args, ks, db, client) {
            Frame::NullArray => None,
            reply => Some(reply),
        };
    }
    if let Kind::XRead = spec.kind {
        // Nothing is taken, so nothing goes through the write path.
        return match stream::xread(ks.db(client.db), &spec.args) {
            Frame::NullArray => None,
            reply => Some(reply),
        };
    }
    let want = if spec.wants_zset() { "zset" } else { "list" };
    for key in &spec.keys {
        let found = ks.db(client.db).get(key).map(|e| e.value.type_name());
        match found {
            None => continue,
            Some(t) if t != want => {
                if serving {
                    continue;
                }
                return Some(wrong_type());
            }
            Some(_) => {}
        }
        let k = key.clone();
        let run = |ks: &mut Keyspace, client: &mut Client, args: Vec<Vec<u8>>| {
            let name = args[0].clone();
            run_locked(&name, &args, ks, db, client)
        };
        let count_arg = |n: usize| n.to_string().into_bytes();
        let reply = match spec.kind {
            Kind::Pop { left } => {
                let cmd = if left {
                    b"LPOP".to_vec()
                } else {
                    b"RPOP".to_vec()
                };
                match run(ks, client, vec![cmd, k.clone()]) {
                    Frame::Bulk(v) => Frame::Array(vec![Frame::Bulk(k), Frame::Bulk(v)]),
                    other => other,
                }
            }
            Kind::Move { from_left, to_left } => {
                let dst = spec.dst.clone().expect("moves have a destination");
                run(
                    ks,
                    client,
                    vec![b"LMOVE".to_vec(), k, dst, side(from_left), side(to_left)],
                )
            }
            Kind::MPop { left, count } => {
                let cmd = if left {
                    b"LPOP".to_vec()
                } else {
                    b"RPOP".to_vec()
                };
                match run(ks, client, vec![cmd, k.clone(), count_arg(count)]) {
                    items @ Frame::Array(_) => Frame::Array(vec![Frame::Bulk(k), items]),
                    other => other,
                }
            }
            Kind::ZPop { max } => {
                let cmd = if max {
                    b"ZPOPMAX".to_vec()
                } else {
                    b"ZPOPMIN".to_vec()
                };
                match run(ks, client, vec![cmd, k.clone()]) {
                    Frame::Array(mut pair) if pair.len() == 2 => {
                        pair.insert(0, Frame::Bulk(k));
                        Frame::Array(pair)
                    }
                    other => other,
                }
            }
            Kind::ZMPop { max, count } => {
                let cmd = if max {
                    b"ZPOPMAX".to_vec()
                } else {
                    b"ZPOPMIN".to_vec()
                };
                match run(ks, client, vec![cmd, k.clone(), count_arg(count)]) {
                    Frame::Pairs(flat) => {
                        let pairs = flat.chunks(2).map(|p| Frame::Array(p.to_vec())).collect();
                        Frame::Array(vec![Frame::Bulk(k), Frame::Array(pairs)])
                    }
                    other => other,
                }
            }
            Kind::XRead | Kind::XReadGroup => unreachable!("handled above"),
        };
        return Some(reply);
    }
    None
}

/// Runs a pop command without blocking (inside `EXEC`, and `LMPOP`/`ZMPOP`
/// always): the null reply if there is nothing to pop.
pub(super) fn run_nonblocking(
    name: &[u8],
    a: &Args,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
) -> Frame {
    let spec = match parse(name, a) {
        Ok(spec) => spec,
        Err(err) => return err,
    };
    try_serve(&spec, ks, db, client, false).unwrap_or_else(|| spec.null())
}

/// What a blocking command replies when it times out.
pub(super) fn timeout_reply(name: &[u8]) -> Frame {
    match name.to_ascii_uppercase().as_slice() {
        b"BLMOVE" | b"BRPOPLPUSH" => Frame::Null,
        _ => Frame::NullArray,
    }
}

/// Runs a blocking command: pops right away if possible, otherwise
/// registers the client as a waiter.
pub(super) fn start(
    name: &[u8],
    a: &Args,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
) -> Outcome {
    let (min, max) = table::arity_of(name).expect("blocking commands are in the table");
    if a.len() < min || a.len() > max {
        return Outcome::Reply(wrong_args(&a[0]));
    }
    let spec = match parse(name, a) {
        Ok(spec) => spec,
        Err(err) => return Outcome::Reply(err),
    };
    if let Some(reply) = try_serve(&spec, ks, db, client, false) {
        return Outcome::Reply(reply);
    }
    let (tx, rx) = oneshot::channel();
    // A blocked XREAD waits for entries after the ones there now: `$`
    // becomes the current last ID before it is stored for retries.
    let args = match spec.kind {
        Kind::XRead => stream::pin_read_ids(ks.db(client.db), a),
        _ => a.to_vec(),
    };
    let id = ks.add_waiter(Waiter {
        db: client.db,
        keys: spec.keys.clone(),
        args,
        tx,
        client: Arc::clone(&client.info),
    });
    client.waiter = Some(id);
    Outcome::Block(Wait {
        id,
        rx,
        // A deadline too far off to represent means wait forever.
        deadline: spec
            .timeout
            .flatten()
            .and_then(|t| Instant::now().checked_add(t)),
        timeout_reply: spec.null(),
    })
}

/// Serves blocked clients whose keys were written to, oldest first. Called
/// after every command (and after a whole `EXEC`) with the lock held. A
/// served pop may itself make more keys ready (BLMOVE pushes), so this
/// loops until nothing is left.
pub(super) fn serve_ready(ks: &mut Keyspace, db: &Db) {
    let mut helper: Option<(Client, crate::pubsub::Inbox)> = None;
    while let Some((d, key)) = ks.take_ready() {
        for id in ks.waiting_on(d, &key) {
            let Some(waiter) = ks.waiter(id) else {
                continue;
            };
            let args = waiter.args.clone();
            let name = args[0].to_ascii_uppercase();
            // A group reader learns that its key is gone; others keep
            // waiting.
            if !ks.db(d).contains(&key) && name != b"XREADGROUP" {
                continue;
            }
            let Ok(spec) = parse(&name, &args) else {
                continue;
            };
            // Its connection is about to unregister it.
            if ks.waiter(id).is_none_or(|w| w.is_gone()) {
                continue;
            }
            let (client, _) = helper.get_or_insert_with(|| Client::new(db.hub().clone()));
            client.db = d;
            if let Some(reply) = try_serve(&spec, ks, db, client, true) {
                if let Some(waiter) = ks.remove_waiter(id) {
                    // The receiver is gone only if the client just left.
                    let _ = waiter.tx.send(reply);
                }
            }
        }
    }
}

/// Stops waiting (timeout or disconnect). Returns false if the client was
/// served in the meantime, in which case its reply is in the channel.
pub fn cancel(db: &Db, client: &mut Client, id: u64) -> bool {
    client.waiter = None;
    db.lock().remove_waiter(id).is_some()
}
