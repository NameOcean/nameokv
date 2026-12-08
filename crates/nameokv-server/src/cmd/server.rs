use nameokv_protocol::Frame;

use super::{Args, not_integer, parse_i64};

use crate::db::Keyspace;
use crate::pubsub::Client;

pub(super) fn ping(a: &Args) -> Frame {
    match a.get(1) {
        None => Frame::Simple("PONG".into()),
        Some(msg) => Frame::Bulk(msg.clone()),
    }
}

pub(super) fn select(ks: &Keyspace, client: &mut Client, a: &Args) -> Frame {
    match parse_i64(&a[1]) {
        Some(n) if n >= 0 && (n as usize) < ks.databases() => {
            client.db = n as usize;
            Frame::ok()
        }
        Some(_) => Frame::error("ERR DB index is out of range"),
        None => not_integer(),
    }
}

fn parse_timeout(raw: &[u8]) -> Result<i64, Frame> {
    match parse_i64(raw) {
        Some(t) if t >= 0 => Ok(t),
        Some(_) => Err(Frame::error("ERR timeout is negative")),
        None => Err(Frame::error(
            "ERR timeout is not an integer or out of range",
        )),
    }
}

/// `WAIT numreplicas timeout`: there are no replicas, so 0 at once.
pub(super) fn wait(a: &Args) -> Frame {
    if parse_i64(&a[1]).is_none() {
        return not_integer();
    }
    tri!(parse_timeout(&a[2]));
    Frame::Integer(0)
}

/// `WAITAOF numlocal numreplicas timeout`: with the AOF on, makes it
/// durable now and reports the local fsync; no replicas.
pub(super) fn waitaof(p: &crate::persist::Persistence, a: &Args) -> Frame {
    let numlocal = match parse_i64(&a[1]) {
        Some(n @ 0..=1) => n,
        Some(_) => return Frame::error("ERR value is out of range, value must between 0 and 1"),
        None => return not_integer(),
    };
    if parse_i64(&a[2]).is_none_or(|n| n < 0) {
        return Frame::error("ERR value is out of range, must be positive");
    }
    tri!(parse_timeout(&a[3]));
    match p.aof() {
        Some(aof) => {
            if aof.flush_and_sync().is_err() {
                return Frame::Array(vec![Frame::Integer(0), Frame::Integer(0)]);
            }
            Frame::Array(vec![Frame::Integer(1), Frame::Integer(0)])
        }
        None if numlocal > 0 => Frame::error(
            "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
        ),
        None => Frame::Array(vec![Frame::Integer(0), Frame::Integer(0)]),
    }
}
