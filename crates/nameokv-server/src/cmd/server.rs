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
