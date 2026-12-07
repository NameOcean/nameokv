use nameokv_protocol::Frame;

use super::{Args, not_integer, parse_i64};
use crate::VERSION;
use crate::db::Store;
use crate::glob::glob_match;

pub(super) fn ping(a: &Args) -> Frame {
    match a.get(1) {
        None => Frame::Simple("PONG".into()),
        Some(msg) => Frame::Bulk(msg.clone()),
    }
}

pub(super) fn select(a: &Args) -> Frame {
    match parse_i64(&a[1]) {
        Some(0) => Frame::ok(),
        Some(_) => Frame::error("ERR DB index is out of range"),
        None => not_integer(),
    }
}

pub(super) fn hello(a: &Args) -> Frame {
    if let Some(proto) = a.get(1) {
        if proto.as_slice() != b"2" {
            return Frame::error("NOPROTO unsupported protocol version");
        }
    }
    let field = |k: &str, v: Frame| [Frame::bulk(k.as_bytes()), v];
    Frame::Array(
        [
            field("server", Frame::bulk("nameokv")),
            field("version", Frame::bulk(VERSION)),
            field("proto", Frame::Integer(2)),
            field("id", Frame::Integer(0)),
            field("mode", Frame::bulk("standalone")),
            field("role", Frame::bulk("master")),
            field("modules", Frame::Array(vec![])),
        ]
        .into_iter()
        .flatten()
        .collect(),
    )
}

pub(super) fn client(a: &Args) -> Frame {
    match a[1].to_ascii_uppercase().as_slice() {
        b"GETNAME" => Frame::Null,
        b"ID" => Frame::Integer(0),
        _ => Frame::ok(),
    }
}

pub(super) fn command(a: &Args) -> Frame {
    match a.get(1).map(|s| s.to_ascii_uppercase()).as_deref() {
        Some(b"COUNT") => Frame::Integer(0),
        _ => Frame::Array(vec![]),
    }
}

/// Read-only defaults reported by `CONFIG GET` so tools like
/// `redis-benchmark` find the parameters they probe.
const CONFIG_DEFAULTS: &[(&str, &str)] = &[
    ("appendonly", "no"),
    ("databases", "1"),
    ("maxmemory", "0"),
    ("save", ""),
];

pub(super) fn config(a: &Args) -> Frame {
    match a[1].to_ascii_uppercase().as_slice() {
        b"GET" => {
            let mut out = Vec::new();
            for (name, value) in CONFIG_DEFAULTS {
                if a[2..]
                    .iter()
                    .any(|p| glob_match(&p.to_ascii_lowercase(), name.as_bytes()))
                {
                    out.push(Frame::bulk(name.as_bytes()));
                    out.push(Frame::bulk(value.as_bytes()));
                }
            }
            Frame::Array(out)
        }
        _ => Frame::ok(),
    }
}

pub(super) fn info(s: &Store) -> Frame {
    let text = format!(
        "# Server\r\n\
         nameokv_version:{VERSION}\r\n\
         redis_version:7.2.4\r\n\
         redis_mode:standalone\r\n\
         \r\n\
         # Keyspace\r\n\
         db0:keys={},expires={},avg_ttl=0\r\n",
        s.len(),
        s.expiring_count()
    );
    Frame::bulk(text)
}
