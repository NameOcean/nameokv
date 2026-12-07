use nameokv_protocol::Frame;

use super::{Args, not_integer, parse_i64};
use crate::VERSION;
use std::sync::atomic::Ordering;

use crate::config::Config;
use crate::db::Keyspace;
use crate::glob::glob_match;
use crate::persist::Persistence;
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

pub(super) fn client(a: &Args, id: u64) -> Frame {
    match a[1].to_ascii_uppercase().as_slice() {
        b"GETNAME" => Frame::Null,
        b"ID" => Frame::Integer(id as i64),
        _ => Frame::ok(),
    }
}

pub(super) fn command(a: &Args) -> Frame {
    match a.get(1).map(|s| s.to_ascii_uppercase()).as_deref() {
        Some(b"COUNT") => Frame::Integer(0),
        _ => Frame::Array(vec![]),
    }
}

/// `CONFIG GET` answers from the live config. Changing settings at runtime
/// is not supported yet, and says so instead of pretending to succeed.
pub(super) fn config(a: &Args, cfg: &Config) -> Frame {
    match a[1].to_ascii_uppercase().as_slice() {
        b"GET" => {
            let values: [(&str, String); 10] = [
                ("appenddirname", cfg.appenddirname.clone()),
                ("appendfilename", cfg.appendfilename.clone()),
                ("appendfsync", cfg.appendfsync.as_str().into()),
                (
                    "appendonly",
                    if cfg.appendonly { "yes" } else { "no" }.into(),
                ),
                ("bind", cfg.bind.clone()),
                ("databases", cfg.databases.to_string()),
                ("dbfilename", cfg.dbfilename.clone()),
                ("dir", cfg.dir.display().to_string()),
                ("port", cfg.port.to_string()),
                ("save", cfg.save_string()),
            ];
            let mut out = Vec::new();
            for (name, value) in values {
                if a[2..]
                    .iter()
                    .any(|p| glob_match(&p.to_ascii_lowercase(), name.as_bytes()))
                {
                    out.push(Frame::bulk(name.as_bytes()));
                    out.push(Frame::bulk(value));
                }
            }
            Frame::Array(out)
        }
        b"RESETSTAT" => Frame::ok(),
        _ => Frame::error(format!(
            "ERR CONFIG {} is not supported yet",
            String::from_utf8_lossy(&a[1]).to_uppercase()
        )),
    }
}

fn ok_err(ok: bool) -> &'static str {
    if ok { "ok" } else { "err" }
}

pub(super) fn info(ks: &Keyspace, p: &Persistence) -> Frame {
    let aof = p.aof();
    let (base, incr) = aof.map_or((0, 0), |a| a.sizes());
    let text = format!(
        "# Server\r\n\
         nameokv_version:{VERSION}\r\n\
         redis_version:7.2.4\r\n\
         redis_mode:standalone\r\n\
         \r\n\
         # Clients\r\n\
         blocked_clients:{}\r\n\
         \r\n\
         # Persistence\r\n\
         loading:0\r\n\
         rdb_changes_since_last_save:{}\r\n\
         rdb_bgsave_in_progress:{}\r\n\
         rdb_last_save_time:{}\r\n\
         rdb_last_bgsave_status:{}\r\n\
         aof_enabled:{}\r\n\
         aof_rewrite_in_progress:{}\r\n\
         aof_last_bgrewrite_status:{}\r\n\
         aof_last_write_status:{}\r\n\
         aof_base_size:{}\r\n\
         aof_current_size:{}\r\n\
         \r\n\
         # Keyspace\r\n",
        ks.blocked_count(),
        p.dirty.load(Ordering::Relaxed),
        p.bgsave_in_progress.load(Ordering::Relaxed) as u8,
        p.last_save.load(Ordering::Relaxed),
        ok_err(p.last_bgsave_ok.load(Ordering::Relaxed)),
        aof.is_some() as u8,
        aof.is_some_and(|a| a.rewrite_in_progress.load(Ordering::Relaxed)) as u8,
        ok_err(aof.is_none_or(|a| a.last_rewrite_ok.load(Ordering::Relaxed))),
        ok_err(!aof.is_some_and(|a| a.is_write_failing())),
        base,
        base + incr,
    );
    let mut text = text;
    for (i, s) in ks.iter().filter(|(_, s)| !s.is_empty()) {
        text += &format!(
            "db{i}:keys={},expires={},avg_ttl=0\r\n",
            s.len(),
            s.expiring_count()
        );
    }
    Frame::bulk(text)
}
