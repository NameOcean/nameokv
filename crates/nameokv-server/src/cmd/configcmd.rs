//! `CONFIG GET|SET|RESETSTAT|REWRITE|HELP`.
//!
//! Settings that are safe to change while the server runs live in
//! [`crate::config::Live`]; the rest (listen address, data paths, number
//! of databases) are reported but refuse `CONFIG SET`.

use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use super::{Args, introspect};
use crate::config::{Fsync, SavePoint, parse_save_points};
use crate::db::{Db, Keyspace};
use crate::evict::{Policy, parse_memory};
use crate::glob::glob_match;

const HELP: &[&str] = &[
    "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "GET <pattern>",
    "    Return parameters matching the glob-like <pattern> and their values.",
    "SET <directive> <value>",
    "    Set the configuration <directive> to <value>.",
    "RESETSTAT",
    "    Reset statistics reported by the INFO command.",
    "REWRITE",
    "    Rewrite the configuration file.",
    "HELP",
    "    Print this help.",
];

/// Every parameter `CONFIG GET` knows, in reply order. Aliases share the
/// value of the parameter they name.
const NAMES: &[&str] = &[
    "appenddirname",
    "appendfilename",
    "appendfsync",
    "appendonly",
    "bind",
    "busy-reply-threshold",
    "lua-time-limit",
    "databases",
    "dbfilename",
    "dir",
    "hz",
    "maxclients",
    "maxmemory",
    "maxmemory-policy",
    "maxmemory-samples",
    "port",
    "protected-mode",
    "requirepass",
    "save",
    "slowlog-log-slower-than",
    "slowlog-max-len",
    "timeout",
];

const IMMUTABLE: &[&str] = &[
    "appenddirname",
    "appendfilename",
    "appendonly",
    "bind",
    "databases",
    "dbfilename",
    "dir",
    "port",
];

fn canonical(name: &str) -> &str {
    match name {
        "lua-time-limit" => "busy-reply-threshold",
        n => n,
    }
}

fn yes_no(b: bool) -> String {
    if b { "yes" } else { "no" }.into()
}

fn value(db: &Db, name: &str) -> String {
    let p = db.persistence();
    let cfg = &p.config;
    let live = &p.live;
    let stats = db.stats();
    match canonical(name) {
        "appenddirname" => cfg.appenddirname.clone(),
        "appendfilename" => cfg.appendfilename.clone(),
        "appendfsync" => live.appendfsync().as_str().into(),
        "appendonly" => yes_no(cfg.appendonly),
        "bind" => cfg.bind.clone(),
        "busy-reply-threshold" => live.busy_reply_threshold().to_string(),
        "databases" => cfg.databases.to_string(),
        "dbfilename" => cfg.dbfilename.clone(),
        "dir" => cfg.dir.display().to_string(),
        "hz" => live.hz().to_string(),
        "maxclients" => live.maxclients().to_string(),
        "maxmemory" => live.maxmemory().to_string(),
        "maxmemory-policy" => live.maxmemory_policy().as_str().into(),
        "maxmemory-samples" => live.maxmemory_samples().to_string(),
        "port" => cfg.port.to_string(),
        "protected-mode" => yes_no(live.protected_mode()),
        "requirepass" => live.requirepass().unwrap_or_default(),
        "save" => live.save_string(),
        "slowlog-log-slower-than" => stats
            .slowlog_slower_than
            .load(Ordering::Relaxed)
            .to_string(),
        "slowlog-max-len" => stats.slowlog_max_len.load(Ordering::Relaxed).to_string(),
        "timeout" => live.timeout().to_string(),
        _ => String::new(),
    }
}

/// A validated new value, applied only once every pair checks out.
enum Value {
    Memory(u64),
    Policy(Policy),
    Int(i64),
    Bool(bool),
    Save(Vec<SavePoint>),
    Fsync(Fsync),
    Text(String),
}

fn int_in(raw: &str, min: i64, max: i64) -> Result<Value, String> {
    let n: i64 = raw
        .parse()
        .map_err(|_| "argument couldn't be parsed into an integer".to_string())?;
    if n < min || n > max {
        return Err(format!(
            "argument must be between {min} and {max} inclusive"
        ));
    }
    Ok(Value::Int(n))
}

fn parse(name: &str, raw: &str) -> Result<Value, String> {
    match name {
        "maxmemory" => parse_memory(raw)
            .map(Value::Memory)
            .map_err(|_| "argument must be a memory value".into()),
        "maxmemory-policy" => Policy::parse(raw).map(Value::Policy).map_err(|_| {
            "argument(s) must be one of the following: volatile-lru, volatile-lfu, \
             volatile-random, volatile-ttl, allkeys-lru, allkeys-lfu, allkeys-random, \
             noeviction"
                .into()
        }),
        "maxmemory-samples" => int_in(raw, 1, 64),
        "timeout" => int_in(raw, 0, i32::MAX as i64),
        "maxclients" => int_in(raw, 1, u32::MAX as i64),
        "hz" => int_in(raw, 0, i32::MAX as i64),
        "busy-reply-threshold" | "slowlog-max-len" => int_in(raw, 0, i64::MAX),
        "slowlog-log-slower-than" => int_in(raw, -1, i64::MAX),
        "protected-mode" => match raw.to_ascii_lowercase().as_str() {
            "yes" => Ok(Value::Bool(true)),
            "no" => Ok(Value::Bool(false)),
            _ => Err("argument must be 'yes' or 'no'".into()),
        },
        "save" => parse_save_points(raw)
            .map(Value::Save)
            .map_err(|_| "Invalid save parameters".into()),
        "appendfsync" => Fsync::parse(raw)
            .map(Value::Fsync)
            .map_err(|_| "argument(s) must be one of the following: everysec, always, no".into()),
        "requirepass" => Ok(Value::Text(raw.to_string())),
        _ => Err("can't set immutable config".into()),
    }
}

fn apply(db: &Db, name: &str, v: Value) {
    let p = db.persistence();
    let live = &p.live;
    let stats = db.stats();
    match (name, v) {
        ("maxmemory", Value::Memory(n)) => live.set_maxmemory(n),
        ("maxmemory-policy", Value::Policy(pol)) => live.set_maxmemory_policy(pol),
        ("maxmemory-samples", Value::Int(n)) => live.set_maxmemory_samples(n as usize),
        ("timeout", Value::Int(n)) => live.set_timeout(n as u64),
        ("maxclients", Value::Int(n)) => live.set_maxclients(n as usize),
        // Like the reference server: the effective rate stays in 1..=500.
        ("hz", Value::Int(n)) => live.set_hz((n as u64).clamp(1, 500)),
        ("busy-reply-threshold", Value::Int(n)) => live.set_busy_reply_threshold(n as u64),
        ("slowlog-max-len", Value::Int(n)) => {
            stats.slowlog_max_len.store(n as usize, Ordering::Relaxed);
            stats.trim_slowlog();
        }
        ("slowlog-log-slower-than", Value::Int(n)) => {
            stats.slowlog_slower_than.store(n, Ordering::Relaxed);
        }
        ("protected-mode", Value::Bool(b)) => live.set_protected_mode(b),
        ("save", Value::Save(points)) => live.set_save_points(points),
        ("appendfsync", Value::Fsync(f)) => {
            live.set_appendfsync(f);
            if let Some(aof) = p.aof() {
                aof.set_fsync_policy(f);
            }
        }
        ("requirepass", Value::Text(s)) => {
            live.set_requirepass(if s.is_empty() { None } else { Some(s) })
        }
        _ => {}
    }
}

fn set(db: &Db, a: &Args) -> Frame {
    let pairs = &a[2..];
    let first = String::from_utf8_lossy(&pairs[0]).into_owned();
    if pairs.len() % 2 != 0 {
        return Frame::error(format!(
            "ERR Unknown option or number of arguments for CONFIG SET - '{first}'"
        ));
    }
    let failed = |given: &str, why: &str| {
        Frame::error(format!(
            "ERR CONFIG SET failed (possibly related to argument '{given}') - {why}"
        ))
    };
    let mut changes: Vec<(&'static str, Value)> = Vec::new();
    for pair in pairs.chunks(2) {
        let given = String::from_utf8_lossy(&pair[0]).into_owned();
        let lower = given.to_ascii_lowercase();
        let Some(&known) = NAMES.iter().find(|n| **n == lower) else {
            return Frame::error(format!(
                "ERR Unknown option or number of arguments for CONFIG SET - '{given}'"
            ));
        };
        let name = canonical(known);
        if changes.iter().any(|(n, _)| *n == name) {
            return failed(&given, "duplicate parameter");
        }
        if IMMUTABLE.contains(&name) {
            return failed(&given, "can't set immutable config");
        }
        let raw = String::from_utf8_lossy(&pair[1]);
        match parse(name, &raw) {
            Ok(v) => changes.push((name, v)),
            Err(why) => return failed(&given, &why),
        }
    }
    for (name, v) in changes {
        apply(db, name, v);
    }
    Frame::ok()
}

fn get(db: &Db, a: &Args) -> Frame {
    let patterns: Vec<Vec<u8>> = a[2..].iter().map(|p| p.to_ascii_lowercase()).collect();
    let mut out = Vec::new();
    for name in NAMES {
        if patterns.iter().any(|p| glob_match(p, name.as_bytes())) {
            out.push(Frame::bulk(name.as_bytes()));
            out.push(Frame::bulk(value(db, name)));
        }
    }
    Frame::Array(out)
}

/// `CONFIG RESETSTAT`: command, error and connection counters, keyspace
/// hits/misses and the expired/evicted counts.
fn resetstat(db: &Db, ks: &mut Keyspace) -> Frame {
    db.stats().reset();
    for i in 0..ks.dbs_len() {
        let s = ks.db(i);
        s.hits = 0;
        s.misses = 0;
        s.expired = 0;
    }
    ks.evicted = 0;
    Frame::ok()
}

pub(super) fn config(a: &Args, db: &Db, ks: &mut Keyspace) -> Frame {
    if let Err(e) = introspect::subcommand("config", a) {
        return e;
    }
    match a[1].to_ascii_lowercase().as_slice() {
        b"get" => get(db, a),
        b"set" => set(db, a),
        b"resetstat" => resetstat(db, ks),
        b"rewrite" => Frame::error("ERR The server is running without a config file"),
        _ => Frame::Array(HELP.iter().map(|l| Frame::Simple((*l).into())).collect()),
    }
}
