//! `CONFIG GET|SET|RESETSTAT|REWRITE|HELP`.
//!
//! Settings that are safe to change while the server runs live in
//! [`crate::config::Live`]; the rest (listen address, data paths, number
//! of databases) are reported but refuse `CONFIG SET`.

use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use super::{Args, introspect};
use crate::conffile::{self, Setting};
use crate::config::{Config, Fsync, Live, SavePoint, parse_save_points};
use crate::db::{Db, Keyspace};
use crate::evict::{Policy, parse_memory};
use crate::glob::glob_match;
use crate::limits::{self, Limits};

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
    "acl-pubsub-default",
    "aclfile",
    "acllog-max-len",
    "appenddirname",
    "appendfilename",
    "appendfsync",
    "appendonly",
    "bind",
    "busy-reply-threshold",
    "lua-time-limit",
    "connection-threads",
    "databases",
    "dbfilename",
    "dir",
    "hash-max-listpack-entries",
    "hash-max-listpack-value",
    "hash-max-ziplist-entries",
    "hash-max-ziplist-value",
    "set-max-intset-entries",
    "set-max-listpack-entries",
    "set-max-listpack-value",
    "hz",
    "logfile",
    "maxclients",
    "maxmemory",
    "maxmemory-policy",
    "maxmemory-samples",
    "notify-keyspace-events",
    "pidfile",
    "port",
    "protected-mode",
    "requirepass",
    "save",
    "slowlog-log-slower-than",
    "slowlog-max-len",
    "timeout",
    "tls-auth-clients",
    "tls-ca-cert-dir",
    "tls-ca-cert-file",
    "tls-cert-file",
    "tls-ciphersuites",
    "tls-key-file",
    "tls-port",
    "tls-protocols",
    "unixsocket",
    "unixsocketgroup",
    "unixsocketperm",
    "zset-max-listpack-entries",
    "zset-max-listpack-value",
    "zset-max-ziplist-entries",
    "zset-max-ziplist-value",
];

const IMMUTABLE: &[&str] = &[
    "aclfile",
    "appenddirname",
    "appendfilename",
    "appendonly",
    "bind",
    "connection-threads",
    "databases",
    "dbfilename",
    "dir",
    "logfile",
    "pidfile",
    "port",
    "tls-port",
    "unixsocket",
    "unixsocketgroup",
    "unixsocketperm",
];

fn canonical(name: &str) -> &str {
    match name {
        "lua-time-limit" => "busy-reply-threshold",
        n => limits::canonical(n).unwrap_or(n),
    }
}

fn yes_no(b: bool) -> String {
    if b { "yes" } else { "no" }.into()
}

fn path_or_empty(p: &Option<std::path::PathBuf>) -> String {
    p.as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_default()
}

/// A parameter's value from the startup config, the live settings, the
/// slow log limits and the encoding limits.
fn render(cfg: &Config, live: &Live, slowlog: (i64, usize), enc: Limits, name: &str) -> String {
    match canonical(name) {
        "acl-pubsub-default" => if live.acl().all_channels() {
            "allchannels"
        } else {
            "resetchannels"
        }
        .into(),
        "aclfile" => path_or_empty(&cfg.aclfile),
        "acllog-max-len" => live.acl().log_max().to_string(),
        "appenddirname" => cfg.appenddirname.clone(),
        "appendfilename" => cfg.appendfilename.clone(),
        "appendfsync" => live.appendfsync().as_str().into(),
        "appendonly" => yes_no(cfg.appendonly),
        "bind" => cfg.bind.clone(),
        "busy-reply-threshold" => live.busy_reply_threshold().to_string(),
        "connection-threads" => cfg.connection_threads.to_string(),
        "databases" => cfg.databases.to_string(),
        "dbfilename" => cfg.dbfilename.clone(),
        "dir" => cfg.dir.display().to_string(),
        "hz" => live.hz().to_string(),
        "logfile" => path_or_empty(&cfg.logfile),
        "maxclients" => live.maxclients().to_string(),
        "maxmemory" => live.maxmemory().to_string(),
        "maxmemory-policy" => live.maxmemory_policy().as_str().into(),
        "maxmemory-samples" => live.maxmemory_samples().to_string(),
        "notify-keyspace-events" => crate::notify::format_flags(live.notify_events()),
        "pidfile" => path_or_empty(&cfg.pidfile),
        "port" => cfg.port.to_string(),
        "protected-mode" => yes_no(live.protected_mode()),
        "requirepass" => live.requirepass().unwrap_or_default(),
        "save" => live.save_string(),
        "slowlog-log-slower-than" => slowlog.0.to_string(),
        "slowlog-max-len" => slowlog.1.to_string(),
        "timeout" => live.timeout().to_string(),
        "tls-port" => cfg.tls_port.to_string(),
        n if crate::tls::NAMES.contains(&n) => live.tls().settings().get(n),
        "unixsocket" => path_or_empty(&cfg.unixsocket),
        "unixsocketgroup" => cfg.unixsocketgroup.clone().unwrap_or_default(),
        "unixsocketperm" => format!("{:o}", cfg.unixsocketperm),
        n => enc.field(n).map(|v| v.to_string()).unwrap_or_default(),
    }
}

fn value(db: &Db, name: &str) -> String {
    let p = db.persistence();
    let stats = db.stats();
    let slowlog = (
        stats.slowlog_slower_than.load(Ordering::Relaxed),
        stats.slowlog_max_len.load(Ordering::Relaxed),
    );
    render(&p.config, &p.live, slowlog, limits::get(), name)
}

/// `CONFIG REWRITE`: puts the current settings back into the config file
/// the server started from, keeping its comments and other directives.
fn rewrite(db: &Db) -> Frame {
    let Some(path) = &db.persistence().config.config_file else {
        return Frame::error("ERR The server is running without a config file");
    };
    let defaults = Config::default();
    let default_live = Live::new(&defaults);
    let default_slowlog = (defaults.slowlog_log_slower_than, defaults.slowlog_max_len);
    let mut settings: Vec<Setting> = NAMES
        .iter()
        .filter(|&&n| canonical(n) == n)
        .map(|&name| {
            let v = value(db, name);
            let lines = match name {
                "save" if v.is_empty() => vec![vec![String::new()]],
                "save" => v
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .chunks(2)
                    .map(|p| p.iter().map(|s| s.to_string()).collect())
                    .collect(),
                "bind" => vec![v.split_whitespace().map(String::from).collect()],
                _ => vec![vec![v.clone()]],
            };
            Setting {
                name,
                aliases: match name {
                    "busy-reply-threshold" => &["lua-time-limit"],
                    "slowlog-log-slower-than" => &["commandlog-execution-slower-than"],
                    "slowlog-max-len" => &["commandlog-slow-execution-max-len"],
                    n => match limits::NAMES.iter().find(|(c, _)| *c == n) {
                        Some((_, Some(old))) => std::slice::from_ref(old),
                        _ => &[],
                    },
                },
                force: v
                    != render(
                        &defaults,
                        &default_live,
                        default_slowlog,
                        defaults.encodings,
                        name,
                    ),
                lines,
            }
        })
        .collect();
    // The users go here unless they have a file of their own.
    let p = db.persistence();
    if p.config.aclfile.is_none() {
        settings.push(Setting {
            name: "user",
            aliases: &[],
            lines: p.live.acl().config_lines(p.live.requirepass().as_deref()),
            force: true,
        });
    }
    match conffile::rewrite(path, &settings) {
        Ok(()) => Frame::ok(),
        Err(err) => Frame::error(format!("ERR Rewriting config file: {err}")),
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
        "busy-reply-threshold" | "slowlog-max-len" | "acllog-max-len" => int_in(raw, 0, i64::MAX),
        n if limits::canonical(n).is_some() => int_in(raw, 0, i64::MAX),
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
        "notify-keyspace-events" => crate::notify::parse_flags(raw)
            .map(|f| Value::Int(f.into()))
            .ok_or_else(|| crate::notify::BAD_FLAGS.into()),
        "acl-pubsub-default" => conffile::pubsub_default(raw).map(Value::Bool),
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
        ("notify-keyspace-events", Value::Int(n)) => live.set_notify_events(n as u32),
        ("busy-reply-threshold", Value::Int(n)) => live.set_busy_reply_threshold(n as u64),
        ("slowlog-max-len", Value::Int(n)) => {
            stats.slowlog_max_len.store(n as usize, Ordering::Relaxed);
            stats.trim_slowlog();
        }
        ("slowlog-log-slower-than", Value::Int(n)) => {
            stats.slowlog_slower_than.store(n, Ordering::Relaxed);
        }
        // Collections convert by the new limits from their next write on.
        (n, Value::Int(v)) if limits::canonical(n).is_some() => {
            let mut l = limits::get();
            *l.field_mut(n).expect("a limit") = v as usize;
            limits::set(l);
        }
        ("acl-pubsub-default", Value::Bool(b)) => live.acl().set_all_channels(b),
        ("acllog-max-len", Value::Int(n)) => live.acl().set_log_max(n as usize),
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
    let live = &db.persistence().live;
    // The TLS settings change together, or not at all: a new certificate
    // only works with its key.
    let mut tls: Option<(String, crate::tls::Settings)> = None;
    let mut tls_seen: Vec<&str> = Vec::new();
    for pair in pairs.chunks(2) {
        let given = String::from_utf8_lossy(&pair[0]).into_owned();
        let lower = given.to_ascii_lowercase();
        let Some(&known) = NAMES.iter().find(|n| **n == lower) else {
            return Frame::error(format!(
                "ERR Unknown option or number of arguments for CONFIG SET - '{given}'"
            ));
        };
        let name = canonical(known);
        if changes.iter().any(|(n, _)| *n == name) || tls_seen.contains(&name) {
            return failed(&given, "duplicate parameter");
        }
        if IMMUTABLE.contains(&name) {
            return failed(&given, "can't set immutable config");
        }
        let raw = String::from_utf8_lossy(&pair[1]);
        if crate::tls::NAMES.contains(&name) {
            tls_seen.push(name);
            let (_, new) = tls.get_or_insert_with(|| (given.clone(), live.tls().settings()));
            if let Err(why) = new.set(name, &raw) {
                return failed(&given, &why);
            }
            continue;
        }
        match parse(name, &raw) {
            Ok(v) => changes.push((name, v)),
            Err(why) => return failed(&given, &why),
        }
    }
    if let Some((given, new)) = tls {
        if let Err(why) = live.tls().change(new) {
            return failed(&given, &why);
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
    Frame::Map(out)
}

/// `CONFIG RESETSTAT`: command, error and connection counters, keyspace
/// hits/misses and the expired/evicted counts.
fn resetstat(db: &Db, ks: &mut Keyspace) -> Frame {
    db.stats().reset();
    db.persistence().live.acl().reset_denied();
    for i in 0..ks.dbs_len() {
        let s = ks.db(i);
        s.reset_stats();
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
        b"rewrite" => rewrite(db),
        _ => Frame::Array(HELP.iter().map(|l| Frame::Simple((*l).into())).collect()),
    }
}
