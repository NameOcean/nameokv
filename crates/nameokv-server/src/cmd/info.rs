//! `INFO [section ...]`.

use std::sync::OnceLock;
use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use super::{Args, introspect};
use crate::acl::Reason;
use crate::alloc::human;
use crate::db::{Db, Keyspace};
use crate::{GIT_DIRTY, GIT_SHA, TARGET, VERSION};

/// Sections of a bare `INFO` (and `INFO default`).
const DEFAULT: &[&str] = &[
    "server",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "cpu",
    "modules",
    "errorstats",
    "cluster",
    "keyspace",
];

/// `INFO all` adds the per-command statistics; `everything` is the same
/// here (there are no modules).
const ALL: &[&str] = &[
    "server",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "cpu",
    "modules",
    "commandstats",
    "errorstats",
    "cluster",
    "keyspace",
];

/// A 40-character hex id, fixed for the life of the process.
fn hex_id(salt: &str) -> String {
    let seed = format!(
        "{salt}:{}:{:?}",
        std::process::id(),
        std::time::SystemTime::now()
    );
    sha1_smol::Sha1::from(seed).digest().to_string()
}

fn run_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| hex_id("run"))
}

fn repl_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| hex_id("repl"))
}

fn ok_err(ok: bool) -> &'static str {
    if ok { "ok" } else { "err" }
}

/// User and system CPU seconds of this process and of its children.
fn cpu_times() -> [f64; 4] {
    #[cfg(unix)]
    {
        fn usage(who: libc::c_int) -> (f64, f64) {
            // SAFETY: getrusage only writes into the struct we pass.
            let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
            if unsafe { libc::getrusage(who, &mut ru) } != 0 {
                return (0.0, 0.0);
            }
            let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
            (secs(ru.ru_stime), secs(ru.ru_utime))
        }
        let (sys, user) = usage(libc::RUSAGE_SELF);
        let (csys, cuser) = usage(libc::RUSAGE_CHILDREN);
        [sys, user, csys, cuser]
    }
    #[cfg(not(unix))]
    {
        [0.0; 4]
    }
}

fn section(out: &mut String, db: &Db, ks: &Keyspace, name: &str) {
    let p = db.persistence();
    let live = &p.live;
    let stats = db.stats();
    let hub = db.hub();
    if !out.is_empty() {
        out.push_str("\r\n");
    }
    let mut line = |s: String| {
        out.push_str(&s);
        out.push_str("\r\n");
    };
    match name {
        "server" => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            let uptime = stats.started.elapsed().as_secs();
            let exe = std::env::current_exe()
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            line("# Server".into());
            line(format!("nameokv_version:{VERSION}"));
            line(format!("nameokv_git_sha1:{GIT_SHA}"));
            line(format!("nameokv_git_dirty:{GIT_DIRTY}"));
            line(format!("nameokv_build_target:{TARGET}"));
            line("redis_version:7.2.4".into());
            line("redis_mode:standalone".into());
            line(format!(
                "os:{} {}",
                std::env::consts::OS,
                std::env::consts::ARCH
            ));
            line(format!("arch_bits:{}", usize::BITS));
            line("multiplexing_api:tokio".into());
            line(format!("process_id:{}", std::process::id()));
            line("process_supervised:no".into());
            line(format!("run_id:{}", run_id()));
            let port = match p.config.port {
                0 => p.config.tls_port,
                port => port,
            };
            line(format!("tcp_port:{port}"));
            line(format!("server_time_usec:{}", now.as_micros()));
            line(format!("uptime_in_seconds:{uptime}"));
            line(format!("uptime_in_days:{}", uptime / 86400));
            line(format!("hz:{}", live.hz()));
            line(format!("configured_hz:{}", live.hz()));
            line(format!("executable:{exe}"));
            line(format!(
                "config_file:{}",
                p.config
                    .config_file
                    .as_ref()
                    .map(|f| f.display().to_string())
                    .unwrap_or_default()
            ));
            line("io_threads_active:0".into());
        }
        "clients" => {
            let clients = &hub.clients;
            line("# Clients".into());
            line(format!(
                "connected_clients:{}",
                hub.connected.load(Ordering::Relaxed)
            ));
            line("cluster_connections:0".into());
            line(format!("maxclients:{}", live.maxclients()));
            line(format!("blocked_clients:{}", ks.blocked_count()));
            line("tracking_clients:0".into());
            line(format!(
                "pubsub_clients:{}",
                clients.count(|c| c.is_pubsub())
            ));
            line(format!(
                "watching_clients:{}",
                clients.count(|c| c.watch.load(Ordering::Relaxed) > 0)
            ));
            line(format!("total_watched_keys:{}", ks.watched_keys()));
            line(format!("total_blocking_keys:{}", ks.blocking_keys()));
        }
        "memory" => {
            let used = crate::alloc::used_memory() as u64;
            let peak = crate::alloc::peak_memory() as u64;
            let max = live.maxmemory();
            line("# Memory".into());
            line(format!("used_memory:{used}"));
            line(format!("used_memory_human:{}", human(used)));
            line(format!("used_memory_peak:{peak}"));
            line(format!("used_memory_peak_human:{}", human(peak)));
            line(format!(
                "used_memory_peak_perc:{:.2}%",
                used as f64 * 100.0 / peak.max(1) as f64
            ));
            line(format!("maxmemory:{max}"));
            line(format!("maxmemory_human:{}", human(max)));
            line(format!(
                "maxmemory_policy:{}",
                live.maxmemory_policy().as_str()
            ));
            line(format!("mem_allocator:{}", crate::alloc::ALLOCATOR));
        }
        "persistence" => {
            let aof = p.aof();
            let (base, incr) = aof.map_or((0, 0), |a| a.sizes());
            line("# Persistence".into());
            line("loading:0".into());
            line(format!("rdb_changes_since_last_save:{}", p.dirty()));
            line(format!(
                "rdb_bgsave_in_progress:{}",
                p.bgsave_in_progress.load(Ordering::Relaxed) as u8
            ));
            line(format!(
                "rdb_last_save_time:{}",
                p.last_save.load(Ordering::Relaxed)
            ));
            line(format!(
                "rdb_last_bgsave_status:{}",
                ok_err(p.last_bgsave_ok.load(Ordering::Relaxed))
            ));
            line(format!("aof_enabled:{}", aof.is_some() as u8));
            line(format!(
                "aof_rewrite_in_progress:{}",
                aof.is_some_and(|a| a.rewrite_in_progress.load(Ordering::Relaxed)) as u8
            ));
            line(format!(
                "aof_last_bgrewrite_status:{}",
                ok_err(aof.is_none_or(|a| a.last_rewrite_ok.load(Ordering::Relaxed)))
            ));
            line(format!(
                "aof_last_write_status:{}",
                ok_err(!aof.is_some_and(|a| a.is_write_failing()))
            ));
            if aof.is_some() {
                line(format!("aof_base_size:{base}"));
                line(format!("aof_current_size:{}", base + incr));
            }
        }
        "stats" => {
            let (ops, inb, outb) = stats.rates();
            let (hits, misses, expired) = ks.read_stats();
            line("# Stats".into());
            line(format!(
                "total_connections_received:{}",
                stats.connections_received.load(Ordering::Relaxed)
            ));
            line(format!("total_commands_processed:{}", stats.total_calls()));
            line(format!("instantaneous_ops_per_sec:{ops}"));
            line(format!("total_net_input_bytes:{}", stats.net_in()));
            line(format!("total_net_output_bytes:{}", stats.net_out()));
            line(format!(
                "instantaneous_input_kbps:{:.2}",
                inb as f64 / 1024.0
            ));
            line(format!(
                "instantaneous_output_kbps:{:.2}",
                outb as f64 / 1024.0
            ));
            line(format!(
                "rejected_connections:{}",
                stats.rejected_connections.load(Ordering::Relaxed)
            ));
            line(format!(
                "expired_subkeys:{}",
                crate::dict::EXPIRED_FIELDS.load(Ordering::Relaxed)
            ));
            line(format!("expired_keys:{expired}"));
            line(format!("evicted_keys:{}", ks.evicted));
            line(format!("keyspace_hits:{hits}"));
            line(format!("keyspace_misses:{misses}"));
            line(format!("pubsub_channels:{}", hub.channels(None).len()));
            line(format!("pubsub_patterns:{}", hub.pattern_count()));
            line(format!(
                "total_error_replies:{}",
                stats.total_errors.load(Ordering::Relaxed)
            ));
            for reason in [Reason::Auth, Reason::Command, Reason::Key, Reason::Channel] {
                line(format!(
                    "acl_access_denied_{}:{}",
                    if reason == Reason::Command {
                        "cmd"
                    } else {
                        reason.as_str()
                    },
                    live.acl().denied(reason)
                ));
            }
        }
        "replication" => {
            line("# Replication".into());
            line("role:master".into());
            line("connected_slaves:0".into());
            line("master_failover_state:no-failover".into());
            line(format!("master_replid:{}", repl_id()));
            line(format!("master_replid2:{}", "0".repeat(40)));
            line("master_repl_offset:0".into());
            line("second_repl_offset:-1".into());
            line("repl_backlog_active:0".into());
            line("repl_backlog_size:1048576".into());
            line("repl_backlog_first_byte_offset:0".into());
            line("repl_backlog_histlen:0".into());
        }
        "cpu" => {
            let [sys, user, csys, cuser] = cpu_times();
            line("# CPU".into());
            line(format!("used_cpu_sys:{sys:.6}"));
            line(format!("used_cpu_user:{user:.6}"));
            line(format!("used_cpu_sys_children:{csys:.6}"));
            line(format!("used_cpu_user_children:{cuser:.6}"));
        }
        "modules" => line("# Modules".into()),
        "commandstats" => {
            line("# Commandstats".into());
            for slot in 0..introspect::slots() {
                let c = stats.command(slot);
                if c.calls == 0 && c.rejected == 0 && c.failed == 0 {
                    continue;
                }
                line(format!(
                    "cmdstat_{}:calls={},usec={},usec_per_call={:.2},rejected_calls={},failed_calls={}",
                    introspect::slot_meta(slot).name,
                    c.calls,
                    c.nanos / 1000,
                    if c.calls == 0 {
                        0.0
                    } else {
                        c.nanos as f64 / 1000.0 / c.calls as f64
                    },
                    c.rejected,
                    c.failed,
                ));
            }
        }
        "errorstats" => {
            line("# Errorstats".into());
            for (code, count) in stats.errors() {
                line(format!("errorstat_{code}:count={count}"));
            }
        }
        "cluster" => {
            line("# Cluster".into());
            line("cluster_enabled:0".into());
        }
        "keyspace" => {
            line("# Keyspace".into());
            for (i, s) in ks.iter().filter(|(_, s)| !s.is_empty()) {
                line(format!(
                    "db{i}:keys={},expires={},avg_ttl=0,subexpiry={}",
                    s.len(),
                    s.expiring_count(),
                    s.field_expiring_count()
                ));
            }
        }
        _ => {}
    }
}

pub(super) fn info(a: &Args, db: &Db, ks: &Keyspace) -> Frame {
    let mut wanted: Vec<&str> = Vec::new();
    let add = |names: &[&'static str], wanted: &mut Vec<&str>| {
        for n in names {
            if !wanted.contains(n) {
                wanted.push(n);
            }
        }
    };
    if a.len() == 1 {
        add(DEFAULT, &mut wanted);
    }
    let args: Vec<String> = a[1..]
        .iter()
        .map(|s| String::from_utf8_lossy(s).to_lowercase())
        .collect();
    for arg in &args {
        match arg.as_str() {
            "default" => add(DEFAULT, &mut wanted),
            "all" | "everything" => add(ALL, &mut wanted),
            other => {
                if let Some(&n) = ALL.iter().find(|n| **n == other) {
                    add(&[n], &mut wanted);
                }
            }
        }
    }
    // Sections come out in their usual order, whatever order they were
    // asked in.
    let mut out = String::new();
    for name in ALL.iter().filter(|n| wanted.contains(n)) {
        section(&mut out, db, ks, name);
    }
    Frame::Verbatim(out.into_bytes())
}
