use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use nameokv_server::alloc::Counting;
use nameokv_server::config::{DEFAULT_SAVE, Fsync, parse_save_points, validate_file_name};
use nameokv_server::db::MAX_DATABASES;
use nameokv_server::evict::{self, Policy, parse_memory};
use nameokv_server::{Config, Db, VERSION, persist, serve};
use tokio::net::TcpListener;

/// Counts heap bytes for `maxmemory` and `INFO memory`.
#[global_allocator]
static ALLOC: Counting = Counting;

const USAGE: &str = "\
Usage: nameokv-server [options]

  --bind <addr>         address to listen on (default 127.0.0.1)
  --port <port>         TCP port (default 6379)
  --databases <n>       number of databases (default 16)
  --dir <path>          directory for the snapshot file (default .)
  --dbfilename <name>   snapshot file name (default dump.rdb)
  --save \"<s> <n> ...\"  snapshot after <s> seconds if at least <n> writes
                        (default \"3600 1 300 100 60 10000\"; \"\" disables)
  --appendonly yes|no   log every write to an append-only file (default no)
  --appendfsync <when>  always | everysec | no (default everysec)
  --appenddirname <d>   AOF directory inside --dir (default appendonlydir)
  --appendfilename <n>  AOF base file name (default appendonly.aof)
  --requirepass <pass>  password clients must send with AUTH (default none)
  --protected-mode yes|no  without a password, refuse non-loopback clients
                        (default yes)
  --maxclients <n>      most clients connected at once (default 10000)
  --timeout <secs>      close clients idle this long, 0 = never (default 0)
  --maxmemory <bytes>   memory limit, e.g. 100mb or 2gb (default 0 = none)
  --maxmemory-policy <p>  what to do at the limit: noeviction (default),
                        allkeys-lru, volatile-lru, allkeys-lfu, volatile-lfu,
                        allkeys-random, volatile-random, volatile-ttl
  --maxmemory-samples <n>  keys sampled per eviction (default 5)
  --busy-reply-threshold <ms>  script run time after which other clients
                        get BUSY and SCRIPT KILL works (default 5000)
  --version             print version
  --help                print this help";

fn parse_args() -> Result<Option<Config>, String> {
    let mut cfg = Config::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| args.next().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--bind" => cfg.bind = value("--bind")?,
            "--port" => {
                let v = value("--port")?;
                cfg.port = v.parse().map_err(|_| format!("invalid port: {v}"))?;
            }
            "--databases" => {
                let v = value("--databases")?;
                cfg.databases = match v.parse::<usize>() {
                    Ok(n) if (1..=MAX_DATABASES).contains(&n) => n,
                    _ => return Err(format!("--databases must be 1..={MAX_DATABASES}, not {v}")),
                };
            }
            "--dir" => cfg.dir = PathBuf::from(value("--dir")?),
            "--dbfilename" => cfg.dbfilename = value("--dbfilename")?,
            "--save" => cfg.save_points = parse_save_points(&value("--save")?)?,
            "--appendonly" => {
                cfg.appendonly = match value("--appendonly")?.to_ascii_lowercase().as_str() {
                    "yes" => true,
                    "no" => false,
                    other => return Err(format!("--appendonly must be yes or no, not {other}")),
                }
            }
            "--appendfsync" => cfg.appendfsync = Fsync::parse(&value("--appendfsync")?)?,
            "--appenddirname" => cfg.appenddirname = value("--appenddirname")?,
            "--appendfilename" => cfg.appendfilename = value("--appendfilename")?,
            "--requirepass" => {
                let v = value("--requirepass")?;
                cfg.requirepass = (!v.is_empty()).then_some(v);
            }
            "--protected-mode" => {
                cfg.protected_mode = match value("--protected-mode")?.to_ascii_lowercase().as_str()
                {
                    "yes" => true,
                    "no" => false,
                    other => {
                        return Err(format!("--protected-mode must be yes or no, not {other}"));
                    }
                }
            }
            "--maxclients" => {
                let v = value("--maxclients")?;
                cfg.maxclients = match v.parse::<usize>() {
                    Ok(n) if n >= 1 => n,
                    _ => return Err(format!("invalid --maxclients: {v}")),
                };
            }
            "--maxmemory" => cfg.maxmemory = parse_memory(&value("--maxmemory")?)?,
            "--maxmemory-policy" => {
                cfg.maxmemory_policy = Policy::parse(&value("--maxmemory-policy")?)?
            }
            "--maxmemory-samples" => {
                let v = value("--maxmemory-samples")?;
                cfg.maxmemory_samples = match v.parse::<usize>() {
                    Ok(n) if (1..=64).contains(&n) => n,
                    _ => return Err(format!("--maxmemory-samples must be 1..=64, not {v}")),
                };
            }
            "--busy-reply-threshold" | "--lua-time-limit" => {
                let v = value("--busy-reply-threshold")?;
                cfg.busy_reply_threshold = v
                    .parse()
                    .map_err(|_| format!("invalid --busy-reply-threshold: {v}"))?;
            }
            "--timeout" => {
                let v = value("--timeout")?;
                cfg.timeout = v.parse().map_err(|_| format!("invalid --timeout: {v}"))?;
            }
            "--version" | "-v" => {
                println!("nameokv-server {VERSION}");
                return Ok(None);
            }
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(None);
            }
            other => return Err(format!("unknown argument: {other}\n\n{USAGE}")),
        }
    }
    validate_file_name("--appenddirname", &cfg.appenddirname)?;
    validate_file_name("--appendfilename", &cfg.appendfilename)?;
    if !cfg.dir.is_dir() {
        return Err(format!("--dir {} is not a directory", cfg.dir.display()));
    }
    Ok(Some(cfg))
}

/// Resolves when the process is asked to stop (Ctrl-C or SIGTERM).
async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = ctrl_c => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = ctrl_c.await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cfg = match parse_args() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => return ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::from(2);
        }
    };

    let listener = match TcpListener::bind((cfg.bind.as_str(), cfg.port)).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("could not listen on {}:{}: {err}", cfg.bind, cfg.port);
            return ExitCode::FAILURE;
        }
    };
    let addr = format!("{}:{}", cfg.bind, cfg.port);
    let save = if cfg.save_points.is_empty() {
        "disabled".to_string()
    } else if cfg.save_string() == DEFAULT_SAVE {
        format!("{DEFAULT_SAVE} (default)")
    } else {
        cfg.save_string()
    };
    let rdb_path = cfg.rdb_path();
    evict::set_lfu(cfg.maxmemory_policy.is_lfu());
    let db = Db::with_config(cfg);

    // Refuse to start on data we can't read rather than silently starting
    // empty and overwriting it later.
    match persist::load_on_startup(&db) {
        Ok(report) => {
            for line in report.lines {
                eprintln!("{line}");
            }
        }
        Err(err) => {
            eprintln!("could not load data: {err}");
            return ExitCode::FAILURE;
        }
    }

    eprintln!("NameoKV {VERSION} by NameOcean, listening on {addr}");
    let cfg = &db.persistence().config;
    if cfg.requirepass.is_none() {
        if cfg.protected_mode {
            let local = listener.local_addr().is_ok_and(|a| a.ip().is_loopback());
            if !local {
                eprintln!(
                    "protected mode: no password is set, so only loopback clients are \
                     accepted (set --requirepass, or --protected-mode no on a trusted network)"
                );
            }
        } else {
            eprintln!(
                "WARNING: no password and protected mode off: anyone who can reach {addr} has full access"
            );
        }
    }
    eprintln!("snapshots: {} (save {save})", rdb_path.display());
    if let Some(aof) = db.persistence().aof() {
        eprintln!(
            "append only file: {} (appendfsync {})",
            db.persistence().config.aof_dir().display(),
            aof.fsync_policy().as_str()
        );
    }

    tokio::select! {
        result = serve(listener, db.clone()) => match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("server error: {err}");
                ExitCode::FAILURE
            }
        },
        () = shutdown_signal() => {
            let p = db.persistence();
            if let Err(err) = p.sync_aof() {
                eprintln!("could not flush the AOF: {err}");
            }
            if p.config.save_points.is_empty() {
                eprintln!("shutting down (snapshots disabled, nothing saved)");
                return ExitCode::SUCCESS;
            }
            eprintln!("shutting down, saving final snapshot...");
            // A runaway script would hold the keyspace forever. Its writes
            // aren't saved: in the AOF they sit in a transaction without EXEC,
            // which loading drops.
            let ks = loop {
                if let Some(ks) = db.try_lock() {
                    break ks;
                }
                if db.script_control().busy_for() > Duration::from_secs(1) {
                    eprintln!("a script is still running: exiting without a final snapshot");
                    // Not a return: dropping the runtime would wait for the
                    // thread running the script.
                    std::process::exit(1);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            match persist::save(&ks, p) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("final save failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
