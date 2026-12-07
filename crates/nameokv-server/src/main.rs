use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use nameokv_server::config::{DEFAULT_SAVE, parse_save_points};
use nameokv_server::{Config, Db, VERSION, persist, serve};
use tokio::net::TcpListener;

const USAGE: &str = "\
Usage: nameokv-server [options]

  --bind <addr>         address to listen on (default 127.0.0.1)
  --port <port>         TCP port (default 6379)
  --dir <path>          directory for the snapshot file (default .)
  --dbfilename <name>   snapshot file name (default dump.rdb)
  --save \"<s> <n> ...\"  snapshot after <s> seconds if at least <n> writes
                        (default \"3600 1 300 100 60 10000\"; \"\" disables)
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
            "--dir" => cfg.dir = PathBuf::from(value("--dir")?),
            "--dbfilename" => cfg.dbfilename = value("--dbfilename")?,
            "--save" => cfg.save_points = parse_save_points(&value("--save")?)?,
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
    let db = Db::with_config(cfg);

    // Refuse to start on a snapshot we can't read rather than silently
    // starting empty and overwriting it on the next save.
    let start = Instant::now();
    match persist::load_on_startup(&db) {
        Ok(None) => {}
        Ok(Some(stats)) => {
            eprintln!(
                "DB loaded from {} (RDB v{}): {} keys in {} ms",
                rdb_path.display(),
                stats.version,
                stats.keys,
                start.elapsed().as_millis()
            );
            if stats.expired > 0 {
                eprintln!("  skipped {} already-expired keys", stats.expired);
            }
            if stats.other_db > 0 {
                eprintln!(
                    "  WARNING: skipped {} keys from databases other than 0 (not supported yet)",
                    stats.other_db
                );
            }
        }
        Err(err) => {
            eprintln!("could not load snapshot: {err}");
            return ExitCode::FAILURE;
        }
    }

    eprintln!("NameoKV {VERSION} by NameOcean, listening on {addr}");
    eprintln!("snapshots: {} (save {save})", rdb_path.display());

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
            if p.config.save_points.is_empty() {
                eprintln!("shutting down (snapshots disabled, nothing saved)");
                return ExitCode::SUCCESS;
            }
            eprintln!("shutting down, saving final snapshot...");
            let store = db.lock();
            match persist::save(&store, p) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("final save failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
