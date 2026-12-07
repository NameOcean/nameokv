use std::process::ExitCode;

use nameokv_server::{Db, VERSION, serve};
use tokio::net::TcpListener;

struct Config {
    bind: String,
    port: u16,
}

const USAGE: &str = "\
Usage: nameokv-server [--bind <addr>] [--port <port>]

  --bind <addr>   address to listen on (default 127.0.0.1)
  --port <port>   TCP port (default 6379)
  --version       print version
  --help          print this help";

fn parse_args() -> Result<Option<Config>, String> {
    let mut cfg = Config {
        bind: "127.0.0.1".into(),
        port: 6379,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bind" => cfg.bind = args.next().ok_or("--bind needs a value")?,
            "--port" => {
                let value = args.next().ok_or("--port needs a value")?;
                cfg.port = value
                    .parse()
                    .map_err(|_| format!("invalid port: {value}"))?;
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
    Ok(Some(cfg))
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
    eprintln!(
        "NameoKV {VERSION} by NameOcean, listening on {}:{}",
        cfg.bind, cfg.port
    );

    match serve(listener, Db::new()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("server error: {err}");
            ExitCode::FAILURE
        }
    }
}
