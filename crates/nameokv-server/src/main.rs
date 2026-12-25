use std::io::{self, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use nameokv_server::alloc::Counting;
use nameokv_server::conffile::{self, Loaded};
use nameokv_server::config::{DEFAULT_SAVE, validate_file_name};
use nameokv_server::server::{connection_threads, remove_at_exit, remove_exit_files};
use nameokv_server::{Db, Listener, evict, long_version, persist, upgrade};
use tokio::net::{TcpListener, TcpSocket};

/// Counts heap bytes for `maxmemory` and `INFO memory`.
#[global_allocator]
static ALLOC: Counting = Counting;

const USAGE: &str = "\
Usage: nameokv-server [/path/to/nameokv.conf] [--<directive> <value> ...]
       nameokv-server - [--<directive> <value> ...]   (config from stdin)

The config file uses the reference server's syntax, one directive per line.
Every directive also works as a command-line option (--port 6380), applied
after the file. Supported directives:

  bind <addr> ...          addresses to listen on (default 127.0.0.1);
                           a leading - marks one that may be missing (-::1),
                           * and ::* mean every IPv4 / IPv6 address
  port <port>              TCP port (default 6379); 0 = no TCP, only unixsocket
  unixsocket <path>        also listen on this unix socket (default none)
  unixsocketperm <octal>   permissions of the socket file, e.g. 770
                           (default 0: as the umask leaves them)
  unixsocketgroup <group>  group (name or gid) of the socket file
                           (default none: the server's own group)
  databases <n>            number of databases (default 16)
  connection-threads <n>   threads serving clients (default 0: one per CPU)
  dir <path>               directory for data files (default .)
  dbfilename <name>        snapshot file name (default dump.rdb)
  save <secs> <changes>    snapshot after <secs> if at least <changes> writes;
                           repeatable (default 3600 1 300 100 60 10000),
                           save \"\" disables
  appendonly yes|no        log every write to an append-only file (default no)
  appendfsync <when>       always | everysec | no (default everysec)
  appenddirname <d>        AOF directory inside dir (default appendonlydir)
  appendfilename <n>       AOF base file name (default appendonly.aof)
  requirepass <pass>       password clients must send with AUTH (default none)
  protected-mode yes|no    without a password, refuse non-loopback clients
                           (default yes)
  maxclients <n>           most clients connected at once (default 10000)
  timeout <secs>           close clients idle this long, 0 = never (default 0)
  maxmemory <bytes>        memory limit, e.g. 100mb or 2gb (default 0 = none)
  maxmemory-policy <p>     noeviction (default), allkeys-lru, volatile-lru,
                           allkeys-lfu, volatile-lfu, allkeys-random,
                           volatile-random, volatile-ttl
  maxmemory-samples <n>    keys sampled per eviction (default 5)
  busy-reply-threshold <ms>  script run time after which other clients get
                           BUSY and SCRIPT KILL works (default 5000)
  hz <n>                   background task frequency (default 10)
  slowlog-log-slower-than <us>, slowlog-max-len <n>  (default 10000, 128)
  notify-keyspace-events <flags>  publish key changes, e.g. Ex (default off)
  tls-port <port>          TCP port for TLS connections (default 0 = none);
                           with port 0, only TLS
  tls-cert-file <path>, tls-key-file <path>
                           the server's certificate (chain) and key, PEM
  tls-auth-clients <how>   whether clients need a certificate: yes (default),
                           no, or optional
  tls-ca-cert-file <path>, tls-ca-cert-dir <path>
                           authorities that sign the clients' certificates
  tls-protocols <list>     \"TLSv1.2 TLSv1.3\" (default both)
  tls-ciphersuites <list>  TLS 1.3 cipher suites, : between them (default all)
  user <name> <rule> ...   an ACL user, e.g. user app on >secret ~app:* +@all
  aclfile <path>           keep the ACL users in this file instead
  acl-pubsub-default <d>   channels of new users: resetchannels (default) or
                           allchannels
  acllog-max-len <n>       entries kept by ACL LOG (default 128)
  pidfile <path>           write the process id here (default none)
  logfile <path>           log here instead of standard error
  include <path>           read another config file (a * matches several)

Other directives of the reference server are accepted and ignored; those
NameoKV can't honour (rename-command, replicaof, cluster-enabled yes,
daemonize yes, tls-key-file-pass) stop startup with an error.

  --version                print version
  --help                   print this help";

/// Reads the config file and command line. `Ok(None)`: nothing to run
/// (`--version`, `--help`).
fn parse_args() -> Result<Option<Loaded>, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("--version" | "-v") => {
            // A closed pipe (`| head`) isn't worth a panic.
            let _ = writeln!(io::stdout(), "nameokv-server {}", long_version());
            return Ok(None);
        }
        Some("--help" | "-h") => {
            let _ = writeln!(io::stdout(), "{USAGE}");
            return Ok(None);
        }
        _ => {}
    }
    let (file, rest) = match args.split_first() {
        Some((first, rest)) if !first.starts_with("--") => (Some(Path::new(first)), rest),
        _ => (None, &args[..]),
    };
    let loaded = conffile::load(file, &conffile::cli_directives(rest)?)?;
    let cfg = &loaded.config;
    validate_file_name("appenddirname", &cfg.appenddirname)?;
    validate_file_name("appendfilename", &cfg.appendfilename)?;
    if !cfg.dir.is_dir() {
        return Err(format!("dir {} is not a directory", cfg.dir.display()));
    }
    Ok(Some(loaded))
}

fn show_addr(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// The listening sockets an upgrade passed on (none on a normal start).
#[cfg(unix)]
type Inherited = Option<upgrade::Inherited>;
#[cfg(not(unix))]
type Inherited = Option<std::convert::Infallible>;

/// The inherited listener bound to `host`:`port`, if there is one.
#[cfg(unix)]
fn inherited_tcp(inherited: &mut Inherited, host: &str, port: u16) -> Option<TcpListener> {
    use std::net::ToSocketAddrs;
    let inherited = inherited.as_mut()?;
    let addrs: Vec<SocketAddr> = match host.parse::<IpAddr>() {
        Ok(ip) => vec![SocketAddr::new(ip, port)],
        Err(_) => (host, port).to_socket_addrs().ok()?.collect(),
    };
    let l = inherited.take_tcp(&addrs)?;
    l.set_nonblocking(true).ok()?;
    TcpListener::from_std(l).ok()
}

#[cfg(not(unix))]
fn inherited_tcp(_: &mut Inherited, _: &str, _: u16) -> Option<TcpListener> {
    None
}

/// Binds one address. IPv6 sockets are IPv6-only, so `bind * ::*` can
/// listen on both families on the same port.
async fn bind_one(host: &str, port: u16, inherited: &mut Inherited) -> io::Result<TcpListener> {
    if let Some(l) = inherited_tcp(inherited, host, port) {
        return Ok(l);
    }
    let ip: IpAddr = match host.parse() {
        Ok(ip) => ip,
        // A host name: let the resolver pick.
        Err(_) => return TcpListener::bind((host, port)).await,
    };
    let sock = if ip.is_ipv6() {
        let sock = TcpSocket::new_v6()?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let on: libc::c_int = 1;
            // SAFETY: a valid socket and a correctly sized int option.
            let rc = unsafe {
                libc::setsockopt(
                    sock.as_raw_fd(),
                    libc::IPPROTO_IPV6,
                    libc::IPV6_V6ONLY,
                    (&on as *const libc::c_int).cast(),
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        sock
    } else {
        TcpSocket::new_v4()?
    };
    sock.set_reuseaddr(true)?;
    sock.bind(SocketAddr::new(ip, port))?;
    sock.listen(511)
}

/// Listens on every `bind` address. A leading `-` marks one that may be
/// unavailable (`-::1` on a host without IPv6); `*` and `::*` are every
/// IPv4 and IPv6 address.
async fn listen(
    bind: &str,
    port: u16,
    inherited: &mut Inherited,
) -> Result<Vec<(String, TcpListener)>, String> {
    let mut out = Vec::new();
    for spec in bind.split_whitespace() {
        let (optional, addr) = match spec.strip_prefix('-') {
            Some(a) => (true, a),
            None => (false, spec),
        };
        let host = match addr {
            "*" => "0.0.0.0",
            "::*" => "::",
            a => a,
        };
        match bind_one(host, port, inherited).await {
            Ok(l) => {
                let shown = l
                    .local_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_else(|_| show_addr(host, port));
                out.push((shown, l));
            }
            Err(err) if optional => {
                eprintln!("not listening on {}: {err}", show_addr(host, port));
            }
            Err(err) => {
                return Err(format!(
                    "could not listen on {}: {err}",
                    show_addr(host, port)
                ));
            }
        }
    }
    if out.is_empty() {
        return Err(format!("no address to listen on (bind {bind})"));
    }
    Ok(out)
}

/// Listens on the unix socket (the one an upgrade passed on, if it is at
/// the same path).
#[cfg(unix)]
fn listen_unix(
    path: &Path,
    perm: u32,
    group: Option<&str>,
    inherited: &mut Inherited,
) -> Result<Listener, String> {
    if let Some(l) = inherited.as_mut().and_then(|i| i.take_unix(path)) {
        return l
            .set_nonblocking(true)
            .and_then(|()| tokio::net::UnixListener::from_std(l))
            .map(Listener::Unix)
            .map_err(|err| format!("could not use the unix socket {}: {err}", path.display()));
    }
    nameokv_server::server::bind_unix(path, perm, group)
        .map(Listener::Unix)
        .map_err(|err| format!("could not listen on unix socket {}: {err}", path.display()))
}

#[cfg(not(unix))]
fn listen_unix(_: &Path, _: u32, _: Option<&str>, _: &mut Inherited) -> Result<Listener, String> {
    Err("unixsocket is only supported on unix".into())
}

/// Sends standard error (where every log line goes) to `logfile`.
#[cfg(unix)]
fn redirect_log(path: &Path) -> Result<(), String> {
    use std::os::fd::AsRawFd;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("Can't open the log file {}: {e}", path.display()))?;
    // SAFETY: both descriptors are open; dup2 replaces fd 2 atomically.
    if unsafe { libc::dup2(file.as_raw_fd(), 2) } < 0 {
        return Err(format!(
            "Can't log to {}: {}",
            path.display(),
            io::Error::last_os_error()
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn redirect_log(_: &Path) -> Result<(), String> {
    Err("logfile is only supported on unix".into())
}

/// Removes the pid file and the unix socket when `main` returns.
struct ExitFiles;

impl Drop for ExitFiles {
    fn drop(&mut self) {
        remove_exit_files();
    }
}

/// Writes the process id to `pidfile`.
fn write_pidfile(path: &Path) {
    match std::fs::write(path, format!("{}\n", std::process::id())) {
        Ok(()) => remove_at_exit(path),
        Err(err) => eprintln!("could not write the pid file {}: {err}", path.display()),
    }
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

/// Starts a graceful upgrade on each `SIGUSR2` (`systemctl reload`).
#[cfg(unix)]
fn spawn_upgrade_on_signal(db: Db) {
    use tokio::signal::unix::{SignalKind, signal};
    let Ok(mut usr2) = signal(SignalKind::user_defined2()) else {
        eprintln!("upgrade: can't listen for SIGUSR2; upgrades in place are off");
        return;
    };
    tokio::spawn(async move {
        while usr2.recv().await.is_some() {
            let db = db.clone();
            // Blocking work (spawning, the control socket, the snapshot).
            let spawned = std::thread::Builder::new()
                .name("nameokv-upgrade".into())
                .spawn(move || {
                    if let Err(why) = upgrade::run(&db) {
                        eprintln!("upgrade: given up, serving on: {why}");
                    }
                });
            if let Err(err) = spawned {
                eprintln!("upgrade: could not start: {err}");
            }
        }
    });
}

#[cfg(unix)]
fn parent_pid() -> u32 {
    // SAFETY: getppid can't fail.
    unsafe { libc::getppid() as u32 }
}

#[cfg(not(unix))]
fn parent_pid() -> u32 {
    0
}

#[tokio::main]
async fn main() -> ExitCode {
    let Loaded {
        config: cfg,
        ignored,
    } = match parse_args() {
        Ok(Some(loaded)) => loaded,
        Ok(None) => return ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::from(2);
        }
    };
    if let Some(path) = &cfg.logfile {
        if let Err(msg) = redirect_log(path) {
            eprintln!("{msg}");
            return ExitCode::FAILURE;
        }
    }
    if let Some(path) = &cfg.config_file {
        eprintln!("config file: {}", path.display());
    }
    if !ignored.is_empty() {
        eprintln!(
            "config: ignoring directives NameoKV has no use for: {}",
            ignored.join(", ")
        );
    }

    let _exit_files = ExitFiles;
    // Started by an upgrade: the old process's sockets and data.
    #[cfg(unix)]
    let mut inherited: Inherited = upgrade::inherited();
    #[cfg(not(unix))]
    let mut inherited: Inherited = None;
    if inherited.is_some() {
        eprintln!("upgrade: taking over from process {}", parent_pid());
    }
    // As in the reference server, port 0 listens on no TCP port.
    let tcp = if cfg.port == 0 {
        Vec::new()
    } else {
        match listen(&cfg.bind, cfg.port, &mut inherited).await {
            Ok(listeners) => listeners,
            Err(msg) => {
                eprintln!("{msg}");
                return ExitCode::FAILURE;
            }
        }
    };
    // Read before anything else starts: a wrong certificate path stops it.
    let mut tls_config = None;
    let tls = if cfg.tls_port == 0 {
        Vec::new()
    } else {
        match cfg.tls.build() {
            Ok(config) => tls_config = Some(config),
            Err(msg) => {
                eprintln!("could not set up TLS: {msg}");
                return ExitCode::FAILURE;
            }
        }
        match listen(&cfg.bind, cfg.tls_port, &mut inherited).await {
            Ok(listeners) => listeners,
            Err(msg) => {
                eprintln!("{msg}");
                return ExitCode::FAILURE;
            }
        }
    };
    let loopback_only = tcp
        .iter()
        .chain(&tls)
        .all(|(_, l)| l.local_addr().is_ok_and(|a| a.ip().is_loopback()));
    let mut shown: Vec<String> = tcp.iter().map(|(shown, _)| shown.clone()).collect();
    let mut listeners: Vec<Listener> = tcp.into_iter().map(|(_, l)| Listener::Tcp(l)).collect();
    for (at, l) in tls {
        shown.push(format!("{at} (TLS)"));
        listeners.push(Listener::Tls(l));
    }
    if let Some(path) = &cfg.unixsocket {
        match listen_unix(
            path,
            cfg.unixsocketperm,
            cfg.unixsocketgroup.as_deref(),
            &mut inherited,
        ) {
            Ok(l) => {
                // In an upgrade, the old process serves on it until this
                // one has the data: not removed if this one fails first.
                if inherited.is_none() {
                    remove_at_exit(path);
                }
                shown.push(path.display().to_string());
                listeners.push(l);
            }
            Err(msg) => {
                eprintln!("{msg}");
                return ExitCode::FAILURE;
            }
        }
    }
    if listeners.is_empty() {
        eprintln!(
            "Configured to not listen anywhere (port 0, no tls-port and no unixsocket), exiting."
        );
        return ExitCode::FAILURE;
    }
    #[cfg(unix)]
    if let Some(i) = &mut inherited {
        // The config no longer listens there.
        for fd in i.listeners.drain(..) {
            eprintln!("upgrade: no longer listening on inherited socket {fd:?}");
        }
    }
    #[cfg(unix)]
    upgrade::set_launch(listeners.iter().map(Listener::raw_fd).collect());
    let addr = shown.join(", ");
    let save = if cfg.save_points.is_empty() {
        "disabled".to_string()
    } else if cfg.save_string() == DEFAULT_SAVE {
        format!("{DEFAULT_SAVE} (default)")
    } else {
        cfg.save_string()
    };
    let rdb_path = cfg.rdb_path();
    evict::set_lfu(cfg.maxmemory_policy.is_lfu());
    nameokv_server::limits::set(cfg.encodings);
    let threads = connection_threads(cfg.connection_threads);
    let unixsocket = cfg.unixsocket.clone();
    let db = Db::with_config(cfg);
    if let Some(config) = tls_config {
        db.persistence().live.tls().install(config);
    }

    // Refuse to start on data we can't read rather than silently starting
    // empty and overwriting it later.
    #[cfg(unix)]
    let loaded = match &mut inherited {
        Some(i) => i.load(&db),
        None => persist::load_on_startup(&db),
    };
    #[cfg(not(unix))]
    let loaded = persist::load_on_startup(&db);
    match loaded {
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
    if let (true, Some(path)) = (inherited.is_some(), &unixsocket) {
        remove_at_exit(path);
    }

    eprintln!(
        "NameoKV {} by NameOcean, listening on {addr}",
        long_version()
    );
    // Calibrates the command timer now, not on the first command.
    nameokv_server::clock::mono_ns();
    eprintln!("serving clients on {threads} threads");
    let cfg = &db.persistence().config;
    if let Some(path) = &cfg.pidfile {
        write_pidfile(path);
    }
    let live = &db.persistence().live;
    for user in live.acl().all() {
        if !user.rules().enabled {
            eprintln!(
                "ACL: user '{}' is off and can't log in",
                String::from_utf8_lossy(&user.name)
            );
        }
    }
    if !live.has_password() {
        if cfg.protected_mode {
            if !loopback_only {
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

    // Connections an upgrade hands over, and systemd told who serves.
    let incoming = match inherited {
        #[cfg(unix)]
        Some(i) => {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            i.receive_connections(tx);
            Some(rx)
        }
        _ => {
            #[cfg(unix)]
            upgrade::notify("READY=1");
            None
        }
    };
    #[cfg(unix)]
    spawn_upgrade_on_signal(db.clone());

    tokio::select! {
        result = nameokv_server::server::serve_all_with(listeners, db.clone(), threads, incoming) => match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("server error: {err}");
                ExitCode::FAILURE
            }
        },
        () = shutdown_signal() => {
            if db.hub().upgrade.abandon() {
                // A new process has the data and is the server now.
                eprintln!("upgrade: stopping while handing over; the new process saves");
                std::process::exit(0);
            }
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
                    remove_exit_files();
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
