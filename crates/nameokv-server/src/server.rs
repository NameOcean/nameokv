use std::io;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nameokv_protocol::{Frame, parse_command_into};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Notify;

use crate::block::Wait;
use crate::cmd::{self, Outcome};
use crate::config::{Fsync, Live};
use crate::db::Db;
use crate::persist;
use crate::pubsub::{Client, Inbox, Push, QUEUE_LIMIT_BYTES};

const READ_CHUNK: usize = 16 * 1024;

/// A connection's buffers keep at most this much room once they are empty.
/// A large request or reply grows them for the time it takes; keeping
/// that room would hold, for every connection that ever read one big
/// value, as much memory as the value, counted against `maxmemory`.
const IDLE_BUFFER_MAX: usize = 64 * 1024;

/// Gives back the room a large request or reply left in an empty buffer
/// (one still holding part of a request keeps it, or a big request
/// arriving in pieces would be copied over and over).
fn release_room(buf: &mut Vec<u8>) {
    if buf.len() < READ_CHUNK && buf.capacity() > IDLE_BUFFER_MAX {
        buf.shrink_to(READ_CHUNK);
    }
}

/// Where clients connect: a TCP address, for plain connections or for
/// TLS, or the unix socket.
pub enum Listener {
    Tcp(TcpListener),
    Tls(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener),
}

impl Listener {
    /// The socket's descriptor (to pass on in an upgrade).
    #[cfg(unix)]
    pub fn raw_fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        match self {
            Listener::Tcp(l) | Listener::Tls(l) => l.as_raw_fd(),
            Listener::Unix(l) => l.as_raw_fd(),
        }
    }
}

/// Accepts connections forever, serving each on its own task.
/// Connections run on the current runtime (as embedded and in tests).
pub async fn serve(listener: TcpListener, db: Db) -> io::Result<()> {
    serve_all(vec![Listener::Tcp(listener)], db, 0).await
}

/// [`serve`] on several listeners at once (one per `bind` address, and
/// the unix socket), with connections spread over `threads` threads of
/// their own (see [`connection_threads`]; 0: on the current runtime).
pub async fn serve_all(listeners: Vec<Listener>, db: Db, threads: usize) -> io::Result<()> {
    serve_all_with(listeners, db, threads, None).await
}

/// [`serve_all`], also serving the connections that arrive on `incoming`
/// (those a process being upgraded hands over, see `upgrade`).
pub async fn serve_all_with(
    listeners: Vec<Listener>,
    db: Db,
    threads: usize,
    incoming: Option<tokio::sync::mpsc::UnboundedReceiver<crate::upgrade::Transfer>>,
) -> io::Result<()> {
    spawn_expiry_sweeper(db.clone());
    spawn_autosaver(db.clone());
    spawn_stats_sampler(db.clone());
    let workers = Arc::new(Workers::start(threads));
    let mut loops = tokio::task::JoinSet::new();
    for listener in listeners {
        let (db, workers) = (db.clone(), Arc::clone(&workers));
        match listener {
            Listener::Tcp(l) => loops.spawn(accept_loop(l, db, workers, false)),
            Listener::Tls(l) => loops.spawn(accept_loop(l, db, workers, true)),
            #[cfg(unix)]
            Listener::Unix(l) => loops.spawn(accept_unix_loop(l, db, workers)),
        };
    }
    #[cfg(unix)]
    if let Some(mut incoming) = incoming {
        let (db, workers) = (db.clone(), Arc::clone(&workers));
        loops.spawn(async move {
            while let Some(t) = incoming.recv().await {
                let unix = t.session.unix;
                let conn = match crate::upgrade::into_stream(t.fd, unix) {
                    Ok(crate::upgrade::StreamFd::Tcp(s)) => match s.peer_addr() {
                        Ok(peer) => StdConn::Tcp(s, peer),
                        Err(e) => {
                            eprintln!("upgrade: a handed-over connection is gone: {e}");
                            continue;
                        }
                    },
                    Ok(crate::upgrade::StreamFd::Unix(s)) => {
                        let path = s
                            .local_addr()
                            .ok()
                            .and_then(|a| a.as_pathname().map(|p| format!("{}:0", p.display())))
                            .unwrap_or_default();
                        StdConn::Unix(s, path.into())
                    }
                    Err(e) => {
                        eprintln!("upgrade: could not take a handed-over connection: {e}");
                        continue;
                    }
                };
                workers.serve_std(conn, db.clone(), Some(t.session));
            }
        });
    }
    #[cfg(not(unix))]
    drop(incoming);
    while loops.join_next().await.is_some() {}
    Ok(())
}

/// Files the server made that go away when it exits (the pid file, the
/// unix socket), however it exits: a signal, `SHUTDOWN`, or a failure.
static EXIT_FILES: std::sync::Mutex<Vec<std::path::PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Has `path` removed at exit (see [`remove_exit_files`]).
pub fn remove_at_exit(path: &std::path::Path) {
    EXIT_FILES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push(path.to_path_buf());
}

/// Removes the files given to [`remove_at_exit`]. Called right before
/// the process exits.
pub fn remove_exit_files() {
    let files = std::mem::take(&mut *EXIT_FILES.lock().unwrap_or_else(|p| p.into_inner()));
    for path in files {
        let _ = std::fs::remove_file(path);
    }
}

/// Binds the unix socket at `path`: a stale socket file left by a server
/// that is gone is removed first (one that still answers is not), and
/// `perm` (0: leave them to the umask) sets the file's permissions and
/// `group` (a group name, or a number) its group.
#[cfg(unix)]
pub fn bind_unix(
    path: &std::path::Path,
    perm: u32,
    group: Option<&str>,
) -> io::Result<UnixListener> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "the file exists and is not a socket",
            ));
        }
        if std::os::unix::net::UnixStream::connect(path).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "another server is listening on it",
            ));
        }
        std::fs::remove_file(path)?;
    }
    // The group is looked up first, so a wrong name leaves no file behind.
    let gid = group.map(group_id).transpose()?;
    let listener = UnixListener::bind(path)?;
    let owned = || -> io::Result<()> {
        if perm != 0 {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(perm))?;
        }
        if let Some(gid) = gid {
            std::os::unix::fs::chown(path, None, Some(gid))?;
        }
        Ok(())
    };
    if let Err(err) = owned() {
        let _ = std::fs::remove_file(path);
        return Err(err);
    }
    Ok(listener)
}

/// The id of the group named `name`, or `name` itself when it is a number
/// and no group has that name.
#[cfg(unix)]
pub fn group_id(name: &str) -> io::Result<u32> {
    let not_found = || {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("unixsocketgroup: no group named '{name}'"),
        )
    };
    let cname = std::ffi::CString::new(name).map_err(|_| not_found())?;
    let mut buf = vec![0 as libc::c_char; 1024];
    loop {
        // SAFETY: `group` and `buf` outlive the call, `buf.len()` is its
        // size, and `found` is only read after the call returns.
        let mut group: libc::group = unsafe { std::mem::zeroed() };
        let mut found: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrnam_r(
                cname.as_ptr(),
                &mut group,
                buf.as_mut_ptr(),
                buf.len(),
                &mut found,
            )
        };
        if rc == libc::ERANGE && buf.len() < 1 << 20 {
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if rc == 0 && !found.is_null() {
            return Ok(group.gr_gid);
        }
        return name.parse().map_err(|_| not_found());
    }
}

/// The number of connection threads for the `connection-threads`
/// setting: `configured`, or for 0 one per CPU the process may run on
/// (its affinity mask, so `taskset` limits it).
pub fn connection_threads(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    match allowed_cpus().len() {
        0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
        n => n,
    }
}

/// Thread-per-core serving: one single-threaded runtime per thread, each
/// connection handed to one of them round-robin and staying there (no
/// work stealing, no moving between threads). Empty: connections are
/// spawned on the current runtime.
struct Workers {
    handles: Vec<tokio::runtime::Handle>,
    next: std::sync::atomic::AtomicUsize,
}

impl Workers {
    fn start(n: usize) -> Workers {
        let cpus = allowed_cpus();
        let handles = (0..n)
            .map(|i| {
                let (tx, rx) = std::sync::mpsc::channel();
                let cpu = (!cpus.is_empty()).then(|| cpus[i % cpus.len()]);
                std::thread::Builder::new()
                    .name(format!("nameokv-io-{i}"))
                    .spawn(move || {
                        if let Some(cpu) = cpu {
                            pin_to(cpu);
                        }
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("connection runtime");
                        let _ = tx.send(rt.handle().clone());
                        rt.block_on(std::future::pending::<()>());
                    })
                    .expect("connection thread");
                rx.recv().expect("connection runtime handle")
            })
            .collect();
        Workers {
            handles,
            next: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Serves `conn` on the next thread, or on this runtime if there are
    /// no connection threads.
    fn serve(&self, conn: Conn, db: Db) {
        if self.handles.is_empty() {
            tokio::spawn(async move {
                let _ = handle_connection(conn, db, None).await;
            });
            return;
        }
        // Moved to the other runtime's reactor through the std socket.
        let Ok(conn) = conn.into_std() else {
            return;
        };
        self.serve_std(conn, db, None);
    }

    /// [`Workers::serve`] for a socket not registered with a runtime yet,
    /// going on from `session` if it was handed over by an upgrade.
    fn serve_std(&self, conn: StdConn, db: Db, session: Option<crate::upgrade::Session>) {
        let run = async move {
            match conn.into_tokio() {
                Ok(conn) => {
                    let _ = handle_connection(conn, db, session).await;
                }
                Err(e) => eprintln!("upgrade: could not serve a handed-over connection: {e}"),
            }
        };
        if self.handles.is_empty() {
            tokio::spawn(run);
            return;
        }
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.handles.len();
        self.handles[i].spawn(run);
    }
}

/// An accepted connection.
enum Conn {
    Tcp(TcpStream, std::net::SocketAddr),
    /// The handshake is still to come.
    Tls(TcpStream, std::net::SocketAddr),
    /// With the socket's path as `CLIENT LIST` shows it.
    #[cfg(unix)]
    Unix(UnixStream, Arc<str>),
}

/// A [`Conn`] between runtimes.
enum StdConn {
    Tcp(std::net::TcpStream, std::net::SocketAddr),
    Tls(std::net::TcpStream, std::net::SocketAddr),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream, Arc<str>),
}

impl Conn {
    fn into_std(self) -> io::Result<StdConn> {
        Ok(match self {
            Conn::Tcp(s, peer) => StdConn::Tcp(s.into_std()?, peer),
            Conn::Tls(s, peer) => StdConn::Tls(s.into_std()?, peer),
            #[cfg(unix)]
            Conn::Unix(s, path) => StdConn::Unix(s.into_std()?, path),
        })
    }
}

impl StdConn {
    /// Registers the socket with the current runtime.
    fn into_tokio(self) -> io::Result<Conn> {
        Ok(match self {
            StdConn::Tcp(s, peer) => Conn::Tcp(TcpStream::from_std(s)?, peer),
            StdConn::Tls(s, peer) => Conn::Tls(TcpStream::from_std(s)?, peer),
            #[cfg(unix)]
            StdConn::Unix(s, path) => Conn::Unix(UnixStream::from_std(s)?, path),
        })
    }
}

/// The CPUs this process may run on (its affinity mask, which `taskset`
/// sets), in order; empty where that can't be read.
#[cfg(target_os = "linux")]
fn allowed_cpus() -> Vec<usize> {
    // SAFETY: `set` is a plain bitmask the call fills in.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
            return Vec::new();
        }
        (0..libc::CPU_SETSIZE as usize)
            .filter(|&c| libc::CPU_ISSET(c, &set))
            .collect()
    }
}

#[cfg(not(target_os = "linux"))]
fn allowed_cpus() -> Vec<usize> {
    Vec::new()
}

/// Keeps the calling thread on `cpu`, so two connection threads never
/// share a core while another sits idle (nothing would move their
/// connections). Best effort.
#[cfg(target_os = "linux")]
fn pin_to(cpu: usize) {
    // SAFETY: as in `allowed_cpus`; 0 is the calling thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_to(_cpu: usize) {}

/// Waits until connections may be accepted (an upgrade stops that while
/// it hands over: they wait in the listen queue for the new process).
async fn may_accept(accepting: &mut tokio::sync::watch::Receiver<bool>) {
    while !*accepting.borrow_and_update() {
        if accepting.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn accept_loop(listener: TcpListener, db: Db, workers: Arc<Workers>, tls: bool) {
    let mut accepting = db.hub().upgrade.accepting();
    loop {
        may_accept(&mut accepting).await;
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = accepting.changed() => continue,
        };
        let (socket, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(err) => {
                // Usually out of file descriptors: back off and keep
                // serving the clients already connected.
                eprintln!("accept failed: {err}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = socket.set_nodelay(true);
        let conn = if tls {
            Conn::Tls(socket, peer)
        } else {
            Conn::Tcp(socket, peer)
        };
        workers.serve(conn, db.clone());
    }
}

#[cfg(unix)]
async fn accept_unix_loop(listener: UnixListener, db: Db, workers: Arc<Workers>) {
    // As the reference server shows it: the configured path, port 0.
    let path: Arc<str> = listener
        .local_addr()
        .ok()
        .and_then(|a| a.as_pathname().map(|p| format!("{}:0", p.display())))
        .unwrap_or_default()
        .into();
    let mut accepting = db.hub().upgrade.accepting();
    loop {
        may_accept(&mut accepting).await;
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = accepting.changed() => continue,
        };
        let socket = match accepted {
            Ok((socket, _)) => socket,
            Err(err) => {
                eprintln!("accept failed: {err}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        workers.serve(Conn::Unix(socket, Arc::clone(&path)), db.clone());
    }
}

/// Samples the counters behind `INFO`'s `instantaneous_*` figures.
fn spawn_stats_sampler(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            db.stats().sample();
        }
    });
}

/// Periodically drops expired keys that nobody reads (reads expire lazily).
/// Not while clients are paused: keys must not change then.
fn spawn_expiry_sweeper(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            if db.hub().clients.paused().is_some() {
                continue;
            }
            if let Some(mut ks) = db.try_lock() {
                let _events = db.notify_scope(0);
                ks.sweep_expired(200);
            }
        }
    });
}

/// Starts a background snapshot whenever a `save` rule's thresholds are met.
fn spawn_autosaver(db: Db) {
    tokio::spawn(async move {
        // After a failed save, wait before trying again instead of retrying
        // every tick.
        const RETRY_DELAY: Duration = Duration::from_secs(5);
        let mut last_attempt: Option<Instant> = None;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let p = db.persistence();
            if let Some(aof) = p.aof() {
                if !aof.rewrite_in_progress.load(Ordering::Acquire) && aof.should_auto_rewrite() {
                    let Some(ks) = db.try_lock() else { continue };
                    let (base, incr) = aof.sizes();
                    eprintln!(
                        "Starting automatic AOF rewrite (incr {} MB, base {} MB)",
                        incr >> 20,
                        base >> 20
                    );
                    if let Err(msg) = aof.start_rewrite(&ks) {
                        eprintln!("Could not start AOF rewrite: {msg}");
                    }
                }
            }
            if p.live.save_points().is_empty() || db.hub().upgrade.is_active() {
                continue;
            }
            let failed_recently = !p.last_bgsave_ok.load(Ordering::Relaxed)
                && last_attempt.is_some_and(|t| t.elapsed() < RETRY_DELAY);
            if failed_recently
                || p.bgsave_in_progress.load(Ordering::Acquire)
                || !p.should_autosave()
            {
                continue;
            }
            let Some(store) = db.try_lock() else { continue };
            eprintln!("{} changes since last save. Saving...", p.dirty());
            last_attempt = Some(Instant::now());
            if let Err(msg) = persist::bgsave(&store, p) {
                eprintln!("Could not start background save: {msg}");
            }
        }
    });
}

/// What woke a connection up.
enum Event {
    Read(io::Result<usize>),
    Message(Push),
    /// This connection's subscriber queue overflowed.
    Killed,
}

/// How long a client may take for the TLS handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a TLS connection's last bytes may take to go out.
const TLS_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type TlsStream = tokio_rustls::server::TlsStream<TcpStream>;

/// The server's side of the TLS handshake. `None`: it failed, took too
/// long, or an upgrade began (the client connects again, to the new
/// process).
async fn handshake(socket: TcpStream, peer: std::net::SocketAddr, db: &Db) -> Option<TlsStream> {
    let config = db.persistence().live.tls().config()?;
    let mut accepting = db.hub().upgrade.accepting();
    let upgrading = async {
        while *accepting.borrow_and_update() {
            if accepting.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    };
    let accept = tokio_rustls::TlsAcceptor::from(config).accept(socket);
    let why = tokio::select! {
        done = tokio::time::timeout(HANDSHAKE_TIMEOUT, accept) => match done {
            Ok(Ok(stream)) => return Some(stream),
            Ok(Err(e)) => e.to_string(),
            Err(_) => "the handshake took too long".into(),
        },
        () = upgrading => return None,
    };
    log_failed_handshake(peer, &why);
    None
}

/// One line a second at most: anyone who reaches the port can cause them.
fn log_failed_handshake(peer: std::net::SocketAddr, why: &str) {
    static LAST: std::sync::Mutex<Option<(Instant, u64)>> = std::sync::Mutex::new(None);
    let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
    let left_out = match last.as_mut() {
        Some((at, left_out)) if at.elapsed() < Duration::from_secs(1) => {
            *left_out += 1;
            return;
        }
        Some((_, left_out)) => *left_out,
        None => 0,
    };
    *last = Some((Instant::now(), 0));
    drop(last);
    let more = match left_out {
        0 => String::new(),
        n => format!(" ({n} more like it not logged)"),
    };
    eprintln!(
        "TLS connection from {} failed: {why}{more}",
        show_addr(&peer)
    );
}

/// Tells the client the connection ends here (without it, TLS clients
/// report a truncated stream), after what is still to be sent.
async fn close_tls(mut stream: TlsStream) {
    let _ = tokio::time::timeout(TLS_CLOSE_TIMEOUT, stream.shutdown()).await;
}

/// Writes `buf`, giving up if the connection is killed meanwhile (a peer
/// that stops reading would otherwise block the write forever). A call to
/// hand the connection over (upgrade) lets the write finish.
async fn write_unless_killed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    buf: &[u8],
    kill: &Notify,
    info: &crate::clients::ClientInfo,
) -> io::Result<bool> {
    let mut written = 0;
    while written < buf.len() {
        tokio::select! {
            n = writer.write(&buf[written..]) => match n? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                n => written += n,
            },
            () = kill.notified() => {
                if info.is_killed() || !info.is_handing_over() {
                    return Ok(false);
                }
                writer.write_all(&buf[written..]).await?;
                written = buf.len();
            }
        }
    }
    // TLS may still hold encrypted bytes; the other sockets hold none.
    tokio::select! {
        biased;
        flushed = writer.flush() => flushed?,
        () = kill.notified() => {
            if info.is_killed() || !info.is_handing_over() {
                return Ok(false);
            }
            writer.flush().await?;
        }
    }
    Ok(true)
}

fn log_slow_subscriber(id: u64) {
    eprintln!(
        "closing subscriber {id}: more than {} MB of undelivered messages",
        QUEUE_LIMIT_BYTES / (1024 * 1024)
    );
}

/// Upper bound on pushed messages batched into one socket write.
const PUSH_BATCH_BYTES: usize = 64 * 1024;

/// Why a new connection must be turned away, if it must. `peer` is `None`
/// for a unix socket client, which is local like a loopback one.
pub fn refusal(live: &Live, peer: Option<IpAddr>, connected: usize) -> Option<&'static str> {
    let local = peer.is_none_or(|ip| ip.to_canonical().is_loopback());
    if live.protected_mode() && !live.has_password() && !local {
        return Some(DENIED);
    }
    if connected > live.maxclients() {
        return Some("-ERR max number of clients reached\r\n");
    }
    None
}

const DENIED: &str = "-DENIED NameoKV is running in protected mode because protected mode is \
    enabled and no password is set for the default user. In this mode connections are only \
    accepted from the loopback interface. To accept other clients, either set a password \
    (--requirepass), or, only if the server can't be reached from untrusted networks, restart \
    it with --protected-mode no.\r\n";

/// Counts a connection for as long as it lives.
struct Connected(Arc<crate::pubsub::Hub>);

impl Drop for Connected {
    fn drop(&mut self) {
        self.0.connected.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn handle_connection(
    conn: Conn,
    db: Db,
    session: Option<crate::upgrade::Session>,
) -> io::Result<()> {
    let hub = Arc::clone(db.hub());
    let connected = hub.connected.fetch_add(1, Ordering::Relaxed) + 1;
    let _slot = Connected(Arc::clone(&hub));
    let live = &db.persistence().live;
    let stats = db.stats();
    stats.connections_received.fetch_add(1, Ordering::Relaxed);
    let peer_ip = match &conn {
        Conn::Tcp(_, peer) | Conn::Tls(_, peer) => Some(peer.ip()),
        #[cfg(unix)]
        Conn::Unix(..) => None,
    };
    // One handed over by an upgrade was let in already.
    let refused = session.is_none().then(|| refusal(live, peer_ip, connected));
    if let Some(Some(reply)) = refused {
        stats.rejected_connections.fetch_add(1, Ordering::Relaxed);
        let _ = match conn {
            Conn::Tcp(mut s, _) => s.write_all(reply.as_bytes()).await,
            // No handshake for a client there is no room for.
            Conn::Tls(..) if reply != DENIED => Ok(()),
            Conn::Tls(s, peer) => {
                if let Some(mut s) = handshake(s, peer, &db).await {
                    let _ = s.write_all(reply.as_bytes()).await;
                    close_tls(s).await;
                }
                Ok(())
            }
            #[cfg(unix)]
            Conn::Unix(mut s, _) => s.write_all(reply.as_bytes()).await,
        };
        return Ok(());
    }
    let conn = match conn {
        Conn::Tls(s, peer) => match handshake(s, peer, &db).await {
            Some(s) => Ready::Tls(Box::new(s), peer),
            None => return Ok(()),
        },
        Conn::Tcp(s, peer) => Ready::Tcp(s, peer),
        #[cfg(unix)]
        Conn::Unix(s, path) => Ready::Unix(s, path),
    };
    let tcp_addrs = |s: &TcpStream, peer| {
        (
            show_addr(peer),
            s.local_addr().map(|a| show_addr(&a)).unwrap_or_default(),
        )
    };
    let (addr, laddr) = match &conn {
        Ready::Tcp(s, peer) => tcp_addrs(s, peer),
        Ready::Tls(s, peer) => tcp_addrs(s.get_ref().0, peer),
        #[cfg(unix)]
        Ready::Unix(_, path) => (path.to_string(), path.to_string()),
    };
    #[cfg(unix)]
    let fd = match &conn {
        Ready::Tcp(s, _) => std::os::fd::AsRawFd::as_raw_fd(s),
        Ready::Tls(s, _) => std::os::fd::AsRawFd::as_raw_fd(s.get_ref().0),
        Ready::Unix(s, _) => std::os::fd::AsRawFd::as_raw_fd(s),
    } as i64;
    #[cfg(not(unix))]
    let fd = -1;
    let (mut client, inbox) = Client::connection(hub, addr, laddr, fd);
    cmd::become_default(&mut client, live);
    #[cfg(unix)]
    if matches!(conn, Ready::Unix(..)) {
        client.info.unix_socket.store(true, Ordering::Relaxed);
    }
    let input = match session {
        Some(session) => cmd::restore_session(&db, &mut client, session),
        None => Vec::new(),
    };
    let (result, stream) = match conn {
        Ready::Tls(s, _) => {
            let (mut reader, mut writer) = tokio::io::split(*s);
            let result =
                serve_client(&mut reader, &mut writer, &db, &mut client, inbox, input).await;
            if result.is_ok() {
                close_tls(reader.unsplit(writer)).await;
            }
            // The session's keys can't go to the new process in an
            // upgrade: the client connects again.
            (result, None)
        }
        Ready::Tcp(s, _) => {
            let (mut reader, mut writer) = s.into_split();
            let result =
                serve_client(&mut reader, &mut writer, &db, &mut client, inbox, input).await;
            let stream = match &result {
                Ok(Ended::HandOver(_)) => match reader.reunite(writer) {
                    Ok(s) => s.into_std().map(Handed::Tcp).map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                }
                .inspect_err(|e| eprintln!("upgrade: could not hand a connection over: {e}"))
                .ok(),
                _ => None,
            };
            (result, stream)
        }
        #[cfg(unix)]
        Ready::Unix(s, _) => {
            let (mut reader, mut writer) = s.into_split();
            let result =
                serve_client(&mut reader, &mut writer, &db, &mut client, inbox, input).await;
            let stream = match &result {
                Ok(Ended::HandOver(_)) => match reader.reunite(writer) {
                    Ok(s) => s.into_std().map(Handed::Unix).map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                }
                .inspect_err(|e| eprintln!("upgrade: could not hand a connection over: {e}"))
                .ok(),
                _ => None,
            };
            (result, stream)
        }
    };
    #[cfg(unix)]
    if let (Ok(Ended::HandOver(input)), Some(stream)) = (result.as_ref(), stream) {
        let mut session = cmd::session_of(&db, &client, input.clone());
        let fd: std::os::fd::OwnedFd = match stream {
            Handed::Tcp(s) => s.into(),
            Handed::Unix(s) => {
                session.unix = true;
                s.into()
            }
        };
        // Sent before this connection stops counting (`_slot`), so the
        // upgrade sees it.
        crate::upgrade::send_connection(
            &db.hub().upgrade,
            crate::upgrade::Transfer { fd, session },
        );
    }
    #[cfg(not(unix))]
    drop(stream);
    // Drop the client's watches and any open transaction.
    cmd::disconnect(&db, &mut client);
    result.map(|_| ())
}

/// A connection ready for commands.
enum Ready {
    Tcp(TcpStream, std::net::SocketAddr),
    Tls(Box<TlsStream>, std::net::SocketAddr),
    #[cfg(unix)]
    Unix(UnixStream, Arc<str>),
}

/// A connection's socket on its way to the new process.
enum Handed {
    Tcp(std::net::TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

/// How a connection's service ended.
enum Ended {
    /// The client left or was closed.
    Closed,
    /// To go on in the new process (upgrade), with this input not run yet.
    HandOver(Vec<u8>),
}

/// `ip:port`, with IPv4-mapped IPv6 addresses shown as IPv4.
fn show_addr(a: &std::net::SocketAddr) -> String {
    match a.ip().to_canonical() {
        IpAddr::V4(ip) => format!("{ip}:{}", a.port()),
        IpAddr::V6(ip) => format!("{ip}:{}", a.port()),
    }
}

/// Serves one client until it leaves or is closed. Generic over the
/// socket's halves, so TCP and unix socket clients each get their own
/// copy with nothing dynamic in the way.
async fn serve_client<R, W>(
    reader: &mut R,
    writer: &mut W,
    db: &Db,
    client: &mut Client,
    mut inbox: Inbox,
    mut input: Vec<u8>,
) -> io::Result<Ended>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let kill = Arc::clone(&inbox.kill);
    input.reserve(READ_CHUNK);
    let mut output: Vec<u8> = Vec::with_capacity(READ_CHUNK);
    let mut args = ArgBuffers::default();
    // A handed-over connection may arrive with commands to run.
    let mut pending = !input.is_empty();
    loop {
        if client.info.is_killed() {
            // Before running what a handed-over connection brought along.
            return Ok(Ended::Closed);
        }
        if client.info.is_handing_over() {
            // Messages queued before writes were paused go out first.
            while let Some(msg) = inbox.try_recv() {
                push_message(&mut output, &msg, client.resp3());
            }
            if !output.is_empty() {
                count_out(db, client, output.len());
                writer.write_all(&output).await?;
            }
            return Ok(Ended::HandOver(input));
        }
        // Read each time: CONFIG SET can change it.
        let idle_timeout = match db.persistence().live.timeout() {
            0 => None,
            secs => Some(Duration::from_secs(secs)),
        };
        release_room(&mut input);
        input.reserve(READ_CHUNK);
        let idle = async {
            match idle_timeout {
                Some(t) => tokio::time::sleep(t).await,
                None => std::future::pending().await,
            }
        };
        let event = if std::mem::take(&mut pending) {
            Event::Read(Ok(0))
        } else {
            // Both branches are cancel-safe: `read_buf` only appends what it
            // actually read, and `recv` loses nothing when not chosen.
            tokio::select! {
                read = reader.read_buf(&mut input) => match read {
                    Ok(0) => return Ok(Ended::Closed),
                    Ok(n) => {
                        count_in(db, client, n);
                        Event::Read(Ok(n))
                    }
                    Err(e) => Event::Read(Err(e)),
                },
                Some(msg) = inbox.recv() => Event::Message(msg),
                () = kill.notified() => Event::Killed,
                // Subscribers may stay quiet for as long as they like.
                () = idle, if !client.in_subscriber_mode() => return Ok(Ended::Closed),
            }
        };

        match event {
            Event::Read(read) => {
                // End of input and the byte count are handled where it is
                // read; a restored connection's input comes as Ok(0).
                read?;
                let mut after = run_commands(&mut input, &mut output, &mut args, db, client);
                loop {
                    // Writes must reach the AOF before they are acknowledged.
                    // If the log can't be written, the replies are still
                    // sent: the writes were applied, and further writes are
                    // refused (MISCONF) until the log works again.
                    flush_aof(db).await;
                    if !output.is_empty() {
                        count_out(db, client, output.len());
                        if matches!(after, After::Close) && client.info.is_killed() {
                            // CLIENT KILL of itself: the reply still goes
                            // out (the kill notice would cancel the write),
                            // but a stuck peer doesn't hold us for long.
                            let _ = tokio::time::timeout(
                                Duration::from_secs(1),
                                writer.write_all(&output),
                            )
                            .await;
                            return Ok(Ended::Closed);
                        }
                        if !write_unless_killed(writer, &output, &kill, &client.info).await? {
                            if !client.info.is_killed() {
                                log_slow_subscriber(client.id);
                            }
                            return Ok(Ended::Closed);
                        }
                        output.clear();
                        release_room(&mut output);
                    }
                    match after {
                        After::Continue => break,
                        After::Close => return Ok(Ended::Closed),
                        After::Paused => {
                            // Hold the rest of the input until the pause ends.
                            if !client.info.is_handing_over() {
                                tokio::select! {
                                    () = db.hub().clients.wait_unpaused() => {}
                                    () = kill.notified() => {}
                                }
                            }
                            if client.info.is_handing_over() {
                                // The held commands run in the new process.
                                break;
                            }
                            if client.info.is_killed() {
                                return Ok(Ended::Closed);
                            }
                            after = run_commands(&mut input, &mut output, &mut args, db, client);
                        }
                        After::Block(wait, line) => {
                            let reply = match wait_for(wait, reader, &mut input, db, client, &kill)
                                .await?
                            {
                                Waited::Reply(reply) => reply,
                                Waited::Gone => return Ok(Ended::Closed),
                                Waited::HandOver => {
                                    // Not served: the new process runs
                                    // the command again.
                                    input.splice(0..0, line);
                                    break;
                                }
                            };
                            client.info.waiter.store(0, Ordering::Relaxed);
                            reply.encode(&mut output, client.resp3());
                            // Carry on with whatever was pipelined behind
                            // the blocking command.
                            after = run_commands(&mut input, &mut output, &mut args, db, client);
                        }
                    }
                }
            }
            Event::Message(msg) => {
                let resp3 = client.resp3();
                push_message(&mut output, &msg, resp3);
                while output.len() < PUSH_BATCH_BYTES {
                    match inbox.try_recv() {
                        Some(msg) => push_message(&mut output, &msg, resp3),
                        None => break,
                    }
                }
                count_out(db, client, output.len());
                if inbox.overflowed.load(Ordering::Acquire)
                    || !write_unless_killed(writer, &output, &kill, &client.info).await?
                {
                    if !client.info.is_killed() {
                        log_slow_subscriber(client.id);
                    }
                    return Ok(Ended::Closed);
                }
                output.clear();
                release_room(&mut output);
            }
            Event::Killed => {
                if client.info.is_handing_over() && !client.info.is_killed() {
                    // Handled at the top of the loop.
                    continue;
                }
                // CLIENT KILL, or a subscriber whose queue overflowed.
                if !client.info.is_killed() {
                    log_slow_subscriber(client.id);
                }
                return Ok(Ended::Closed);
            }
        }
    }
}

fn count_in(db: &Db, client: &Client, n: usize) {
    db.stats().add_net_in(n as u64);
    client.info.net_in.fetch_add(n as u64, Ordering::Relaxed);
}

fn count_out(db: &Db, client: &Client, n: usize) {
    db.stats().add_net_out(n as u64);
    client.info.net_out.fetch_add(n as u64, Ordering::Relaxed);
}

/// Makes the AOF writes so far durable (per the fsync policy) before their
/// replies go out.
async fn flush_aof(db: &Db) {
    if let Some(aof) = db.persistence().aof() {
        if aof.fsync_policy() == Fsync::Always {
            // Waits for a disk flush; keep it off the reactor.
            let aof = Arc::clone(aof);
            let _ = tokio::task::spawn_blocking(move || aof.flush()).await;
        } else {
            let _ = aof.flush();
        }
    }
}

/// Waits until a blocked client is served, times out, disconnects or is
/// killed. Returns the reply to send, or `None` if the connection is gone.
/// Data the client sends meanwhile is kept for after the reply.
async fn wait_for<R: AsyncRead + Unpin>(
    mut wait: Wait,
    reader: &mut R,
    input: &mut Vec<u8>,
    db: &Db,
    client: &mut Client,
    kill: &Notify,
) -> io::Result<Waited> {
    let deadline = async {
        match wait.deadline {
            Some(at) => tokio::time::sleep_until(at.into()).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(deadline);
    loop {
        input.reserve(READ_CHUNK);
        tokio::select! {
            served = &mut wait.rx => {
                client.waiter = None;
                // A dropped sender means the waiter was discarded unserved.
                return Ok(Waited::Reply(served.unwrap_or(wait.timeout_reply)));
            }
            () = &mut deadline => {
                if cmd::cancel(db, client, wait.id) {
                    return Ok(Waited::Reply(wait.timeout_reply));
                }
                // Served just as the timeout fired: the reply is waiting.
                return Ok(Waited::Reply(wait.rx.try_recv().unwrap_or(wait.timeout_reply)));
            }
            // Gone: unregistered while the socket is still open, so its
            // number can't be another connection's yet (`Waiter::is_gone`).
            read = reader.read_buf(input) => {
                if !matches!(read, Ok(1..)) {
                    cmd::cancel(db, client, wait.id);
                    return read.map(|_| Waited::Gone);
                }
            }
            () = kill.notified() => {
                let cancelled = cmd::cancel(db, client, wait.id);
                if client.info.is_handing_over() && !client.info.is_killed() {
                    if cancelled {
                        client.waiter = None;
                        return Ok(Waited::HandOver);
                    }
                    // Served meanwhile (under the lock `cancel` took, so
                    // the reply is waiting), or dropped unserved.
                    client.waiter = None;
                    return Ok(Waited::Reply(wait.rx.try_recv().unwrap_or(wait.timeout_reply)));
                }
                return Ok(Waited::Gone);
            }
        }
    }
}

/// How waiting for a blocked command ended.
enum Waited {
    /// The reply to send.
    Reply(Frame),
    /// The connection is gone.
    Gone,
    /// Unserved, to be run again by the new process (upgrade).
    HandOver,
}

/// What to do after running the buffered commands.
enum After {
    Continue,
    Close,
    /// The last command run blocked; the rest of the input waits. With
    /// the command's bytes, to run it again elsewhere (upgrade).
    Block(Wait, Vec<u8>),
    /// `CLIENT PAUSE` holds back the next command.
    Paused,
}

/// Appends a pub/sub message. Messages are encoded once, as RESP2 arrays,
/// for all subscribers; a RESP3 subscriber gets the same bytes with the
/// push type byte in front instead.
fn push_message(output: &mut Vec<u8>, msg: &[u8], resp3: bool) {
    if resp3 && msg.first() == Some(&b'*') {
        output.push(b'>');
        output.extend_from_slice(&msg[1..]);
    } else {
        output.extend_from_slice(msg);
    }
}

/// Runs every complete command in `input` (pipelining), appending replies to
/// `output`, until the input runs out, a command closes the connection or a
/// command blocks.
///
/// Each command takes the keyspace lock it needs itself: most hold it
/// shared and lock only their keys' stripes, so connections run side by
/// side (see `Db::shared`).
/// A connection's argument buffers, reused from one command to the next
/// so that parsing a command allocates nothing once they have grown to
/// fit (a command's arguments were ~11% of a pipelined GET/SET's cycles
/// in `malloc`/`free`).
#[derive(Default)]
struct ArgBuffers(Vec<Vec<u8>>);

impl ArgBuffers {
    /// Most arguments kept, and the largest one kept, between commands:
    /// beyond them an idle connection would hold on to a big command's
    /// memory.
    const MAX_KEPT: usize = 16;
    const MAX_KEPT_LEN: usize = 4096;

    fn trim(&mut self) {
        self.0.truncate(Self::MAX_KEPT);
        for arg in &mut self.0 {
            if arg.capacity() > Self::MAX_KEPT_LEN {
                *arg = Vec::new();
            }
        }
    }
}

fn run_commands(
    input: &mut Vec<u8>,
    output: &mut Vec<u8>,
    buffers: &mut ArgBuffers,
    db: &Db,
    client: &mut Client,
) -> After {
    let mut consumed = 0;
    let mut after = After::Continue;
    // An upgrade waits for batches that passed the pause check.
    let _batch = db.hub().upgrade.batch();
    while consumed < input.len() {
        // Killed (CLIENT KILL, or its user deleted) as these came in: once
        // that is answered, nothing more runs here.
        if client.info.is_killed() {
            after = After::Close;
            break;
        }
        let args = &mut buffers.0;
        match parse_command_into(&input[consumed..], args) {
            Ok(Some((other, used))) => {
                let parsed = match other {
                    None => Ok(()),
                    Some(frame) => cmd::into_args(frame).map(|a| *args = a),
                };
                if let Some(mode) = db.hub().clients.paused() {
                    let none: &[Vec<u8>] = &[];
                    let held = if parsed.is_ok() { &args[..] } else { none };
                    if cmd::held_by_pause(mode, held, client) {
                        after = After::Paused;
                        break;
                    }
                }
                let line = consumed..consumed + used;
                consumed += used;
                if let Err(reply) = parsed {
                    reply.encode(output, client.resp3());
                    continue;
                }
                let outcome = cmd::execute_command_in(args, db, client);
                buffers.trim();
                // CLIENT KILL of this very client: reply, then close.
                if client.info.is_killed() {
                    if let Outcome::Reply(reply) | Outcome::Close(reply) = outcome {
                        reply.encode(output, client.resp3());
                    }
                    after = After::Close;
                    break;
                }
                match outcome {
                    Outcome::Reply(reply) => reply.encode(output, client.resp3()),
                    Outcome::Replies(replies) => {
                        for reply in replies {
                            reply.encode(output, client.resp3());
                        }
                    }
                    Outcome::Silent => {}
                    Outcome::Close(reply) => {
                        reply.encode(output, client.resp3());
                        after = After::Close;
                        break;
                    }
                    Outcome::Block(wait) => {
                        after = After::Block(wait, input[line].to_vec());
                        break;
                    }
                }
            }
            Ok(None) => break,
            Err(err) => {
                Frame::error(format!("ERR Protocol error: {err}")).write_to(output);
                after = After::Close;
                break;
            }
        }
    }
    input.drain(..consumed);
    after
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_killed_client_runs_nothing_more() {
        let db = Db::new();
        let (mut client, _inbox) =
            Client::connection(Arc::clone(db.hub()), String::new(), String::new(), -1);
        client.authenticated = true;
        let run = |line: &[u8], client: &mut Client| {
            let (mut input, mut output) = (line.to_vec(), Vec::new());
            let mut args = ArgBuffers::default();
            let after = run_commands(&mut input, &mut output, &mut args, &db, client);
            (output, matches!(after, After::Close))
        };
        assert_eq!(
            run(b"SET k v\r\n", &mut client),
            (b"+OK\r\n".to_vec(), false)
        );
        client.info.kill();
        assert_eq!(run(b"GET k\r\n", &mut client), (Vec::new(), true));
    }

    #[test]
    fn protected_mode_and_client_limit() {
        use crate::config::{Config, Live};
        let lan: IpAddr = "192.168.1.20".parse().unwrap();
        let local: IpAddr = "127.0.0.1".parse().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        let live = Live::new(&Config::default());
        assert_eq!(refusal(&live, Some(lan), 1), Some(DENIED));
        assert_eq!(refusal(&live, Some(local), 1), None);
        // A unix socket client is local.
        assert_eq!(refusal(&live, None, 1), None);
        assert_eq!(refusal(&live, Some(mapped), 1), None);
        assert_eq!(refusal(&live, Some("::1".parse().unwrap()), 1), None);
        live.set_requirepass(Some("pw".into()));
        assert_eq!(refusal(&live, Some(lan), 1), None);
        // Settings changed at runtime apply to the next connection.
        live.set_requirepass(None);
        live.set_protected_mode(false);
        live.set_maxclients(2);
        assert_eq!(refusal(&live, Some(lan), 2), None);
        assert!(
            refusal(&live, Some(lan), 3)
                .unwrap()
                .starts_with("-ERR max number of clients")
        );
    }
}
