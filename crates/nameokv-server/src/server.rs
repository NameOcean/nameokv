use std::io;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nameokv_protocol::{Frame, Request, parse_command};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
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

/// Accepts connections forever, serving each on its own task.
/// Connections run on the current runtime (as embedded and in tests).
pub async fn serve(listener: TcpListener, db: Db) -> io::Result<()> {
    serve_all(vec![listener], db, 0).await
}

/// [`serve`] on several listeners at once (one per `bind` address), with
/// connections spread over `threads` threads of their own (see
/// [`connection_threads`]; 0: on the current runtime).
pub async fn serve_all(listeners: Vec<TcpListener>, db: Db, threads: usize) -> io::Result<()> {
    spawn_expiry_sweeper(db.clone());
    spawn_autosaver(db.clone());
    spawn_stats_sampler(db.clone());
    let workers = Arc::new(Workers::start(threads));
    let mut loops = tokio::task::JoinSet::new();
    for listener in listeners {
        loops.spawn(accept_loop(listener, db.clone(), Arc::clone(&workers)));
    }
    while loops.join_next().await.is_some() {}
    Ok(())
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

    /// Serves `socket` on the next thread, or on this runtime if there are
    /// no connection threads.
    fn serve(&self, socket: TcpStream, peer: std::net::SocketAddr, db: Db) {
        if self.handles.is_empty() {
            tokio::spawn(async move {
                let _ = handle_connection(socket, peer, db).await;
            });
            return;
        }
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.handles.len();
        // Moved to the other runtime's reactor through the std socket.
        let Ok(socket) = socket.into_std() else {
            return;
        };
        self.handles[i].spawn(async move {
            if let Ok(socket) = TcpStream::from_std(socket) {
                let _ = handle_connection(socket, peer, db).await;
            }
        });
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

async fn accept_loop(listener: TcpListener, db: Db, workers: Arc<Workers>) {
    loop {
        let (socket, peer) = match listener.accept().await {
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
        workers.serve(socket, peer, db.clone());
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
            if p.live.save_points().is_empty() {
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

/// Writes `buf`, giving up if the connection is killed meanwhile (a peer
/// that stops reading would otherwise block the write forever).
async fn write_unless_killed(
    writer: &mut OwnedWriteHalf,
    buf: &[u8],
    kill: &Notify,
) -> io::Result<bool> {
    tokio::select! {
        result = writer.write_all(buf) => result.map(|()| true),
        () = kill.notified() => Ok(false),
    }
}

fn log_slow_subscriber(id: u64) {
    eprintln!(
        "closing subscriber {id}: more than {} MB of undelivered messages",
        QUEUE_LIMIT_BYTES / (1024 * 1024)
    );
}

/// Upper bound on pushed messages batched into one socket write.
const PUSH_BATCH_BYTES: usize = 64 * 1024;

/// Why a new connection must be turned away, if it must.
pub fn refusal(live: &Live, peer: IpAddr, connected: usize) -> Option<&'static str> {
    if live.protected_mode() && !live.has_password() && !peer.to_canonical().is_loopback() {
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
    mut socket: TcpStream,
    peer: std::net::SocketAddr,
    db: Db,
) -> io::Result<()> {
    let hub = Arc::clone(db.hub());
    let connected = hub.connected.fetch_add(1, Ordering::Relaxed) + 1;
    let _slot = Connected(Arc::clone(&hub));
    let live = &db.persistence().live;
    let stats = db.stats();
    stats.connections_received.fetch_add(1, Ordering::Relaxed);
    if let Some(reply) = refusal(live, peer.ip(), connected) {
        stats.rejected_connections.fetch_add(1, Ordering::Relaxed);
        let _ = socket.write_all(reply.as_bytes()).await;
        return Ok(());
    }
    let laddr = socket
        .local_addr()
        .map(|a| show_addr(&a))
        .unwrap_or_default();
    #[cfg(unix)]
    let fd = std::os::fd::AsRawFd::as_raw_fd(&socket) as i64;
    #[cfg(not(unix))]
    let fd = -1;
    let (mut client, inbox) = Client::connection(hub, show_addr(&peer), laddr, fd);
    client.authenticated = cmd::starts_authenticated(live);
    let result = serve_client(socket, &db, &mut client, inbox).await;
    // Drop the client's watches and any open transaction.
    cmd::disconnect(&db, &mut client);
    result
}

/// `ip:port`, with IPv4-mapped IPv6 addresses shown as IPv4.
fn show_addr(a: &std::net::SocketAddr) -> String {
    match a.ip().to_canonical() {
        IpAddr::V4(ip) => format!("{ip}:{}", a.port()),
        IpAddr::V6(ip) => format!("{ip}:{}", a.port()),
    }
}

async fn serve_client(
    socket: TcpStream,
    db: &Db,
    client: &mut Client,
    mut inbox: Inbox,
) -> io::Result<()> {
    let kill = Arc::clone(&inbox.kill);
    let (mut reader, mut writer) = socket.into_split();
    let mut input: Vec<u8> = Vec::with_capacity(READ_CHUNK);
    let mut output: Vec<u8> = Vec::with_capacity(READ_CHUNK);
    loop {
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
        // Both branches are cancel-safe: `read_buf` only appends what it
        // actually read, and `recv` loses nothing when not chosen.
        let event = tokio::select! {
            read = reader.read_buf(&mut input) => Event::Read(read),
            Some(msg) = inbox.recv() => Event::Message(msg),
            () = kill.notified() => Event::Killed,
            // Subscribers may stay quiet for as long as they like.
            () = idle, if !client.in_subscriber_mode() => return Ok(()),
        };

        match event {
            Event::Read(read) => {
                let n = read?;
                if n == 0 {
                    return Ok(());
                }
                count_in(db, client, n);
                let mut after = run_commands(&mut input, &mut output, db, client);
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
                            return Ok(());
                        }
                        if !write_unless_killed(&mut writer, &output, &kill).await? {
                            if !client.info.is_killed() {
                                log_slow_subscriber(client.id);
                            }
                            return Ok(());
                        }
                        output.clear();
                        release_room(&mut output);
                    }
                    match after {
                        After::Continue => break,
                        After::Close => return Ok(()),
                        After::Paused => {
                            // Hold the rest of the input until the pause ends.
                            tokio::select! {
                                () = db.hub().clients.wait_unpaused() => {}
                                () = kill.notified() => return Ok(()),
                            }
                            after = run_commands(&mut input, &mut output, db, client);
                        }
                        After::Block(wait) => {
                            let Some(reply) =
                                wait_for(wait, &mut reader, &mut input, db, client, &kill).await?
                            else {
                                return Ok(());
                            };
                            client.info.waiter.store(0, Ordering::Relaxed);
                            reply.encode(&mut output, client.resp3());
                            // Carry on with whatever was pipelined behind
                            // the blocking command.
                            after = run_commands(&mut input, &mut output, db, client);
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
                    || !write_unless_killed(&mut writer, &output, &kill).await?
                {
                    if !client.info.is_killed() {
                        log_slow_subscriber(client.id);
                    }
                    return Ok(());
                }
                output.clear();
                release_room(&mut output);
            }
            Event::Killed => {
                // CLIENT KILL, or a subscriber whose queue overflowed.
                if !client.info.is_killed() {
                    log_slow_subscriber(client.id);
                }
                return Ok(());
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
async fn wait_for(
    mut wait: Wait,
    reader: &mut OwnedReadHalf,
    input: &mut Vec<u8>,
    db: &Db,
    client: &mut Client,
    kill: &Notify,
) -> io::Result<Option<Frame>> {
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
                return Ok(Some(served.unwrap_or(wait.timeout_reply)));
            }
            () = &mut deadline => {
                if cmd::cancel(db, client, wait.id) {
                    return Ok(Some(wait.timeout_reply));
                }
                // Served just as the timeout fired: the reply is waiting.
                return Ok(Some(wait.rx.try_recv().unwrap_or(wait.timeout_reply)));
            }
            read = reader.read_buf(input) => {
                if read? == 0 {
                    return Ok(None); // `disconnect` cancels the wait
                }
            }
            () = kill.notified() => return Ok(None),
        }
    }
}

/// What to do after running the buffered commands.
enum After {
    Continue,
    Close,
    /// The last command run blocked; the rest of the input waits.
    Block(Wait),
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
fn run_commands(input: &mut Vec<u8>, output: &mut Vec<u8>, db: &Db, client: &mut Client) -> After {
    let mut consumed = 0;
    let mut after = After::Continue;
    while consumed < input.len() {
        match parse_command(&input[consumed..]) {
            Ok(Some((request, used))) => {
                let args = match request {
                    Request::Args(args) => Ok(args),
                    Request::Other(frame) => cmd::into_args(frame),
                };
                if let Some(mode) = db.hub().clients.paused() {
                    let none: &[Vec<u8>] = &[];
                    if cmd::held_by_pause(mode, args.as_deref().unwrap_or(none), client) {
                        after = After::Paused;
                        break;
                    }
                }
                consumed += used;
                let args = match args {
                    Ok(args) => args,
                    Err(reply) => {
                        reply.encode(output, client.resp3());
                        continue;
                    }
                };
                let outcome = cmd::execute_command(args, db, client);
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
                        after = After::Block(wait);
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
    fn protected_mode_and_client_limit() {
        use crate::config::{Config, Live};
        let lan: IpAddr = "192.168.1.20".parse().unwrap();
        let local: IpAddr = "127.0.0.1".parse().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        let live = Live::new(&Config::default());
        assert_eq!(refusal(&live, lan, 1), Some(DENIED));
        assert_eq!(refusal(&live, local, 1), None);
        assert_eq!(refusal(&live, mapped, 1), None);
        assert_eq!(refusal(&live, "::1".parse().unwrap(), 1), None);
        live.set_requirepass(Some("pw".into()));
        assert_eq!(refusal(&live, lan, 1), None);
        // Settings changed at runtime apply to the next connection.
        live.set_requirepass(None);
        live.set_protected_mode(false);
        live.set_maxclients(2);
        assert_eq!(refusal(&live, lan, 2), None);
        assert!(
            refusal(&live, lan, 3)
                .unwrap()
                .starts_with("-ERR max number of clients")
        );
    }
}
