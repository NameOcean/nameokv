use std::io;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nameokv_protocol::{Frame, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use crate::block::Wait;
use crate::cmd::{self, Outcome};
use crate::config::{Config, Fsync};
use crate::db::Db;
use crate::persist;
use crate::pubsub::{Client, Inbox, Push, QUEUE_LIMIT_BYTES};

const READ_CHUNK: usize = 16 * 1024;

/// Accepts connections forever, serving each on its own task.
pub async fn serve(listener: TcpListener, db: Db) -> io::Result<()> {
    spawn_expiry_sweeper(db.clone());
    spawn_autosaver(db.clone());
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
        let db = db.clone();
        tokio::spawn(async move {
            let _ = handle_connection(socket, peer.ip(), db).await;
        });
    }
}

/// Periodically drops expired keys that nobody reads (reads expire lazily).
fn spawn_expiry_sweeper(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            if let Some(mut ks) = db.try_lock() {
                ks.sweep_expired(200);
            }
        }
    });
}

/// Starts a background snapshot whenever a `save` rule's thresholds are met.
fn spawn_autosaver(db: Db) {
    let p = db.persistence();
    if p.config.save_points.is_empty() && p.aof().is_none() {
        return;
    }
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
            if p.config.save_points.is_empty() {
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
            eprintln!(
                "{} changes since last save. Saving...",
                p.dirty.load(Ordering::Relaxed)
            );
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
pub fn refusal(cfg: &Config, peer: IpAddr, connected: usize) -> Option<&'static str> {
    if cfg.protected_mode && cfg.requirepass.is_none() && !peer.to_canonical().is_loopback() {
        return Some(DENIED);
    }
    if connected > cfg.maxclients {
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

async fn handle_connection(mut socket: TcpStream, peer: IpAddr, db: Db) -> io::Result<()> {
    let hub = Arc::clone(db.hub());
    let connected = hub.connected.fetch_add(1, Ordering::Relaxed) + 1;
    let _slot = Connected(Arc::clone(&hub));
    let cfg = &db.persistence().config;
    if let Some(reply) = refusal(cfg, peer, connected) {
        let _ = socket.write_all(reply.as_bytes()).await;
        return Ok(());
    }
    let (mut client, inbox) = Client::new(hub);
    client.authenticated = cmd::starts_authenticated(cfg);
    let result = serve_client(socket, &db, &mut client, inbox).await;
    // Drop the client's watches and any open transaction.
    cmd::disconnect(&db, &mut client);
    result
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
    let idle_timeout = match db.persistence().config.timeout {
        0 => None,
        secs => Some(Duration::from_secs(secs)),
    };

    loop {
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
                if read? == 0 {
                    return Ok(());
                }
                let mut after = run_commands(&mut input, &mut output, db, client);
                loop {
                    // Writes must reach the AOF before they are acknowledged.
                    // If the log can't be written, the replies are still
                    // sent: the writes were applied, and further writes are
                    // refused (MISCONF) until the log works again.
                    flush_aof(db).await;
                    if !output.is_empty() {
                        if !write_unless_killed(&mut writer, &output, &kill).await? {
                            log_slow_subscriber(client.id);
                            return Ok(());
                        }
                        output.clear();
                    }
                    match after {
                        After::Continue => break,
                        After::Close => return Ok(()),
                        After::Block(wait) => {
                            let Some(reply) =
                                wait_for(wait, &mut reader, &mut input, db, client, &kill).await?
                            else {
                                return Ok(());
                            };
                            reply.write_to(&mut output);
                            // Carry on with whatever was pipelined behind
                            // the blocking command.
                            after = run_commands(&mut input, &mut output, db, client);
                        }
                    }
                }
            }
            Event::Message(msg) => {
                output.extend_from_slice(&msg);
                while output.len() < PUSH_BATCH_BYTES {
                    match inbox.try_recv() {
                        Some(msg) => output.extend_from_slice(&msg),
                        None => break,
                    }
                }
                if inbox.overflowed.load(Ordering::Acquire)
                    || !write_unless_killed(&mut writer, &output, &kill).await?
                {
                    log_slow_subscriber(client.id);
                    return Ok(());
                }
                output.clear();
            }
            Event::Killed => {
                log_slow_subscriber(client.id);
                return Ok(());
            }
        }
    }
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
}

/// Runs every complete command in `input` (pipelining), appending replies to
/// `output`, until the input runs out, a command closes the connection or a
/// command blocks.
fn run_commands(input: &mut Vec<u8>, output: &mut Vec<u8>, db: &Db, client: &mut Client) -> After {
    let mut consumed = 0;
    let mut after = After::Continue;
    while consumed < input.len() {
        match parse(&input[consumed..]) {
            Ok(Some((frame, used))) => {
                consumed += used;
                match cmd::execute(frame, db, client) {
                    Outcome::Reply(reply) => reply.write_to(output),
                    Outcome::Replies(replies) => {
                        for reply in replies {
                            reply.write_to(output);
                        }
                    }
                    Outcome::Silent => {}
                    Outcome::Close(reply) => {
                        reply.write_to(output);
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
        let lan: IpAddr = "192.168.1.20".parse().unwrap();
        let local: IpAddr = "127.0.0.1".parse().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        let cfg = Config::default();
        assert_eq!(refusal(&cfg, lan, 1), Some(DENIED));
        assert_eq!(refusal(&cfg, local, 1), None);
        assert_eq!(refusal(&cfg, mapped, 1), None);
        assert_eq!(refusal(&cfg, "::1".parse().unwrap(), 1), None);
        let with_pass = Config {
            requirepass: Some("pw".into()),
            ..Config::default()
        };
        assert_eq!(refusal(&with_pass, lan, 1), None);
        let open = Config {
            protected_mode: false,
            maxclients: 2,
            ..Config::default()
        };
        assert_eq!(refusal(&open, lan, 2), None);
        assert!(
            refusal(&open, lan, 3)
                .unwrap()
                .starts_with("-ERR max number of clients")
        );
    }
}
