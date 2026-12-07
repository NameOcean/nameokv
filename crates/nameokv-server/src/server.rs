use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nameokv_protocol::{Frame, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use crate::cmd::{self, Outcome};
use crate::config::Fsync;
use crate::db::Db;
use crate::persist;
use crate::pubsub::{Client, Inbox, Push, QUEUE_LIMIT_BYTES};

const READ_CHUNK: usize = 16 * 1024;

/// Accepts connections forever, serving each on its own task.
pub async fn serve(listener: TcpListener, db: Db) -> io::Result<()> {
    spawn_expiry_sweeper(db.clone());
    spawn_autosaver(db.clone());
    loop {
        let (socket, _) = listener.accept().await?;
        let _ = socket.set_nodelay(true);
        let db = db.clone();
        tokio::spawn(async move {
            let _ = handle_connection(socket, db).await;
        });
    }
}

/// Periodically drops expired keys that nobody reads (reads expire lazily).
fn spawn_expiry_sweeper(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            db.lock().sweep_expired(200);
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
                    let (base, incr) = aof.sizes();
                    eprintln!(
                        "Starting automatic AOF rewrite (incr {} MB, base {} MB)",
                        incr >> 20,
                        base >> 20
                    );
                    if let Err(msg) = aof.start_rewrite(&db.lock()) {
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
            eprintln!(
                "{} changes since last save. Saving...",
                p.dirty.load(Ordering::Relaxed)
            );
            last_attempt = Some(Instant::now());
            let store = db.lock();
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

async fn handle_connection(socket: TcpStream, db: Db) -> io::Result<()> {
    let (mut client, inbox) = Client::new(Arc::clone(db.hub()));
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

    loop {
        input.reserve(READ_CHUNK);
        // Both branches are cancel-safe: `read_buf` only appends what it
        // actually read, and `recv` loses nothing when not chosen.
        let event = tokio::select! {
            read = reader.read_buf(&mut input) => Event::Read(read),
            Some(msg) = inbox.recv() => Event::Message(msg),
            () = kill.notified() => Event::Killed,
        };

        match event {
            Event::Read(read) => {
                if read? == 0 {
                    return Ok(());
                }
                let close = run_commands(&mut input, &mut output, db, client);
                // Writes must reach the AOF before they are acknowledged. If
                // the log can't be written, the replies are still sent: the
                // writes were applied, and further writes are refused (MISCONF)
                // until the log works again.
                if let Some(aof) = db.persistence().aof() {
                    if aof.fsync_policy() == Fsync::Always {
                        // Waits for a disk flush; keep it off the reactor.
                        let aof = Arc::clone(aof);
                        let _ = tokio::task::spawn_blocking(move || aof.flush()).await;
                    } else {
                        let _ = aof.flush();
                    }
                }
                if !output.is_empty() {
                    if !write_unless_killed(&mut writer, &output, &kill).await? {
                        log_slow_subscriber(client.id);
                        return Ok(());
                    }
                    output.clear();
                }
                if close {
                    return Ok(());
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

/// Runs every complete command in `input` (pipelining), appending replies to
/// `output`. Returns true if the connection should be closed afterwards.
fn run_commands(input: &mut Vec<u8>, output: &mut Vec<u8>, db: &Db, client: &mut Client) -> bool {
    let mut consumed = 0;
    let mut close = false;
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
                        close = true;
                        break;
                    }
                }
            }
            Ok(None) => break,
            Err(err) => {
                Frame::error(format!("ERR Protocol error: {err}")).write_to(output);
                close = true;
                break;
            }
        }
    }
    input.drain(..consumed);
    close
}
