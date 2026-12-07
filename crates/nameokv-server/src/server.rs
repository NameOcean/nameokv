use std::io;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nameokv_protocol::{Frame, parse};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::cmd::{self, Outcome};
use crate::db::Db;
use crate::persist;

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
    if db.persistence().config.save_points.is_empty() {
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

async fn handle_connection(mut socket: TcpStream, db: Db) -> io::Result<()> {
    let mut input: Vec<u8> = Vec::with_capacity(READ_CHUNK);
    let mut output: Vec<u8> = Vec::with_capacity(READ_CHUNK);

    loop {
        let start = input.len();
        input.resize(start + READ_CHUNK, 0);
        let n = socket.read(&mut input[start..]).await?;
        input.truncate(start + n);
        if n == 0 {
            return Ok(());
        }

        // Answer every complete command in the buffer (pipelining), then
        // flush all replies with one write.
        let mut consumed = 0;
        let mut close = false;
        while consumed < input.len() {
            match parse(&input[consumed..]) {
                Ok(Some((frame, used))) => {
                    consumed += used;
                    match cmd::execute(frame, &db) {
                        Outcome::Reply(reply) => reply.write_to(&mut output),
                        Outcome::Silent => {}
                        Outcome::Close(reply) => {
                            reply.write_to(&mut output);
                            close = true;
                            break;
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    Frame::error(format!("ERR Protocol error: {err}")).write_to(&mut output);
                    close = true;
                    break;
                }
            }
        }
        input.drain(..consumed);

        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
        if close {
            return Ok(());
        }
    }
}
