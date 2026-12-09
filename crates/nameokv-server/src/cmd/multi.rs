//! Transactions: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`.

use std::time::Instant;

use nameokv_protocol::Frame;

use super::{
    Args, may_write, normalize_relative_expiry, run_locked, table, unknown_command, wrong_args,
};
use crate::db::{Db, Keyspace};
use crate::pubsub::Client;
use crate::tx::Watch;

/// Commands that run immediately even while a transaction is queuing.
pub(super) const RUN_WHILE_QUEUING: &[&[u8]] =
    &[b"EXEC", b"DISCARD", b"MULTI", b"WATCH", b"QUIT", b"RESET"];

/// Commands that can't be part of a transaction.
const NOT_IN_MULTI: &[&[u8]] = &[b"SUBSCRIBE", b"PSUBSCRIBE", b"UNSUBSCRIBE", b"PUNSUBSCRIBE"];

pub(super) fn multi(client: &mut Client) -> Frame {
    if client.tx.queued.is_some() {
        return Frame::error("ERR MULTI calls can not be nested");
    }
    client.tx.queued = Some(Vec::new());
    client.tx.failed = false;
    Frame::ok()
}

/// Queues a command inside `MULTI`. Commands that are unknown or have the
/// wrong number of arguments are refused now, and make `EXEC` fail.
pub(super) fn queue(client: &mut Client, name: &[u8], args: Vec<Vec<u8>>) -> Frame {
    let error = if NOT_IN_MULTI.contains(&name) {
        Some(Frame::error("ERR Command not allowed inside a transaction"))
    } else {
        match table::arity_of(name) {
            None => Some(unknown_command(&args)),
            Some((min, max)) if args.len() < min || args.len() > max => Some(wrong_args(&args[0])),
            Some(_) => None,
        }
    };
    if let Some(error) = error {
        client.tx.failed = true;
        return error;
    }
    client
        .tx
        .queued
        .as_mut()
        .expect("queue() is only called inside MULTI")
        .push(args);
    Frame::Simple("QUEUED".into())
}

pub(super) fn exec(db: &Db, client: &mut Client) -> Frame {
    let Some(queued) = client.tx.queued.take() else {
        return Frame::error("ERR EXEC without MULTI");
    };
    let failed = std::mem::take(&mut client.tx.failed);
    let watched = std::mem::take(&mut client.tx.watched);

    let mut ks = db.lock();
    let now = Instant::now();
    let changed = watched.iter().any(|w| {
        ks.watch_version(w.db, &w.key) != Some(w.version) || w.deadline.is_some_and(|t| t <= now)
    });
    release(&mut ks, &watched);
    if failed {
        return Frame::error("EXECABORT Transaction discarded because of previous errors.");
    }
    if changed {
        return Frame::NullArray;
    }

    let p = db.persistence();
    let writes = queued
        .iter()
        .any(|args| may_write(&args[0].to_ascii_uppercase()));
    let aof = if writes { p.aof() } else { None };
    if aof.is_some_and(|aof| aof.is_write_failing()) {
        return Frame::error(
            "MISCONF Errors writing to the AOF file; write commands are disabled until it recovers",
        );
    }
    // The log brackets the transaction so a crash in the middle of writing
    // it replays all of it or none of it.
    if let Some(aof) = aof {
        aof.feed(client.db, &[b"MULTI".to_vec()]);
        // Scripts inside must not open a transaction of their own.
        client.script_multi = Some(true);
    }
    let replies = queued
        .into_iter()
        .map(|mut args| {
            let mut name = args[0].to_ascii_uppercase();
            if let Some(renamed) = normalize_relative_expiry(&mut args, &name) {
                name = renamed.to_vec();
            }
            if name == b"UNWATCH" {
                Frame::ok() // the watches already ended with this EXEC
            } else {
                run_locked(&name, &args, &mut ks, db, client)
            }
        })
        .collect();
    if let Some(aof) = aof {
        aof.feed(client.db, &[b"EXEC".to_vec()]);
        client.script_multi = None;
    }
    super::blocking::serve_ready(&mut ks, db);
    Frame::Array(replies)
}

pub(super) fn discard(db: &Db, client: &mut Client) -> Frame {
    if client.tx.queued.is_none() {
        return Frame::error("ERR DISCARD without MULTI");
    }
    clear(db, client);
    Frame::ok()
}

pub(super) fn watch(db: &Db, client: &mut Client, a: &Args) -> Frame {
    if client.tx.queued.is_some() {
        return Frame::error("ERR WATCH inside MULTI is not allowed");
    }
    let mut ks = db.lock();
    let current = client.db;
    for key in &a[1..] {
        if client
            .tx
            .watched
            .iter()
            .any(|w| w.db == current && w.key == *key)
        {
            continue;
        }
        let version = ks.watch(current, key);
        let deadline = ks.db(current).get(key).and_then(|e| e.expires_at());
        client.tx.watched.push(Watch {
            db: current,
            key: key.clone(),
            version,
            deadline,
        });
    }
    Frame::ok()
}

pub(super) fn unwatch(db: &Db, client: &mut Client) -> Frame {
    let watched = std::mem::take(&mut client.tx.watched);
    if !watched.is_empty() {
        release(&mut db.lock(), &watched);
    }
    Frame::ok()
}

/// Ends any transaction and watches (DISCARD, RESET, disconnect).
pub(super) fn clear(db: &Db, client: &mut Client) {
    client.tx.queued = None;
    client.tx.failed = false;
    unwatch(db, client);
}

fn release(ks: &mut Keyspace, watched: &[Watch]) {
    for w in watched {
        ks.unwatch(w.db, &w.key);
    }
}
