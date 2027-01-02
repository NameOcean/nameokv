//! Transactions: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`.

use std::time::Instant;

use nameokv_protocol::Frame;

use super::{
    Args, SHARED, aof_entries, command_flags, dispatch, inner_stats, introspect, is_write,
    may_write, normalize_relative_expiry, record_inner, run_locked, stream, table, touched_keys,
    unknown_command, wrong_args, wrote,
};
use crate::db::{Db, Keys, Keyspace, StripeMask, stripe_of};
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
    if failed {
        release_shared(db, &watched);
        return Frame::error("EXECABORT Transaction discarded because of previous errors.");
    }
    let mut queued = queued;
    if let Some(reply) = exec_shared(db, client, &mut queued, &watched) {
        return reply;
    }

    let mut ks = db.lock();
    let start = crate::clock::mono_ns();
    let now = Instant::now();
    let changed = watched.iter().any(|w| {
        ks.watch_version(w.db, &w.key) != Some(w.version) || w.deadline.is_some_and(|t| t <= now)
    });
    release(&mut ks, &watched);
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
    let mut counter = Counter {
        db,
        last: crate::clock::mono_ns(),
    };
    let replies = queued
        .into_iter()
        .map(|mut args| {
            let mut name = args[0].to_ascii_uppercase();
            if let Some(denied) = denied_now(&name, &args, db, client) {
                return denied;
            }
            let slot = introspect::slot(&name, &args);
            if let Some(renamed) = normalize_relative_expiry(&mut args, &name) {
                name = renamed.to_vec();
            }
            let reply = if name == b"UNWATCH" {
                Frame::ok() // the watches already ended with this EXEC
            } else {
                introspect::count_reads(&name);
                run_locked(&name, &args, &mut ks, db, client)
            };
            counter.count(slot, &args, &reply, client);
            reply
        })
        .collect();
    if let Some(aof) = aof {
        aof.feed(client.db, &[b"EXEC".to_vec()]);
        client.script_multi = None;
    }
    super::blocking::serve_ready(&mut ks, db);
    crate::stats::note_ran(start);
    Frame::Array(replies)
}

/// Counts the commands `EXEC` runs (`INFO commandstats`, the slow log).
struct Counter<'a> {
    db: &'a Db,
    /// When the last one ended: each is timed from there.
    last: u64,
}

impl Counter<'_> {
    fn count(&mut self, slot: Option<usize>, a: &Args, reply: &Frame, client: &Client) {
        let now = crate::clock::mono_ns();
        let nanos = now.saturating_sub(std::mem::replace(&mut self.last, now));
        let error = match reply {
            Frame::Error(e) => Some(e.as_str()),
            _ => None,
        };
        let inner = inner_stats(slot, a, nanos, error, false, self.db);
        record_inner(inner, self.db, client);
    }
}

/// The error for a queued command its user may no longer run.
fn denied_now(name: &[u8], a: &Args, db: &Db, client: &Client) -> Option<Frame> {
    if client.user.is_unrestricted() {
        return None;
    }
    let index = introspect::command_index(name)?;
    let error = super::acl::refuse(index, a, db, client, super::acl::Context::Multi)?;
    // It never ran, so only the error counts.
    db.stats().record_error(&error);
    Some(Frame::Error(error))
}

/// `EXEC` with the keyspace held shared, when every queued command can run
/// on the keys named in its arguments (see `run_shared`): the stripes of
/// all their keys, and of the watched keys, are locked up front, lowest
/// first, and held until the last command ran, so nothing sees the
/// transaction half done. `None` (nothing done yet) when the transaction
/// needs the keyspace exclusively: a keyspace-wide command, a script, a
/// blocking command, `SELECT`, or a watch in another database.
fn exec_shared(
    db: &Db,
    client: &mut Client,
    queued: &mut [Vec<Vec<u8>>],
    watched: &[Watch],
) -> Option<Frame> {
    let current = client.db;
    if watched.iter().any(|w| w.db != current) {
        return None;
    }
    let mut mask = StripeMask::EMPTY;
    let mut names = Vec::with_capacity(queued.len());
    for args in queued.iter() {
        let name = args[0].to_ascii_uppercase();
        if name != b"UNWATCH" {
            let index = introspect::command_index(&name)?;
            if command_flags(index) & SHARED == 0
                || (matches!(name.as_slice(), b"XREAD" | b"XREADGROUP")
                    && stream::read_blocks(args))
            {
                return None;
            }
            mask.add(&introspect::stripe_mask(index, args)?);
        }
        names.push(name);
    }
    for w in watched {
        mask.insert(stripe_of(&w.key));
    }

    let p = db.persistence();
    let shared = db.shared();
    let store = shared.store(current)?;
    let signals = shared.signals();
    let start = crate::clock::mono_ns();
    let mut keys = store.lock_stripes(mask);
    let now = Instant::now();
    let changed = watched.iter().any(|w| {
        signals.watch_version(w.db, &w.key) != Some(w.version)
            || w.deadline.is_some_and(|t| t <= now)
    });
    for w in watched {
        signals.unwatch(w.db, &w.key);
    }
    if changed {
        return Some(Frame::NullArray);
    }
    let aof = if names.iter().any(|n| may_write(n)) {
        p.aof()
    } else {
        None
    };
    if aof.is_some_and(|aof| aof.is_write_failing()) {
        return Some(Frame::error(
            "MISCONF Errors writing to the AOF file; write commands are disabled until it recovers",
        ));
    }

    let events = db.notify_scope(current);
    // The transaction sees one time throughout, as in Redis.
    crate::clock::begin_command();
    let mut writes = 0;
    let mut log = Vec::new();
    let mut counter = Counter {
        db,
        last: crate::clock::mono_ns(),
    };
    let replies = queued
        .iter_mut()
        .zip(names)
        .map(|(args, mut name)| {
            if let Some(denied) = denied_now(&name, args, db, client) {
                return denied;
            }
            let slot = introspect::slot(&name, args);
            if name == b"UNWATCH" {
                let reply = Frame::ok(); // the watches already ended with this EXEC
                counter.count(slot, args, &reply, client);
                return reply;
            }
            if let Some(renamed) = normalize_relative_expiry(args, &name) {
                name = renamed.to_vec();
            }
            introspect::count_reads(&name);
            let reply = dispatch(&name, args, &mut keys, p);
            if is_write(&name) && wrote(&name, args, &reply) {
                writes += 1;
                touched_keys(&name, args, |k| signals.touch(current, k));
                if aof.is_some() {
                    log.extend(aof_entries(&name, args, &reply));
                }
            }
            counter.count(slot, args, &reply, client);
            reply
        })
        .collect();
    crate::clock::end_command();
    if writes > 0 {
        p.record_writes(writes);
    }
    // One batch, still holding the stripes: nothing from other clients
    // lands inside the MULTI ... EXEC, and writes to a key are logged in
    // the order they ran.
    if let Some(aof) = aof {
        if !log.is_empty() {
            let mut batch = Vec::with_capacity(log.len() + 2);
            batch.push(vec![b"MULTI".to_vec()]);
            batch.append(&mut log);
            batch.push(vec![b"EXEC".to_vec()]);
            aof.feed_batch(current, &batch);
        }
    }
    drop(events);
    drop(keys);
    let pending = signals.pending();
    drop(shared);
    if pending {
        super::blocking::serve_ready(&mut db.lock(), db);
    }
    crate::stats::note_ran(start);
    Some(Frame::Array(replies))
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
    let current = client.db;
    let shared = db.shared();
    let store = shared.store(current).expect("the selected database exists");
    for key in &a[1..] {
        if client
            .tx
            .watched
            .iter()
            .any(|w| w.db == current && w.key == *key)
        {
            continue;
        }
        // Holding the key's stripe: no write to it is half done.
        let mut view = store.lock_stripes(StripeMask::of(stripe_of(key)));
        let version = shared.signals().watch(current, key);
        let deadline = view.get(key).and_then(|e| e.expires_at());
        drop(view);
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
    release_shared(db, &watched);
    Frame::ok()
}

/// Ends any transaction and watches (DISCARD, RESET, disconnect).
pub(super) fn clear(db: &Db, client: &mut Client) {
    client.tx.queued = None;
    client.tx.failed = false;
    unwatch(db, client);
}

/// Ends `watched` without taking the keyspace exclusively.
fn release_shared(db: &Db, watched: &[Watch]) {
    if watched.is_empty() {
        return;
    }
    let shared = db.shared();
    for w in watched {
        shared.signals().unwatch(w.db, &w.key);
    }
}

fn release(ks: &mut Keyspace, watched: &[Watch]) {
    for w in watched {
        ks.unwatch(w.db, &w.key);
    }
}

/// The watched keys of `client`, each with whether it has changed already
/// (an upgrade hands them over: versions mean nothing to another process).
pub(super) fn watches_for_handover(db: &Db, client: &Client) -> Vec<(usize, Vec<u8>, bool)> {
    if client.tx.watched.is_empty() {
        return Vec::new();
    }
    let shared = db.shared();
    let signals = shared.signals();
    let now = Instant::now();
    client
        .tx
        .watched
        .iter()
        .map(|w| {
            let changed = signals.watch_version(w.db, &w.key) != Some(w.version)
                || w.deadline.is_some_and(|t| t <= now);
            (w.db, w.key.clone(), changed)
        })
        .collect()
}

/// Watches `key` in database `index` for a connection handed over by an
/// upgrade; one that `changed` already makes `EXEC` fail, as it would have.
pub(super) fn restore_watch(
    db: &Db,
    client: &mut Client,
    index: usize,
    key: Vec<u8>,
    changed: bool,
) {
    let shared = db.shared();
    let Some(store) = shared.store(index) else {
        return;
    };
    let mut view = store.lock_stripes(StripeMask::of(stripe_of(&key)));
    let version = shared.signals().watch(index, &key);
    let deadline = view.get(&key).and_then(|e| e.expires_at());
    drop(view);
    client.tx.watched.push(Watch {
        db: index,
        version: if changed { u64::MAX } else { version },
        key,
        deadline,
    });
}
