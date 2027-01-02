//! Command dispatch and helpers shared by the per-type command modules.

/// Shorthand: return early with the error frame.
macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(frame) => return frame,
        }
    };
}
mod acl;
mod auth;
mod bitmap;
mod blocking;
mod clientcmd;
mod configcmd;
mod geo;
mod hash;
mod hyperloglog;
mod info;
mod introspect;
mod keys;
mod list;
mod memory;
pub mod meta;
mod multi;
mod persistence;
mod pubsub;
mod scan;
mod script;
mod server;
mod set;
mod sort;
mod stream;
mod string;
mod table;
mod xgroup;
mod zset;

#[cfg(test)]
mod tests;

use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use crate::db::{Db, Entry, Keys, Keyspace, StripeView, Value};
use crate::notify;
use crate::pubsub::Client;

/// What the connection should do after a command.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    Reply(Frame),
    /// Several replies to one command (e.g. one per channel for SUBSCRIBE).
    Replies(Vec<Frame>),
    /// Nothing to send (e.g. an empty inline line).
    Silent,
    /// Send the reply, then close the connection.
    Close(Frame),
    /// A blocking command found nothing: wait for the reply on `Wait`.
    Block(crate::block::Wait),
}

type Args = [Vec<u8>];

const ANY: usize = usize::MAX;

pub fn execute(frame: Frame, db: &Db, client: &mut Client) -> Outcome {
    match into_args(frame) {
        Ok(args) => execute_command(args, db, client),
        Err(reply) => Outcome::Reply(reply),
    }
}

/// Runs one command line given as its arguments (name first).
pub fn execute_command(mut args: Vec<Vec<u8>>, db: &Db, client: &mut Client) -> Outcome {
    execute_command_in(&mut args, db, client)
}

/// [`execute_command`] on arguments the caller keeps (and reuses: MULTI
/// takes them, leaving `args` empty; some commands rewrite them).
pub fn execute_command_in(args: &mut Vec<Vec<u8>>, db: &Db, client: &mut Client) -> Outcome {
    if args.is_empty() {
        return Outcome::Silent;
    }
    // The command is looked up once; what follows uses its index and its
    // precomputed uppercase name (an unknown command's is made here).
    let index = introspect::command_index(&args[0]);
    let typed_upper;
    let name: &[u8] = match index {
        Some(i) => introspect::upper_name(i),
        None => {
            typed_upper = args[0].to_ascii_uppercase();
            &typed_upper
        }
    };
    // Unknown commands and unknown subcommands are refused before they
    // run: no statistics, no slow log (as in the reference server).
    let slot = index.and_then(|i| introspect::slot_at(i, args));
    let slot_flags = slot.map_or(0, introspect::slot_flags);
    let queuing = client.tx.queued.is_some() && !multi::RUN_WHILE_QUEUING.contains(&name);
    let mut flags = 0;
    if slot_flags & introspect::READONLY != 0 {
        flags |= crate::stats::COUNT_READS;
    }
    if name != b"TOUCH" && client.info.no_touch.load(Ordering::Relaxed) {
        flags |= crate::stats::NO_TOUCH;
    }
    crate::stats::set_flags(flags);
    let outcome = execute_args(args, name, index, db, client);
    crate::stats::set_flags(0);
    // Timed from when the keyspace lock was taken (commands that don't
    // take it are too quick to time).
    let elapsed = crate::stats::take_ran().map_or(std::time::Duration::ZERO, |start| {
        std::time::Duration::from_nanos(crate::clock::mono_ns().saturating_sub(start))
    });

    let stats = db.stats();
    let error = match &outcome {
        Outcome::Reply(Frame::Error(e)) | Outcome::Close(Frame::Error(e)) => Some(e.as_str()),
        _ => None,
    };
    let counted = crate::stats::take_error_counted();
    if let Some(e) = error.filter(|_| !counted) {
        stats.record_error(e);
    }
    let result = match error {
        None => crate::stats::Result::Ok,
        Some(e) if queuing || is_rejection(e) => crate::stats::Result::Rejected,
        Some(_) => crate::stats::Result::Failed,
    };
    // A queued command counts when EXEC runs it.
    if slot.is_some() && !(queuing && error.is_none()) {
        stats.record(slot, elapsed, result);
        // Refused ones never ran (and queuing took the arguments of those
        // refused inside MULTI).
        if result != crate::stats::Result::Rejected
            && stats.is_slow(elapsed)
            && slot_flags & introspect::SKIP_SLOWLOG == 0
        {
            let name = client.info.name().unwrap_or_default();
            stats.log_slow(&redacted(args), elapsed, &client.info.addr, name);
        }
    }
    note_client_state(client, slot, crate::clients::now_ms());
    outcome
}

/// What to count of a command that ran for `nanos` inside `EXEC` or a
/// script. `slot` is that of the command as it was given, `a` its
/// arguments; `refused`: it didn't run.
fn inner_stats(
    slot: Option<usize>,
    a: &Args,
    nanos: u64,
    error: Option<&str>,
    refused: bool,
    db: &Db,
) -> crate::stats::Inner {
    use crate::stats::{InnerMore, Result};
    let elapsed = std::time::Duration::from_nanos(nanos);
    let slow = !refused
        && db.stats().is_slow(elapsed)
        && slot.is_some_and(|s| introspect::slot_flags(s) & introspect::SKIP_SLOWLOG == 0);
    let result = match error {
        _ if refused => Result::Rejected,
        Some(_) => Result::Failed,
        None => Result::Ok,
    };
    // A script's error may be counted already.
    let counted = crate::stats::take_error_counted();
    let error = error.filter(|_| !counted);
    crate::stats::Inner {
        slot,
        elapsed,
        result,
        more: (slow || error.is_some()).then(|| {
            Box::new(InnerMore {
                error: error.map(str::to_string),
                slow: slow.then(|| redacted(a).into_owned()),
            })
        }),
    }
}

/// Counts a command that ran inside `EXEC` or a script.
fn record_inner(inner: crate::stats::Inner, db: &Db, client: &Client) {
    let stats = db.stats();
    stats.record(inner.slot, inner.elapsed, inner.result);
    let Some(more) = inner.more else { return };
    if let Some(e) = &more.error {
        stats.record_error(e);
    }
    if let Some(args) = &more.slow {
        let name = client.info.name().unwrap_or_default();
        stats.log_slow(args, inner.elapsed, &client.info.addr, name);
    }
}

/// `a` as the slow log shows it: without the passwords an `ACL SETUSER`
/// holds.
fn redacted(a: &Args) -> std::borrow::Cow<'_, Args> {
    let mut shown = std::borrow::Cow::Borrowed(a);
    if a.first().is_some_and(|n| n.eq_ignore_ascii_case(b"ACL")) {
        for arg in shown.to_mut().iter_mut().skip(3) {
            *arg = b"(redacted)".to_vec();
        }
    }
    shown
}

/// Errors given before a command runs (it counts as rejected, not failed).
fn is_rejection(e: &str) -> bool {
    ["NOAUTH", "OOM", "MISCONF", "BUSY", "NOPERM"]
        .iter()
        .any(|code| e.split(' ').next() == Some(code))
        || e.starts_with("ERR wrong number of arguments")
        || e.starts_with("ERR Can't execute")
        || e.starts_with("EXECABORT Transaction discarded because of:")
}

/// Publishes what `CLIENT LIST` shows of this connection.
fn note_client_state(client: &Client, slot: Option<usize>, now_ms: u64) {
    let info = &client.info;
    info.after_command(slot, now_ms);
    info.db.store(client.db, Ordering::Relaxed);
    let multi = client.tx.queued.as_ref().map_or(-1, |q| q.len() as i64);
    info.multi.store(multi, Ordering::Relaxed);
    info.watch.store(client.tx.watched.len(), Ordering::Relaxed);
    let (sub, psub) = client.subscriptions();
    info.sub.store(sub, Ordering::Relaxed);
    info.psub.store(psub, Ordering::Relaxed);
    info.waiter
        .store(client.waiter.unwrap_or(0), Ordering::Relaxed);
}

/// Whether a `CLIENT PAUSE` in `mode` holds back the command line `frame`
/// from `client` (writes, and what may cause writes, in `WRITE` mode).
pub fn held_by_pause(mode: crate::clients::PauseMode, args: &[Vec<u8>], client: &Client) -> bool {
    if mode == crate::clients::PauseMode::All {
        return true;
    }
    let Some(name) = args.first() else {
        return false;
    };
    let name = name.to_ascii_uppercase();
    // Queued commands wait for EXEC, which is held if any of them writes.
    if client.tx.queued.is_some() {
        return name == b"EXEC"
            && client.tx.queued.as_ref().is_some_and(|q| {
                q.iter()
                    .any(|c| pause_holds(mode, &c[0].to_ascii_uppercase(), c))
            });
    }
    pause_holds(mode, &name, args)
}

/// Whether a pause in `mode` holds the command `name` (uppercase).
fn pause_holds(mode: crate::clients::PauseMode, name: &[u8], args: &[Vec<u8>]) -> bool {
    // An upgrade has sent the scripts already: these run in the new
    // process. What `EVAL_RO` adds meanwhile is lost, which the cache may
    // do to it at any time.
    let scripts = mode == crate::clients::PauseMode::Upgrade
        && name == b"SCRIPT"
        && args.get(1).is_some_and(|sub| {
            sub.eq_ignore_ascii_case(b"LOAD") || sub.eq_ignore_ascii_case(b"FLUSH")
        });
    scripts || pause_writes(name)
}

fn pause_writes(name: &[u8]) -> bool {
    may_write(name) || matches!(name, b"EVAL" | b"EVALSHA" | b"PUBLISH")
}

/// Number of statistics slots: commands and their subcommands.
pub fn stat_slots() -> usize {
    introspect::slots()
}

/// The lowercase name (`get`, `client|list`) of a statistics slot.
pub fn command_name(slot: usize) -> &'static str {
    introspect::slot_meta(slot).name
}

/// Parses a decimal integer argument the way commands do.
pub fn parse_int(raw: &[u8]) -> Option<i64> {
    parse_i64(raw)
}

/// Runs the command `name` (uppercase) found at `index` (`None`: unknown).
fn execute_args(
    args: &mut Vec<Vec<u8>>,
    name: &[u8],
    index: Option<usize>,
    db: &Db,
    client: &mut Client,
) -> Outcome {
    let flags = index.map_or(CONNECTION, command_flags);
    if flags & CONNECTION != 0 && name == b"QUIT" {
        return Outcome::Close(Frame::ok());
    }
    if !client.authenticated && !auth::NO_AUTH.contains(&name) {
        return Outcome::Reply(auth::refuse(name, args));
    }
    if !client.user.is_unrestricted() {
        if let Some(reply) = index.and_then(|i| acl::enforce(name, i, args, db, client)) {
            return Outcome::Reply(reply);
        }
    }
    if let Some(outcome) = wait_for_script(name, args, db) {
        return outcome;
    }
    if let Some(reply) = enforce_maxmemory(name, db, client) {
        return Outcome::Reply(reply);
    }
    // Inside MULTI, everything but the transaction commands is queued (as
    // typed: relative expiries are resolved when EXEC runs them).
    if client.tx.queued.is_some() && !multi::RUN_WHILE_QUEUING.contains(&name) {
        return Outcome::Reply(multi::queue(client, name, std::mem::take(args)));
    }
    // Normalizing may rename the command (SETEX becomes SET).
    let (name, index, flags) = match (flags & RELATIVE_EXPIRY != 0)
        .then(|| normalize_relative_expiry(args, name))
        .flatten()
    {
        Some(renamed) => {
            let index = introspect::command_index(renamed);
            (renamed, index, index.map_or(CONNECTION, command_flags))
        }
        None => (name, index, flags),
    };
    let a = &args[..];

    // Connection-scoped commands: they don't touch the keyspace.
    if client.in_subscriber_mode() && !client.resp3() {
        if !pubsub::ALLOWED_WHILE_SUBSCRIBED.contains(&name) {
            return Outcome::Reply(pubsub::not_allowed_while_subscribed(name));
        }
        if name == b"PING" {
            return Outcome::Reply(arity(a, 1, 2, pubsub::ping_subscribed));
        }
    }
    if flags & CONNECTION != 0 {
        if let Some(outcome) = run_connection(name, a, db, client) {
            return outcome;
        }
    }
    execute_keyspace(name, index, a, db, client)
}

/// The commands of [`CONNECTION`] that act on the connection itself, or
/// `None` for the rest.
fn run_connection(name: &[u8], a: &Args, db: &Db, client: &mut Client) -> Option<Outcome> {
    Some(match name {
        b"SUBSCRIBE" => pubsub::subscribe(client, a, false),
        b"PSUBSCRIBE" => pubsub::subscribe(client, a, true),
        b"UNSUBSCRIBE" => pubsub::unsubscribe(client, a, false),
        b"PUNSUBSCRIBE" => pubsub::unsubscribe(client, a, true),
        b"PUBLISH" => Outcome::Reply(arity(a, 3, 3, |a| pubsub::publish(db.hub(), a))),
        b"PUBSUB" => Outcome::Reply(arity(a, 2, ANY, |a| pubsub::pubsub(db.hub(), a))),
        b"RESET" => {
            multi::clear(db, client);
            auth::become_default(client, &db.persistence().live);
            client.info.set_name(None);
            client.info.no_touch.store(false, Ordering::Relaxed);
            client.info.no_evict.store(false, Ordering::Relaxed);
            Outcome::Reply(arity(a, 1, 1, |_| pubsub::reset(client)))
        }
        b"CLIENT" => clientcmd::client(a, db, client, None),
        b"MULTI" => Outcome::Reply(arity(a, 1, 1, |_| multi::multi(client))),
        b"EXEC" => Outcome::Reply(arity(a, 1, 1, |_| multi::exec(db, client))),
        b"DISCARD" => Outcome::Reply(arity(a, 1, 1, |_| multi::discard(db, client))),
        b"WATCH" => Outcome::Reply(arity(a, 2, ANY, |a| multi::watch(db, client, a))),
        b"UNWATCH" => Outcome::Reply(arity(a, 1, 1, |_| multi::unwatch(db, client))),
        _ => return None,
    })
}

/// The names [`run_connection`] (and `QUIT`) handle: [`CONNECTION`].
const CONNECTION_COMMANDS: &[&[u8]] = &[
    b"QUIT",
    b"SUBSCRIBE",
    b"PSUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"PUBLISH",
    b"PUBSUB",
    b"RESET",
    b"CLIENT",
    b"MULTI",
    b"EXEC",
    b"DISCARD",
    b"WATCH",
    b"UNWATCH",
];

/// Commands that work on keys: on the shared path if they can, else with
/// the keyspace locked.
fn execute_keyspace(
    name: &[u8],
    index: Option<usize>,
    a: &Args,
    db: &Db,
    client: &mut Client,
) -> Outcome {
    let p = db.persistence();
    if p.aof().is_some_and(|aof| aof.is_write_failing()) && may_write(name) {
        return Outcome::Reply(Frame::error(
            "MISCONF Errors writing to the AOF file; write commands are disabled until it recovers",
        ));
    }
    if let Some(reply) = index.and_then(|i| run_shared(name, i, a, db, client)) {
        return Outcome::Reply(reply);
    }
    if matches!(name, b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO") {
        if let Some(reply) = script::eval_shared(name, a, db, client) {
            return Outcome::Reply(reply);
        }
    }
    let mut ks = db.lock();
    let start = crate::clock::mono_ns();
    let outcome = if blocking::blocks(name, a) {
        blocking::start(name, a, &mut ks, db, client)
    } else {
        Outcome::Reply(run_locked(name, a, &mut ks, db, client))
    };
    blocking::serve_ready(&mut ks, db);
    crate::stats::note_ran(start);
    outcome
}

/// While other clients' scripts run: `SCRIPT KILL` and `SHUTDOWN NOSAVE`
/// act at once; while one of them is slow, anything else waits for it, or
/// gets `BUSY` once it has run for too long.
fn wait_for_script(name: &[u8], a: &Args, db: &Db) -> Option<Outcome> {
    let control = db.script_control();
    if !control.running() {
        return None;
    }
    if name == b"SCRIPT" && a.len() == 2 && a[1].eq_ignore_ascii_case(b"KILL") {
        return Some(Outcome::Reply(match control.kill() {
            Ok(()) => Frame::ok(),
            Err(e) => Frame::error(e),
        }));
    }
    if name == b"SHUTDOWN" && a.get(1).is_some_and(|m| m.eq_ignore_ascii_case(b"NOSAVE")) {
        eprintln!("SHUTDOWN NOSAVE while a script was running: exiting without saving");
        crate::server::remove_exit_files();
        std::process::exit(0);
    }
    // Most scripts take microseconds: wait for those on the keyspace lock
    // like for any other command. Only a slow one is worth handing this
    // runtime thread over for.
    if !control.slow() {
        return None;
    }
    let threshold = std::time::Duration::from_millis(db.persistence().live.busy_reply_threshold());
    let wait = || {
        loop {
            let busy = control.busy_for();
            // Quick scripts (others may run all the time) don't hold us.
            if busy < crate::script::RELEASE_AFTER {
                return None;
            }
            if busy >= threshold {
                return Some(Outcome::Reply(Frame::error(
                    "BUSY NameoKV is busy running a script. You can only call SCRIPT KILL or \
                     SHUTDOWN NOSAVE.",
                )));
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    // Don't hold up the other connections on this worker thread.
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if multi_thread {
        tokio::task::block_in_place(wait)
    } else {
        wait()
    }
}

/// Above `maxmemory`, evicts keys per the policy. If that can't bring
/// memory under the limit, commands that may grow it are refused with
/// `OOM` (a queued one fails its transaction; an `EXEC` holding one is
/// discarded).
fn enforce_maxmemory(name: &[u8], db: &Db, client: &mut Client) -> Option<Frame> {
    let live = &db.persistence().live;
    if !crate::evict::over_limit(live) {
        return None;
    }
    // Keys must not change while clients are paused.
    if db.hub().clients.paused().is_some() {
        return None;
    }
    let freed = memory::make_room(&mut db.lock(), db, |_| crate::evict::over_limit(live));
    if freed {
        return None;
    }
    let queuing = client.tx.queued.is_some();
    if name == b"EXEC" && queuing {
        let denied = client.tx.queued.as_ref().is_some_and(|q| {
            q.iter()
                .any(|c| crate::evict::deny_oom(&c[0].to_ascii_uppercase()))
        });
        if denied {
            multi::discard(db, client);
            return Some(Frame::error(
                "EXECABORT Transaction discarded because of: OOM command not allowed when used \
                 memory > 'maxmemory'.",
            ));
        }
        return None;
    }
    if !crate::evict::deny_oom(name) {
        return None;
    }
    if queuing {
        client.tx.failed = true;
    }
    Some(memory::oom())
}

/// Cleans up after a connection closes.
pub fn disconnect(db: &Db, client: &mut Client) {
    multi::clear(db, client);
    if let Some(id) = client.waiter {
        blocking::cancel(db, client, id);
    }
}

/// What an upgrade hands over of `client` besides its socket: its
/// state, and `input`, received and not run yet.
pub fn session_of(db: &Db, client: &Client, input: Vec<u8>) -> crate::upgrade::Session {
    let info = &client.info;
    let (lib_name, lib_ver) = info.lib();
    crate::upgrade::Session {
        unix: false,
        db: client.db,
        authenticated: client.authenticated,
        user: client.user.name.clone(),
        resp3: client.resp3(),
        name: info.name(),
        lib_name,
        lib_ver,
        no_evict: info.no_evict.load(Ordering::Relaxed),
        no_touch: info.no_touch.load(Ordering::Relaxed),
        multi: client.tx.queued.clone(),
        multi_failed: client.tx.failed,
        watched: multi::watches_for_handover(db, client),
        channels: client.subscribed_channels(),
        patterns: client.subscribed_patterns(),
        input,
    }
}

/// Gives a connection handed over by an upgrade the state it had;
/// returns the input it still has to run.
pub fn restore_session(db: &Db, client: &mut Client, s: crate::upgrade::Session) -> Vec<u8> {
    let info = std::sync::Arc::clone(&client.info);
    client.db =
        s.db.min(db.persistence().config.databases.saturating_sub(1));
    client.authenticated = s.authenticated;
    match db.persistence().live.acl().get(&s.user) {
        Some(user) => acl::become_user(client, user),
        None => {
            // Made with ACL SETUSER and never saved.
            eprintln!(
                "upgrade: closing a connection of user '{}', who is in neither the config nor \
                 the ACL file",
                String::from_utf8_lossy(&s.user)
            );
            client.authenticated = false;
            info.kill();
        }
    }
    info.resp3.store(s.resp3, Ordering::Relaxed);
    info.set_name(s.name);
    info.set_lib(s.lib_name, s.lib_ver);
    info.no_evict.store(s.no_evict, Ordering::Relaxed);
    info.no_touch.store(s.no_touch, Ordering::Relaxed);
    for (index, key, changed) in s.watched {
        multi::restore_watch(db, client, index, key, changed);
    }
    client.tx.queued = s.multi;
    client.tx.failed = s.multi_failed;
    for channel in &s.channels {
        client.subscribe(channel);
    }
    for pattern in &s.patterns {
        client.psubscribe(pattern);
    }
    note_client_state(client, None, crate::clients::now_ms());
    s.input
}

pub use auth::{become_default, starts_authenticated};
pub use blocking::cancel;
pub use introspect::{is_absent, slots_in_category, slots_of};

/// Commands logged and counted as writes themselves.
fn is_write(name: &[u8]) -> bool {
    WRITE_COMMANDS.contains(&name)
}

/// Commands that may change data: the writes, plus the pops, which write
/// by running a plain write command.
fn may_write(name: &[u8]) -> bool {
    is_write(name) || blocking::POPS.contains(&name)
}

/// Runs a command against the keyspace (whose lock the caller holds), then
/// counts and logs it if it wrote. `EXEC` calls this for each queued command.
fn run_locked(name: &[u8], a: &Args, ks: &mut Keyspace, db: &Db, client: &mut Client) -> Frame {
    let p = db.persistence();
    let current = client.db;
    let _events = db.notify_scope(current);

    // Commands that see every database, and connection commands that may
    // be queued in a transaction.
    #[rustfmt::skip]
    let keyspace_reply = match name {
        b"PUBLISH" => Some(arity(a, 3, 3, |a| pubsub::publish(db.hub(), a))),
        b"PUBSUB" => Some(arity(a, 2, ANY, |a| pubsub::pubsub(db.hub(), a))),
        b"CLIENT" => Some(match clientcmd::client(a, db, client, Some(&mut *ks)) {
            Outcome::Reply(f) | Outcome::Close(f) => f,
            _ => Frame::ok(),
        }),
        b"ACL" => Some(arity(a, 2, ANY, |a| acl::acl(a, db, client))),
        b"AUTH" => Some(arity(a, 2, ANY, |a| auth::auth(client, &p.live, a))),
        b"HELLO" => Some(arity(a, 1, ANY, |a| auth::hello(client, &p.live, a))),
        b"SELECT" => Some(arity(a, 2, 2, |a| server::select(ks, client, a))),
        b"MOVE" => Some(arity(a, 3, 3, |a| keys::move_key(ks, current, a))),
        b"SWAPDB" => Some(arity(a, 3, 3, |a| keys::swapdb(ks, a))),
        b"FLUSHALL" => Some(arity(a, 1, 2, |_| { ks.clear(); Frame::ok() })),
        b"INFO" => Some(info::info(a, db, ks)),
        b"SLOWLOG" => Some(arity(a, 2, ANY, |a| db.stats().slowlog_command(a))),
        b"CONFIG" => Some(arity(a, 2, ANY, |a| configcmd::config(a, db, ks))),
        b"MEMORY" => Some(arity(a, 2, ANY, |a| memory::memory(ks, current, a))),
        b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" => Some(arity(a, 3, ANY, |a| script::eval(name, a, ks, db, client))),
        b"SCRIPT" => Some(arity(a, 2, ANY, |a| script::script(db, a))),
        b"SAVE" => Some(arity(a, 1, 1, |_| persistence::save(ks, p))),
        b"BGSAVE" => Some(arity(a, 1, 2, |_| persistence::bgsave(ks, p))),
        b"SHUTDOWN" => Some(arity(a, 1, 2, |a| persistence::shutdown(ks, p, a))),
        b"BGREWRITEAOF" => Some(arity(a, 1, 1, |_| persistence::bgrewriteaof(ks, p))),
        // Pops that may block run without blocking here (in EXEC).
        b"BLPOP" | b"BRPOP" => Some(arity(a, 3, ANY, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        b"BZPOPMIN" | b"BZPOPMAX" => Some(arity(a, 3, ANY, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        b"BLMOVE" => Some(arity(a, 6, 6, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        b"BRPOPLPUSH" => Some(arity(a, 4, 4, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        b"BLMPOP" | b"BZMPOP" => Some(arity(a, 5, ANY, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        b"LMPOP" | b"ZMPOP" => Some(arity(a, 4, ANY, |a| blocking::run_nonblocking(name, a, ks, db, client))),
        _ => None,
    };
    let reply = match keyspace_reply {
        Some(reply) => reply,
        None => dispatch(name, a, ks.db(current), p),
    };
    if is_write(name) {
        note_locked_write(name, a, &reply, ks, db, client);
    }
    reply
}

/// After a write command ran with the keyspace held exclusively: counts
/// and logs it if it succeeded, and tells `WATCH` about its keys.
fn note_locked_write(
    name: &[u8],
    a: &Args,
    reply: &Frame,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
) {
    if !wrote(name, a, reply) {
        return;
    }
    let p = db.persistence();
    let current = client.db;
    p.record_write();
    touch_written_keys(ks, current, name, a);
    if let Some(aof) = p.aof() {
        for entry in aof_entries(name, a, reply) {
            // A script's writes are logged as one transaction.
            if client.script_multi == Some(false) {
                aof.feed(current, &[b"MULTI".to_vec()]);
                client.script_multi = Some(true);
            }
            // Still under the keyspace lock: the log order must be the
            // execution order.
            aof.feed(current, &entry);
        }
    }
}

/// Commands of [`dispatch`] that can't run with the keyspace held shared:
/// they need the whole database, or more than its keys.
const NEEDS_WHOLE_DB: &[&[u8]] = &[
    // BY and GET read keys named by the elements.
    b"SORT",
    b"SORT_RO",
    // They may store into a key of their options.
    b"GEORADIUS",
    b"GEORADIUSBYMEMBER",
    b"GEOSEARCHSTORE",
    b"DBSIZE",
    b"FLUSHDB",
    b"KEYS",
    b"SCAN",
    b"RANDOMKEY",
    b"WAIT",
    b"WAITAOF",
    b"COMMAND",
];

/// Whether `name` runs in [`dispatch`] (not among the keyspace-wide
/// commands [`run_locked`] handles itself) on the keys named in its
/// arguments only.
fn runs_shared(name: &[u8]) -> bool {
    !NEEDS_WHOLE_DB.contains(&name)
        && !KEYSPACE_WIDE.contains(&name)
        && !blocking::BLOCKING.contains(&name)
}

/// Commands [`run_locked`] handles itself, before [`dispatch`].
const KEYSPACE_WIDE: &[&[u8]] = &[
    b"ACL",
    b"PUBLISH",
    b"PUBSUB",
    b"CLIENT",
    b"AUTH",
    b"HELLO",
    b"SELECT",
    b"MOVE",
    b"SWAPDB",
    b"FLUSHALL",
    b"INFO",
    b"SLOWLOG",
    b"CONFIG",
    b"MEMORY",
    b"EVAL",
    b"EVALSHA",
    b"EVAL_RO",
    b"EVALSHA_RO",
    b"SCRIPT",
    b"SAVE",
    b"BGSAVE",
    b"SHUTDOWN",
    b"BGREWRITEAOF",
    b"BLPOP",
    b"BRPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"BLMOVE",
    b"BRPOPLPUSH",
    b"BLMPOP",
    b"BZMPOP",
    b"LMPOP",
    b"ZMPOP",
];

/// Runs a command with the keyspace held shared, locking only the stripes
/// of its keys, so commands on other keys run at the same time. `None` if
/// the command needs the keyspace exclusively ([`run_locked`]).
/// `index`: the command's [`introspect::command_index`].
fn run_shared(name: &[u8], index: usize, a: &Args, db: &Db, client: &mut Client) -> Option<Frame> {
    let flags = command_flags(index);
    if flags & SHARED == 0 || (matches!(name, b"XREAD" | b"XREADGROUP") && stream::read_blocks(a)) {
        return None;
    }
    let mask = introspect::stripe_mask(index, a)?;
    let p = db.persistence();
    let current = client.db;
    let shared = db.shared();
    let store = shared.store(current)?;
    let start = crate::clock::mono_ns();
    let signals = shared.signals();
    // Everything that needs the stripes held; it may run on the thread
    // that holds a single stripe when this one finds it taken
    // (`Store::with_stripe`), so it uses nothing of the client's.
    let read_flags = crate::stats::flags();
    let locked = |keys: &mut StripeView| {
        // Published while the stripes are held: a key's events go out in
        // the order of its changes.
        let _events = db.notify_scope(current);
        let outer_flags = crate::stats::flags();
        crate::stats::set_flags(read_flags);
        crate::clock::begin_command();
        let reply = dispatch(name, a, keys, p);
        crate::clock::end_command();
        crate::stats::set_flags(outer_flags);
        if flags & WRITE != 0 && wrote(name, a, &reply) {
            p.record_write();
            touched_keys(name, a, |k| signals.touch(current, k));
            if let Some(aof) = p.aof() {
                for entry in aof_entries(name, a, &reply) {
                    // Still holding the key's stripe: writes to one key are
                    // logged in the order they ran (other keys' order
                    // doesn't change what replay builds).
                    aof.feed(current, &entry);
                }
            }
        }
        reply
    };
    let reply = if mask.len() == 1 {
        let mut reply = None;
        let i = mask.iter().next().expect("one stripe");
        store.with_stripe(i, |keys| reply = Some(locked(keys)));
        reply.expect("the stripe's command ran")
    } else {
        locked(&mut store.lock_stripes(mask))
    };
    let pending = shared.signals().pending();
    drop(shared);
    if pending {
        blocking::serve_ready(&mut db.lock(), db);
    }
    crate::stats::note_ran(start);
    Some(reply)
}

/// [`command_flags`] bit: runs with the keyspace held shared ([`run_shared`]).
const SHARED: u8 = 1;
/// [`command_flags`] bit: a write ([`is_write`]).
const WRITE: u8 = 2;
/// [`command_flags`] bit: acts on the connection ([`run_connection`], `QUIT`).
const CONNECTION: u8 = 4;
/// [`command_flags`] bit: may be rewritten by [`normalize_relative_expiry`].
const RELATIVE_EXPIRY: u8 = 8;

/// What the per-command checks would find for the command at `index`
/// ([`introspect::command_index`]), computed once: they compare names, and
/// this runs for every command.
fn command_flags(index: usize) -> u8 {
    static FLAGS: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    FLAGS.get_or_init(|| {
        (0..introspect::commands())
            .map(|i| {
                let m = introspect::meta_at(i);
                let name = m.name.to_ascii_uppercase();
                let name = name.as_bytes();
                let shared = runs_shared(name) && m.subs.is_empty();
                (shared as u8 * SHARED)
                    | (is_write(name) as u8 * WRITE)
                    | (CONNECTION_COMMANDS.contains(&name) as u8 * CONNECTION)
                    | (RELATIVE_EXPIRY_COMMANDS.contains(&name) as u8 * RELATIVE_EXPIRY)
            })
            .collect()
    })[index]
}

/// Calls `f` with each key a successful write in the current database may
/// have changed (for the commands [`run_shared`] runs). Scripts on the
/// shared path rely on it to save the old values they may have to put
/// back, so it must name every key a write can change.
fn written_keys(name: &[u8], a: &Args, mut f: impl FnMut(&[u8])) {
    match name {
        b"MSET" | b"MSETNX" => a[1..].iter().step_by(2).for_each(|k| f(k)),
        b"MSETEX" => {
            if let Some(n) = string::msetex_numkeys(a) {
                let end = n.saturating_mul(2).saturating_add(2).min(a.len());
                a[2..end].iter().step_by(2).for_each(|k| f(k));
            }
        }
        b"DEL" | b"UNLINK" => a[1..].iter().for_each(|k| f(k)),
        b"RENAME" | b"RENAMENX" | b"SMOVE" | b"LMOVE" | b"RPOPLPUSH" => {
            f(&a[1]);
            f(&a[2]);
        }
        b"COPY" => f(&a[2]),
        b"GEOSEARCHSTORE" => f(&a[1]),
        // Only a SORT or GEORADIUS that stores writes, and only its
        // destination.
        b"GEORADIUS" | b"GEORADIUSBYMEMBER" => {
            let store = a.iter().enumerate().skip(2).rev().find_map(|(i, w)| {
                (w.eq_ignore_ascii_case(b"STORE") || w.eq_ignore_ascii_case(b"STOREDIST"))
                    .then(|| a.get(i + 1))
                    .flatten()
            });
            if let Some(dest) = store {
                f(dest);
            }
        }
        b"SORT" => {
            let store = a
                .iter()
                .rposition(|w| w.eq_ignore_ascii_case(b"STORE"))
                .and_then(|i| a.get(i + 1));
            if let Some(dest) = store {
                f(dest);
            }
        }
        b"XGROUP" => {
            if let Some(key) = a.get(2) {
                f(key);
            }
        }
        b"XREADGROUP" => {
            if let Ok(r) = stream::parse_read(a) {
                r.keys(a).iter().for_each(|k| f(k));
            }
        }
        b"BITOP" => {
            if let Some(dest) = a.get(2) {
                f(dest);
            }
        }
        _ => {
            if let Some(key) = a.get(1) {
                f(key);
            }
        }
    }
}

/// The keys of a write that `WATCH` and blocked clients hear about: those
/// of [`written_keys`], except that a group read (`XREADGROUP`) changes
/// only its group's bookkeeping, as upstream, which doesn't count. (A
/// blocked group reader is served by running it again, so it must not
/// wake itself either.)
fn touched_keys(name: &[u8], a: &Args, f: impl FnMut(&[u8])) {
    if name != b"XREADGROUP" {
        written_keys(name, a, f);
    }
}

/// Whether a write command that replied `reply` counts as a write: it is
/// then counted, logged and seen by `WATCH`. Not if it failed, only read,
/// or is an `EXPIRE` that changed nothing (no such key, or its `NX`, `XX`,
/// `GT` or `LT` condition wasn't met).
fn wrote(name: &[u8], a: &Args, reply: &Frame) -> bool {
    match (name, reply) {
        (_, Frame::Error(_)) => false,
        (b"EXPIRE" | b"PEXPIRE" | b"EXPIREAT" | b"PEXPIREAT", Frame::Integer(0)) => false,
        // Nothing set or deleted.
        (b"MSETEX" | b"DELEX", Frame::Integer(0)) => false,
        // No field's deadline changed.
        (
            b"HEXPIRE" | b"HPEXPIRE" | b"HEXPIREAT" | b"HPEXPIREAT" | b"HPERSIST",
            Frame::Array(items),
        ) => items
            .iter()
            .any(|i| matches!(i, Frame::Integer(1) | Frame::Integer(2))),
        _ => !is_plain_read(name, a),
    }
}

/// Write commands that, called this way, only read: `HGETEX` without an
/// expiry option and `BITFIELD` with only `GET`s. They aren't counted,
/// logged or seen by `WATCH` as writes.
fn is_plain_read(name: &[u8], a: &Args) -> bool {
    let has = |words: &[&[u8]]| {
        a[2..]
            .iter()
            .any(|o| words.iter().any(|w| o.eq_ignore_ascii_case(w)))
    };
    match name {
        b"HGETEX" => !has(&[b"EX", b"PX", b"EXAT", b"PXAT", b"PERSIST"]),
        b"SORT" => !has(&[b"STORE"]),
        b"GEORADIUS" | b"GEORADIUSBYMEMBER" => !has(&[b"STORE", b"STOREDIST"]),
        b"BITFIELD" => !has(&[b"SET", b"INCRBY"]),
        b"XGROUP" => a[1].eq_ignore_ascii_case(b"HELP"),
        _ => false,
    }
}

/// Tells `WATCH` which keys a successful write may have changed.
fn touch_written_keys(ks: &mut Keyspace, db: usize, name: &[u8], a: &Args) {
    let db_arg = |raw: &[u8]| parse_i64(raw).and_then(|n| usize::try_from(n).ok());
    match name {
        b"FLUSHALL" => ks.touch_db(None),
        b"FLUSHDB" => ks.touch_db(Some(db)),
        b"SWAPDB" => {
            for raw in &a[1..3] {
                if let Some(n) = db_arg(raw) {
                    ks.touch_db(Some(n));
                }
            }
        }
        b"MOVE" => {
            ks.touch(db, &a[1]);
            if let Some(n) = db_arg(&a[2]) {
                ks.touch(n, &a[1]);
            }
        }
        _ => touched_keys(name, a, |k| ks.touch(db, k)),
    }
}

/// Runs a command that works on a single database.
fn dispatch(
    name: &[u8],
    a: &Args,
    s: &mut dyn Keys,
    p: &std::sync::Arc<crate::persist::Persistence>,
) -> Frame {
    use zset::{By, SetOp};
    #[rustfmt::skip]
    let reply = match name {
        // connection / server
        b"PING" => arity(a, 1, 2, server::ping),
        b"ECHO" => arity(a, 2, 2, |a| Frame::bulk(a[1].clone())),
        b"COMMAND" => introspect::command(a),
        b"TIME" => arity(a, 1, 1, |_| introspect::time()),
        b"DBSIZE" => arity(a, 1, 1, |_| Frame::Integer(s.store().len() as i64)),
        b"FLUSHDB" => arity(a, 1, 2, |_| { s.store().clear(); Frame::ok() }),
        b"LASTSAVE" => arity(a, 1, 1, |_| persistence::lastsave(p)),

        // strings
        b"GET" => arity(a, 2, 2, |a| string::get(s, a)),
        b"SET" => arity(a, 3, ANY, |a| string::set(s, a)),
        b"MGET" => arity(a, 2, ANY, |a| string::mget(s, a)),
        b"MSET" => arity(a, 3, ANY, |a| string::mset(s, a)),
        b"APPEND" => arity(a, 3, 3, |a| string::append(s, a)),
        b"STRLEN" => arity(a, 2, 2, |a| string::strlen(s, a)),
        b"INCR" => arity(a, 2, 2, |a| string::incr_by(s, &a[1], 1)),
        b"DECR" => arity(a, 2, 2, |a| string::incr_by(s, &a[1], -1)),
        b"INCRBY" => arity(a, 3, 3, |a| string::incrby(s, a, false)),
        b"DECRBY" => arity(a, 3, 3, |a| string::incrby(s, a, true)),
        b"INCRBYFLOAT" => arity(a, 3, 3, |a| string::incrbyfloat(s, a)),
        b"GETSET" => arity(a, 3, 3, |a| string::getset(s, a)),
        b"GETDEL" => arity(a, 2, 2, |a| string::getdel(s, a)),
        b"GETEX" => arity(a, 2, 4, |a| string::getex(s, a)),
        b"SETNX" => arity(a, 3, 3, |a| string::setnx(s, a)),
        b"SETEX" => arity(a, 4, 4, |a| string::setex(s, a, 1000)),
        b"PSETEX" => arity(a, 4, 4, |a| string::setex(s, a, 1)),
        b"MSETNX" => arity(a, 3, ANY, |a| string::msetnx(s, a)),
        b"MSETEX" => arity(a, 4, ANY, |a| string::msetex(s, a)),
        b"DELEX" => arity(a, 2, ANY, |a| string::delex(s, a)),
        b"DIGEST" => arity(a, 2, 2, |a| string::digest(s, a)),
        b"LCS" => arity(a, 3, ANY, |a| string::lcs(s, a)),
        b"SETRANGE" => arity(a, 4, 4, |a| string::setrange(s, a)),
        b"GETRANGE" | b"SUBSTR" => arity(a, 4, 4, |a| string::getrange(s, a)),

        // HyperLogLog
        b"PFADD" => arity(a, 2, ANY, |a| hyperloglog::pfadd(s, a)),
        b"PFCOUNT" => arity(a, 2, ANY, |a| hyperloglog::pfcount(s, a)),
        b"PFMERGE" => arity(a, 2, ANY, |a| hyperloglog::pfmerge(s, a)),

        // bitmaps
        b"SETBIT" => arity(a, 4, 4, |a| bitmap::setbit(s, a)),
        b"GETBIT" => arity(a, 3, 3, |a| bitmap::getbit(s, a)),
        b"BITCOUNT" => arity(a, 2, ANY, |a| bitmap::bitcount(s, a)),
        b"BITPOS" => arity(a, 3, ANY, |a| bitmap::bitpos(s, a)),
        b"BITOP" => arity(a, 4, ANY, |a| bitmap::bitop(s, a)),
        b"BITFIELD" => arity(a, 2, ANY, |a| bitmap::bitfield(s, a, false)),
        b"BITFIELD_RO" => arity(a, 2, ANY, |a| bitmap::bitfield(s, a, true)),

        // keys
        b"DEL" | b"UNLINK" => arity(a, 2, ANY, |a| keys::del(s, a)),
        b"EXISTS" => arity(a, 2, ANY, |a| keys::exists(s, a)),
        b"TYPE" => arity(a, 2, 2, |a| keys::type_of(s, a)),
        b"KEYS" => arity(a, 2, 2, |a| keys::keys(s, a)),
        b"EXPIRE" => arity(a, 3, ANY, |a| keys::expire(s, a, 1000, unix_ms())),
        b"PEXPIRE" => arity(a, 3, ANY, |a| keys::expire(s, a, 1, unix_ms())),
        b"EXPIREAT" => arity(a, 3, ANY, |a| keys::expire(s, a, 1000, 0)),
        b"PEXPIREAT" => arity(a, 3, ANY, |a| keys::expire(s, a, 1, 0)),
        b"EXPIRETIME" => arity(a, 2, 2, |a| keys::expire_time(s, a, 1000)),
        b"PEXPIRETIME" => arity(a, 2, 2, |a| keys::expire_time(s, a, 1)),
        b"TTL" => arity(a, 2, 2, |a| keys::ttl(s, a, 1000)),
        b"PTTL" => arity(a, 2, 2, |a| keys::ttl(s, a, 1)),
        b"PERSIST" => arity(a, 2, 2, |a| keys::persist(s, a)),
        b"SCAN" => arity(a, 2, ANY, |a| scan::scan(s, a)),
        b"RANDOMKEY" => arity(a, 1, 1, |_| scan::randomkey(s)),
        b"TOUCH" => arity(a, 2, ANY, |a| keys::exists(s, a)),
        b"OBJECT" => arity(a, 2, ANY, |a| keys::object(s, a)),
        b"HSCAN" => arity(a, 3, ANY, |a| scan::hscan(s, a)),
        b"SORT" => arity(a, 2, ANY, |a| sort::sort(s, a, false)),
        b"SORT_RO" => arity(a, 2, ANY, |a| sort::sort(s, a, true)),
        b"SSCAN" => arity(a, 3, ANY, |a| scan::sscan(s, a)),
        b"ZSCAN" => arity(a, 3, ANY, |a| scan::zscan(s, a)),
        b"RENAME" => arity(a, 3, 3, |a| keys::rename(s, a, false)),
        b"RENAMENX" => arity(a, 3, 3, |a| keys::rename(s, a, true)),
        b"COPY" => arity(a, 3, ANY, |a| keys::copy(s, a)),
        b"DUMP" => arity(a, 2, 2, |a| keys::dump(s, a)),
        b"RESTORE" => arity(a, 4, ANY, |a| keys::restore(s, a)),
        b"WAIT" => arity(a, 3, 3, server::wait),
        b"WAITAOF" => arity(a, 4, 4, |a| server::waitaof(p, a)),

        // hashes
        b"HSET" => arity(a, 4, ANY, |a| hash::hset(s, a, false)),
        b"HMSET" => arity(a, 4, ANY, |a| hash::hset(s, a, true)),
        b"HSETNX" => arity(a, 4, 4, |a| hash::hsetnx(s, a)),
        b"HSETEX" => arity(a, 6, ANY, |a| hash::hsetex(s, a)),
        b"HGET" => arity(a, 3, 3, |a| hash::hget(s, a)),
        b"HMGET" => arity(a, 3, ANY, |a| hash::hmget(s, a)),
        b"HDEL" => arity(a, 3, ANY, |a| hash::hdel(s, a)),
        b"HEXISTS" => arity(a, 3, 3, |a| hash::hexists(s, a)),
        b"HLEN" => arity(a, 2, 2, |a| hash::hlen(s, a)),
        b"HSTRLEN" => arity(a, 3, 3, |a| hash::hstrlen(s, a)),
        b"HKEYS" => arity(a, 2, 2, |a| hash::hgetall(s, a, true, false)),
        b"HVALS" => arity(a, 2, 2, |a| hash::hgetall(s, a, false, true)),
        b"HGETALL" => arity(a, 2, 2, |a| hash::hgetall(s, a, true, true)),
        b"HINCRBY" => arity(a, 4, 4, |a| hash::hincrby(s, a)),
        b"HINCRBYFLOAT" => arity(a, 4, 4, |a| hash::hincrbyfloat(s, a)),
        b"HGETDEL" => arity(a, 5, ANY, |a| hash::hgetdel(s, a)),
        b"HGETEX" => arity(a, 5, ANY, |a| hash::hgetex(s, a)),
        b"HRANDFIELD" => arity(a, 2, ANY, |a| hash::hrandfield(s, a)),
        b"HEXPIRE" => arity(a, 6, ANY, |a| hash::hexpire(s, a, 1000, unix_ms())),
        b"HPEXPIRE" => arity(a, 6, ANY, |a| hash::hexpire(s, a, 1, unix_ms())),
        b"HEXPIREAT" => arity(a, 6, ANY, |a| hash::hexpire(s, a, 1000, 0)),
        b"HPEXPIREAT" => arity(a, 6, ANY, |a| hash::hexpire(s, a, 1, 0)),
        b"HTTL" => arity(a, 5, ANY, |a| hash::httl(s, a, hash::TtlForm::Secs)),
        b"HPTTL" => arity(a, 5, ANY, |a| hash::httl(s, a, hash::TtlForm::Ms)),
        b"HEXPIRETIME" => arity(a, 5, ANY, |a| hash::httl(s, a, hash::TtlForm::AtSecs)),
        b"HPEXPIRETIME" => arity(a, 5, ANY, |a| hash::httl(s, a, hash::TtlForm::AtMs)),
        b"HPERSIST" => arity(a, 5, ANY, |a| hash::hpersist(s, a)),

        // lists
        b"LPUSH" => arity(a, 3, ANY, |a| list::push(s, a, true, false)),
        b"RPUSH" => arity(a, 3, ANY, |a| list::push(s, a, false, false)),
        b"LPUSHX" => arity(a, 3, ANY, |a| list::push(s, a, true, true)),
        b"RPUSHX" => arity(a, 3, ANY, |a| list::push(s, a, false, true)),
        b"LPOP" => arity(a, 2, 3, |a| list::pop(s, a, true)),
        b"RPOP" => arity(a, 2, 3, |a| list::pop(s, a, false)),
        b"LLEN" => arity(a, 2, 2, |a| list::llen(s, a)),
        b"LINDEX" => arity(a, 3, 3, |a| list::lindex(s, a)),
        b"LSET" => arity(a, 4, 4, |a| list::lset(s, a)),
        b"LRANGE" => arity(a, 4, 4, |a| list::lrange(s, a)),
        b"LTRIM" => arity(a, 4, 4, |a| list::ltrim(s, a)),
        b"LREM" => arity(a, 4, 4, |a| list::lrem(s, a)),
        b"LINSERT" => arity(a, 5, 5, |a| list::linsert(s, a)),
        b"LPOS" => arity(a, 3, ANY, |a| list::lpos(s, a)),
        b"LMOVE" => arity(a, 5, 5, |a| list::lmove(s, a)),
        b"RPOPLPUSH" => arity(a, 3, 3, |a| list::rpoplpush(s, a)),

        // sets
        b"SADD" => arity(a, 3, ANY, |a| set::sadd(s, a)),
        b"SREM" => arity(a, 3, ANY, |a| set::srem(s, a)),
        b"SMEMBERS" => arity(a, 2, 2, |a| set::smembers(s, a)),
        b"SISMEMBER" => arity(a, 3, 3, |a| set::sismember(s, a)),
        b"SMISMEMBER" => arity(a, 3, ANY, |a| set::smismember(s, a)),
        b"SCARD" => arity(a, 2, 2, |a| set::scard(s, a)),
        b"SPOP" => arity(a, 2, 3, |a| set::spop(s, a)),
        b"SRANDMEMBER" => arity(a, 2, 3, |a| set::srandmember(s, a)),
        b"SMOVE" => arity(a, 4, 4, |a| set::smove(s, a)),
        b"SINTERCARD" => arity(a, 3, ANY, |a| set::sintercard(s, a)),
        b"SINTER" => arity(a, 2, ANY, |a| set::combine(s, &a[1..], set::Op::Inter, None)),
        b"SUNION" => arity(a, 2, ANY, |a| set::combine(s, &a[1..], set::Op::Union, None)),
        b"SDIFF" => arity(a, 2, ANY, |a| set::combine(s, &a[1..], set::Op::Diff, None)),
        b"SINTERSTORE" => arity(a, 3, ANY, |a| set::combine(s, &a[2..], set::Op::Inter, Some(&a[1]))),
        b"SUNIONSTORE" => arity(a, 3, ANY, |a| set::combine(s, &a[2..], set::Op::Union, Some(&a[1]))),
        b"SDIFFSTORE" => arity(a, 3, ANY, |a| set::combine(s, &a[2..], set::Op::Diff, Some(&a[1]))),

        // sorted sets
        b"ZADD" => arity(a, 4, ANY, |a| zset::zadd(s, a)),
        b"XADD" => arity(a, 5, ANY, |a| stream::xadd(s, a)),
        b"XLEN" => arity(a, 2, 2, |a| stream::xlen(s, a)),
        b"XRANGE" => arity(a, 4, ANY, |a| stream::xrange(s, a, false)),
        b"XREVRANGE" => arity(a, 4, ANY, |a| stream::xrange(s, a, true)),
        b"XDEL" => arity(a, 3, ANY, |a| stream::xdel(s, a)),
        b"XTRIM" => arity(a, 4, ANY, |a| stream::xtrim(s, a)),
        // BLOCK only waits outside MULTI and scripts (see `blocking`).
        b"XREAD" => arity(a, 4, ANY, |a| stream::xread(s, a)),
        b"XREADGROUP" => arity(a, 7, ANY, |a| xgroup::xreadgroup(s, a)),
        b"XGROUP" => arity(a, 2, ANY, |a| xgroup::xgroup(s, a)),
        b"XSETID" => arity(a, 3, ANY, |a| xgroup::xsetid(s, a)),
        b"XACK" => arity(a, 4, ANY, |a| xgroup::xack(s, a)),
        b"XPENDING" => arity(a, 3, ANY, |a| xgroup::xpending(s, a)),
        b"XCLAIM" => arity(a, 6, ANY, |a| xgroup::xclaim(s, a)),
        b"XAUTOCLAIM" => arity(a, 6, ANY, |a| xgroup::xautoclaim(s, a)),
        b"XINFO" => arity(a, 2, ANY, |a| xgroup::xinfo(s, a)),
        b"ZINCRBY" => arity(a, 4, 4, |a| zset::zincrby(s, a)),
        b"ZSCORE" => arity(a, 3, 3, |a| zset::zscore(s, a)),
        b"ZMSCORE" => arity(a, 3, ANY, |a| zset::zmscore(s, a)),
        b"ZREM" => arity(a, 3, ANY, |a| zset::zrem(s, a)),
        b"ZCARD" => arity(a, 2, 2, |a| zset::zcard(s, a)),
        b"ZCOUNT" => arity(a, 4, 4, |a| zset::zcount(s, a)),
        b"ZRANK" => arity(a, 3, 4, |a| zset::zrank(s, a, false)),
        b"ZREVRANK" => arity(a, 3, 4, |a| zset::zrank(s, a, true)),
        b"ZRANGE" => arity(a, 4, ANY, |a| zset::zrange(s, a)),
        b"ZREVRANGE" => arity(a, 4, ANY, |a| zset::zrange_legacy(s, a, By::Rank, true)),
        b"ZRANGEBYSCORE" => arity(a, 4, ANY, |a| zset::zrange_legacy(s, a, By::Score, false)),
        b"ZREVRANGEBYSCORE" => arity(a, 4, ANY, |a| zset::zrange_legacy(s, a, By::Score, true)),
        b"ZRANGEBYLEX" => arity(a, 4, ANY, |a| zset::zrange_legacy(s, a, By::Lex, false)),
        b"ZREVRANGEBYLEX" => arity(a, 4, ANY, |a| zset::zrange_legacy(s, a, By::Lex, true)),
        b"ZRANGESTORE" => arity(a, 5, ANY, |a| zset::zrangestore(s, a)),
        b"ZLEXCOUNT" => arity(a, 4, 4, |a| zset::zlexcount(s, a)),
        b"ZREMRANGEBYLEX" => arity(a, 4, 4, |a| zset::zremrangebylex(s, a)),
        b"ZUNION" => arity(a, 3, ANY, |a| zset::zsetop(s, a, SetOp::Union, false)),
        b"ZINTER" => arity(a, 3, ANY, |a| zset::zsetop(s, a, SetOp::Inter, false)),
        b"ZDIFF" => arity(a, 3, ANY, |a| zset::zsetop(s, a, SetOp::Diff, false)),
        b"ZUNIONSTORE" => arity(a, 4, ANY, |a| zset::zsetop(s, a, SetOp::Union, true)),
        b"ZINTERSTORE" => arity(a, 4, ANY, |a| zset::zsetop(s, a, SetOp::Inter, true)),
        b"ZDIFFSTORE" => arity(a, 4, ANY, |a| zset::zsetop(s, a, SetOp::Diff, true)),
        b"ZINTERCARD" => arity(a, 3, ANY, |a| zset::zsetop(s, a, SetOp::InterCard, false)),
        b"ZRANDMEMBER" => arity(a, 2, ANY, |a| zset::zrandmember(s, a)),
        b"ZPOPMIN" => arity(a, 2, 3, |a| zset::zpop(s, a, false)),
        b"ZPOPMAX" => arity(a, 2, 3, |a| zset::zpop(s, a, true)),
        b"ZREMRANGEBYSCORE" => arity(a, 4, 4, |a| zset::zremrangebyscore(s, a)),
        b"ZREMRANGEBYRANK" => arity(a, 4, 4, |a| zset::zremrangebyrank(s, a)),

        // geo
        b"GEOADD" => arity(a, 5, ANY, |a| geo::geoadd(s, a)),
        b"GEOPOS" => arity(a, 2, ANY, |a| geo::geopos(s, a)),
        b"GEODIST" => arity(a, 4, ANY, |a| geo::geodist(s, a)),
        b"GEOHASH" => arity(a, 2, ANY, |a| geo::geohash(s, a)),
        b"GEORADIUS" => arity(a, 6, ANY, |a| geo::search_command(s, a, geo::Query::Radius { read_only: false })),
        b"GEORADIUS_RO" => arity(a, 6, ANY, |a| geo::search_command(s, a, geo::Query::Radius { read_only: true })),
        b"GEORADIUSBYMEMBER" => arity(a, 5, ANY, |a| geo::search_command(s, a, geo::Query::ByMember { read_only: false })),
        b"GEORADIUSBYMEMBER_RO" => arity(a, 5, ANY, |a| geo::search_command(s, a, geo::Query::ByMember { read_only: true })),
        b"GEOSEARCH" => arity(a, 7, ANY, |a| geo::search_command(s, a, geo::Query::Search)),
        b"GEOSEARCHSTORE" => arity(a, 8, ANY, |a| geo::search_command(s, a, geo::Query::SearchStore)),

        _ => unknown_command(a),
    };
    reply
}

/// What to log for a successful write: [`aof_entry`], or for the stream
/// group commands, whose result depends on the time and on what was
/// pending, the effects they recorded (none for a read that changed
/// nothing a replica must see).
fn aof_entries(name: &[u8], args: &Args, reply: &Frame) -> Vec<Vec<Vec<u8>>> {
    match name {
        b"XREADGROUP" | b"XCLAIM" | b"XAUTOCLAIM" => xgroup::take_effects(),
        // What each field's condition let through: the deadlines set, and
        // the fields a past deadline deleted.
        b"HPEXPIREAT" | b"HEXPIREAT" => hash::hexpire_effects(args, reply),
        _ => aof_entry(name, args, reply).into_iter().collect(),
    }
}

/// What to log for a successful write. Most commands are logged as given
/// (relative expiries were already made absolute). `SPOP` is random, so the
/// members it actually removed are logged as `SREM`; float increments log
/// their result, so replay doesn't depend on floating-point rounding.
fn aof_entry(name: &[u8], args: &Args, reply: &Frame) -> Option<Vec<Vec<u8>>> {
    match (name, reply) {
        (b"INCRBYFLOAT", Frame::Bulk(v)) => {
            return Some(vec![
                b"SET".to_vec(),
                args[1].clone(),
                v.clone(),
                b"KEEPTTL".to_vec(),
            ]);
        }
        (b"HINCRBYFLOAT", Frame::Bulk(v)) => {
            return Some(vec![
                b"HSET".to_vec(),
                args[1].clone(),
                args[2].clone(),
                v.clone(),
            ]);
        }
        (b"SPOP", _) => {}
        // Its condition was met (`wrote`): replay sets the deadline
        // whatever the key's state is by then.
        (b"EXPIREAT" | b"PEXPIREAT", _) => return Some(args[..3].to_vec()),
        // The ID that was used: replay must not pick another.
        (b"XADD", Frame::Bulk(id)) => {
            let mut entry = args.to_vec();
            if let Some(at) = stream::xadd_id_pos(args) {
                entry[at] = id.clone();
            }
            return Some(entry);
        }
        // A relative TTL is logged as an absolute one, so replay restores
        // the same deadline.
        (b"RESTORE", _) => {
            let mut entry = args.to_vec();
            let has_abs = entry[4..].iter().any(|o| o.eq_ignore_ascii_case(b"ABSTTL"));
            if let Some(ttl) = parse_i64(&entry[2]).filter(|&t| t > 0 && !has_abs) {
                let now_ms = crate::clock::unix_now().as_millis() as i64;
                entry[2] = now_ms.saturating_add(ttl).to_string().into_bytes();
                entry.push(b"ABSTTL".to_vec());
            }
            return Some(entry);
        }
        _ => return Some(args.to_vec()),
    }
    let mut entry = vec![b"SREM".to_vec(), args[1].clone()];
    match reply {
        Frame::Bulk(member) => entry.push(member.clone()),
        Frame::Array(items) => entry.extend(items.iter().filter_map(|f| match f {
            Frame::Bulk(m) => Some(m.clone()),
            _ => None,
        })),
        _ => {}
    }
    (entry.len() > 2).then_some(entry)
}

/// Rewrites relative expiries into absolute ones before running a command:
/// `SET .. EX/PX` becomes `SET .. PXAT`, and `EXPIRE`/`PEXPIRE` become
/// `PEXPIREAT`. The effect is identical, and the logged command replays to
/// the same deadline no matter when the log is loaded. Arguments that would
/// make the command fail are left alone so it still fails the same way.
///
/// `name` is `args[0]` in upper case. Returns the new name when the command
/// was renamed (`SETEX` becomes `SET`). Runs for every command, so it
/// reads the clock only when it converts something.
/// The names [`normalize_relative_expiry`] may rewrite: [`RELATIVE_EXPIRY`].
const RELATIVE_EXPIRY_COMMANDS: &[&[u8]] = &[
    b"HEXPIRE",
    b"HPEXPIRE",
    b"HEXPIREAT",
    b"HSETEX",
    b"HGETEX",
    b"EXPIRE",
    b"PEXPIRE",
    b"SETEX",
    b"PSETEX",
    b"GETEX",
    b"SET",
    b"MSETEX",
];

fn normalize_relative_expiry(args: &mut Vec<Vec<u8>>, name: &[u8]) -> Option<&'static [u8]> {
    let absolute = |raw: &[u8], unit: i64| -> Option<Vec<u8>> {
        let n = parse_i64(raw)?;
        let now_ms = crate::clock::unix_now().as_millis() as i64;
        let at = n.checked_mul(unit)?.checked_add(now_ms)?;
        Some(at.to_string().into_bytes())
    };
    match name {
        // Only with enough arguments, so an arity error names the command.
        b"HEXPIRE" | b"HPEXPIRE" | b"HEXPIREAT" if args.len() >= 6 => {
            let unit = if name == b"HPEXPIRE" { 1 } else { 1000 };
            let base = if name == b"HEXPIREAT" { 0 } else { unix_ms() };
            if let Some(at) = hash::absolute_deadline(&args[2], unit, base) {
                args[0] = b"HPEXPIREAT".to_vec();
                args[2] = at;
                return Some(b"HPEXPIREAT");
            }
        }
        b"HSETEX" | b"HGETEX" => hash::normalize_expiry(args, name == b"HSETEX"),
        b"EXPIRE" | b"PEXPIRE" if args.len() >= 3 => {
            let unit = if name == b"EXPIRE" { 1000 } else { 1 };
            if let Some(at) = absolute(&args[2], unit) {
                args[0] = b"PEXPIREAT".to_vec();
                args[2] = at;
                return Some(b"PEXPIREAT");
            }
        }
        // SETEX/PSETEX key n value  ->  SET key value PXAT abs
        b"SETEX" | b"PSETEX" if args.len() == 4 => {
            let unit = if name == b"SETEX" { 1000 } else { 1 };
            if parse_i64(&args[2]).is_some_and(|n| n > 0) {
                if let Some(at) = absolute(&args[2], unit) {
                    let value = args.pop().expect("four args");
                    let key = args.swap_remove(1);
                    *args = vec![b"SET".to_vec(), key, value, b"PXAT".to_vec(), at];
                    return Some(b"SET");
                }
            }
        }
        b"GETEX" if args.len() == 4 => {
            let unit = if args[2].eq_ignore_ascii_case(b"EX") {
                1000
            } else if args[2].eq_ignore_ascii_case(b"PX") {
                1
            } else {
                return None;
            };
            if parse_i64(&args[3]).is_some_and(|n| n > 0) {
                if let Some(at) = absolute(&args[3], unit) {
                    args[2] = b"PXAT".to_vec();
                    args[3] = at;
                }
            }
        }
        b"SET" | b"MSETEX" => {
            let from = if name == b"SET" {
                3
            } else {
                string::msetex_numkeys(args)?
                    .saturating_mul(2)
                    .saturating_add(2)
            };
            // The expiry options, walked as the command reads them (a
            // condition's value, as in SET k v IFEQ EX, is no option).
            let mut expiries = Vec::new();
            let mut i = from;
            while i < args.len() {
                let word = args[i].to_ascii_uppercase();
                let takes_value = matches!(
                    word.as_slice(),
                    b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"IFEQ" | b"IFNE" | b"IFDEQ" | b"IFDNE"
                ) && i + 1 < args.len();
                if takes_value && matches!(word.as_slice(), b"EX" | b"PX" | b"EXAT" | b"PXAT") {
                    expiries.push((i, word));
                }
                i += if takes_value { 2 } else { 1 };
            }
            // Only one kind may appear, and the last value counts: two
            // kinds stay as they are, to fail as they would have.
            let (last, word) = expiries.last().cloned()?;
            if expiries.iter().any(|(_, w)| *w != word) {
                return None;
            }
            let unit = match word.as_slice() {
                b"EX" => 1000,
                b"PX" => 1,
                _ => return None,
            };
            // Non-positive values are an error for SET; keep them so.
            if !parse_i64(&args[last + 1]).is_some_and(|n| n > 0) {
                return None;
            }
            let at = absolute(&args[last + 1], unit)?;
            args[last] = b"PXAT".to_vec();
            args[last + 1] = at;
            for &(i, _) in expiries.iter().rev().skip(1) {
                args.drain(i..i + 2);
            }
        }
        _ => {}
    }
    None
}

/// The current Unix time in milliseconds.
fn unix_ms() -> i64 {
    crate::clock::unix_now().as_millis() as i64
}

/// Commands that may change the keyspace; each successful call counts
/// toward the automatic snapshot thresholds.
#[rustfmt::skip]
const WRITE_COMMANDS: &[&[u8]] = &[
    b"SET", b"MSET", b"APPEND", b"INCR", b"DECR", b"INCRBY", b"DECRBY", b"INCRBYFLOAT",
    b"GETSET", b"GETDEL", b"GETEX", b"SETNX", b"SETEX", b"PSETEX", b"MSETNX", b"SETRANGE",
    b"MSETEX", b"DELEX", b"SORT",
    b"GEOADD", b"GEORADIUS", b"GEORADIUSBYMEMBER", b"GEOSEARCHSTORE",
    b"SETBIT", b"BITOP", b"BITFIELD", b"PFADD", b"PFMERGE",
    b"DEL", b"UNLINK", b"MOVE", b"SWAPDB", b"EXPIRE", b"PEXPIRE", b"EXPIREAT", b"PEXPIREAT", b"PERSIST", b"FLUSHDB", b"FLUSHALL",
    b"RENAME", b"RENAMENX", b"COPY", b"RESTORE",
    b"HSET", b"HMSET", b"HSETNX", b"HSETEX", b"HDEL", b"HINCRBY", b"HINCRBYFLOAT",
    b"HGETDEL", b"HGETEX", b"HEXPIRE", b"HPEXPIRE", b"HEXPIREAT", b"HPEXPIREAT", b"HPERSIST",
    b"LPUSH", b"RPUSH", b"LPUSHX", b"RPUSHX", b"LPOP", b"RPOP", b"LSET", b"LTRIM",
    b"LREM", b"LINSERT", b"LMOVE", b"RPOPLPUSH",
    b"SADD", b"SREM", b"SPOP", b"SMOVE", b"SINTERSTORE", b"SUNIONSTORE", b"SDIFFSTORE",
    b"ZADD", b"ZINCRBY", b"ZREM", b"ZPOPMIN", b"ZPOPMAX", b"ZREMRANGEBYSCORE", b"ZREMRANGEBYRANK",
    b"ZREMRANGEBYLEX", b"ZRANGESTORE", b"ZUNIONSTORE", b"ZINTERSTORE", b"ZDIFFSTORE",
    b"XADD", b"XDEL", b"XTRIM", b"XREADGROUP", b"XGROUP", b"XSETID", b"XACK", b"XCLAIM",
    b"XAUTOCLAIM",
];

pub(crate) fn into_args(frame: Frame) -> Result<Vec<Vec<u8>>, Frame> {
    let bad = || Frame::error("ERR Protocol error: expected an array of bulk strings");
    let Frame::Array(items) = frame else {
        return Err(bad());
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::Bulk(b) => Ok(b),
            Frame::Simple(s) => Ok(s.into_bytes()),
            Frame::Integer(n) => Ok(n.to_string().into_bytes()),
            _ => Err(bad()),
        })
        .collect()
}

/// Checks the argument count (including the command name) before running `f`.
fn arity(args: &Args, min: usize, max: usize, f: impl FnOnce(&Args) -> Frame) -> Frame {
    if args.len() < min || args.len() > max {
        wrong_args(&args[0])
    } else {
        f(args)
    }
}

fn unknown_command(args: &Args) -> Frame {
    let name = String::from_utf8_lossy(&args[0]);
    if args.len() == 1 {
        return Frame::error(format!("ERR unknown command '{name}'"));
    }
    let rest: String = args[1..]
        .iter()
        .map(|a| format!("'{}' ", String::from_utf8_lossy(a)))
        .collect();
    Frame::error(format!(
        "ERR unknown command '{name}', with args beginning with: {rest}"
    ))
}

// ---- error replies ----------------------------------------------------------

fn wrong_args(name: &[u8]) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for '{}' command",
        String::from_utf8_lossy(name).to_lowercase()
    ))
}

fn syntax_error() -> Frame {
    Frame::error("ERR syntax error")
}

fn not_integer() -> Frame {
    Frame::error("ERR value is not an integer or out of range")
}

fn not_float() -> Frame {
    Frame::error("ERR value is not a valid float")
}

fn wrong_type() -> Frame {
    Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

fn not_positive() -> Frame {
    Frame::error("ERR value is out of range, must be positive")
}

// ---- argument parsing -------------------------------------------------------

fn parse_i64(bytes: &[u8]) -> Option<i64> {
    // Reject forms like "+1", " 1" or "01" that Rust's parser would accept
    // but RESP servers treat as non-integers.
    let s = std::str::from_utf8(bytes).ok()?;
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
        || s == "-0"
    {
        return None;
    }
    s.parse().ok()
}

/// Parses a float, accepting `inf`/`+inf`/`-inf` and rejecting NaN.
fn parse_f64(bytes: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(bytes).ok()?;
    let lower = s.to_ascii_lowercase();
    let v = match lower.as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => f64::INFINITY,
        "-inf" | "-infinity" => f64::NEG_INFINITY,
        _ if lower.contains("inf") || lower.contains("nan") => return None,
        _ => s.parse().ok()?,
    };
    (!v.is_nan()).then_some(v)
}

/// Formats a float the way clients expect: shortest round-trip form,
/// `inf`/`-inf` for infinities.
fn fmt_f64(v: f64) -> Vec<u8> {
    nameokv_protocol::format_double(v).into_bytes()
}

/// Resolves Redis-style inclusive `start..=stop` indexes (negative counts
/// from the end) against a length. `None` means an empty range.
fn index_range(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
    let len = len as i64;
    let start = if start < 0 {
        (start + len).max(0)
    } else {
        start
    };
    let stop = if stop < 0 {
        stop + len
    } else {
        stop.min(len - 1)
    };
    (start <= stop && start < len).then_some((start as usize, stop as usize))
}

/// A random number in `0..n` (`n > 0`). Not cryptographic; good enough for
/// SPOP/SRANDMEMBER.
fn random_below(n: usize) -> usize {
    (crate::scan::random_u64() % n as u64) as usize
}

// ---- typed key access -------------------------------------------------------

type Pick<T> = fn(&mut Value) -> Option<&mut T>;

/// The value at `key` as type `T`: `Ok(None)` if missing, `WRONGTYPE` if it
/// holds another type.
fn lookup<'a, T>(
    s: &'a mut dyn Keys,
    key: &[u8],
    pick: Pick<T>,
) -> Result<Option<&'a mut T>, Frame> {
    match s.get(key) {
        None => Ok(None),
        Some(entry) => pick(&mut entry.value).map(Some).ok_or_else(wrong_type),
    }
}

/// Like [`lookup`], but creates an empty value when the key is missing.
/// Callers must validate their arguments first so a failed command never
/// leaves an empty collection behind.
fn lookup_or_create<'a, T>(
    s: &'a mut dyn Keys,
    key: &[u8],
    pick: Pick<T>,
    make: fn() -> Value,
) -> Result<&'a mut T, Frame> {
    if !s.contains(key) {
        s.set(key.to_vec(), Entry::new(make()));
    }
    let entry = s.get(key).expect("key was just ensured");
    pick(&mut entry.value).ok_or_else(wrong_type)
}

/// The type of the live value at `key`, for [`note_overwritten`]. `None`
/// also when no event needs it.
fn type_before(s: &mut dyn Keys, key: &[u8]) -> Option<&'static str> {
    if !notify::wants(notify::OVERWRITTEN | notify::TYPE_CHANGED | notify::NEW) {
        return None;
    }
    s.peek(key)
        .filter(|e| e.expires_at().is_none_or(|t| t > crate::clock::now()))
        .map(|e| e.value.type_name())
}

/// The `overwritten` and `type_changed` events of a key that held a value
/// of type `before` (see [`type_before`]) and now holds `now`.
fn note_overwritten(key: &[u8], before: Option<&'static str>, now: &'static str) {
    if let Some(before) = before {
        notify::event(notify::OVERWRITTEN, "overwritten", key);
        if before != now {
            notify::event(notify::TYPE_CHANGED, "type_changed", key);
        }
    }
}

/// Stores `entry` at `key`, whatever was there, then records `name`.
fn replace(s: &mut dyn Keys, key: &[u8], entry: Entry, class: u32, name: &'static str) {
    let before = type_before(s, key);
    let now = entry.value.type_name();
    s.set(key.to_vec(), entry);
    note_overwritten(key, before, now);
    notify::event(class, name, key);
}

/// Deletes `key` with its `del` event. Returns whether it existed.
fn delete(s: &mut dyn Keys, key: &[u8]) -> bool {
    let removed = s.remove(key);
    if removed {
        notify::event(notify::GENERIC, "del", key);
    }
    removed
}

/// The `keymiss` event of a write command that also reads `key`, if it is
/// missing (read-only commands get theirs from [`Keys::get`]).
fn note_if_missing(s: &mut dyn Keys, key: &[u8]) {
    if notify::wants(notify::KEY_MISS) && !s.contains(key) {
        notify::event(notify::KEY_MISS, "keymiss", key);
    }
}

fn bulk_array<I: IntoIterator<Item = Vec<u8>>>(items: I) -> Frame {
    Frame::Array(items.into_iter().map(Frame::Bulk).collect())
}
