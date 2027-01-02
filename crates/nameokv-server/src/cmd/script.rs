//! `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` and `SCRIPT`, plus the
//! bridge `redis.call` / `redis.pcall` use to run commands.

use mlua::{Lua, MultiValue, Table, Value};
use nameokv_protocol::Frame;

use std::sync::Arc;

use super::{
    Args, SHARED, WRITE, aof_entries, bulk_array, command_flags, dispatch, inner_stats, introspect,
    may_write, normalize_relative_expiry, note_locked_write, parse_i64, record_inner, run_locked,
    table, touched_keys, written_keys, wrote,
};
use crate::db::{Db, Entry, Keys, Keyspace, Signals, StripeView, Value as DbValue};
use crate::evict;
use crate::pubsub::Client;
use crate::script::libs::{Raise, raise};
use crate::script::{Control, Engine, Script, State};

/// Commands scripts may not call (flagged `noscript` upstream).
const NOSCRIPT: &[&[u8]] = &[
    b"ACL",
    b"AUTH",
    b"BGREWRITEAOF",
    b"BGSAVE",
    b"CLIENT",
    b"CONFIG",
    b"DISCARD",
    b"EXEC",
    b"HELLO",
    b"MULTI",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"QUIT",
    b"RESET",
    b"SAVE",
    b"SHUTDOWN",
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"UNWATCH",
    b"WATCH",
    b"EVAL",
    b"EVALSHA",
    b"EVAL_RO",
    b"EVALSHA_RO",
    b"SCRIPT",
];

fn err_table(lua: &Lua, msg: &str) -> mlua::Result<Value> {
    let t = lua.create_table()?;
    t.raw_set("err", msg)?;
    Ok(Value::Table(t))
}

/// A command reply as scripts see it: in RESP2 form unless the script
/// asked for RESP3 with `redis.setresp(3)`.
fn to_lua(lua: &Lua, frame: Frame) -> mlua::Result<Value> {
    if crate::script::resp() == 3 {
        to_lua3(lua, frame)
    } else {
        to_lua2(lua, frame.into_resp2())
    }
}

fn to_lua2(lua: &Lua, frame: Frame) -> mlua::Result<Value> {
    Ok(match frame {
        Frame::Simple(s) => single(lua, "ok", s)?,
        Frame::Error(e) => err_table(lua, &e)?,
        Frame::Integer(i) => Value::Number(i as f64),
        Frame::Bulk(b) => Value::String(lua.create_string(&b)?),
        Frame::Null | Frame::NullArray => Value::Boolean(false),
        Frame::Array(items) => list(lua, items, to_lua2)?,
        // `into_resp2` leaves none of these.
        other => to_lua2(lua, other.into_resp2())?,
    })
}

/// RESP3 replies: null is `nil`, and maps, sets, doubles, big numbers and
/// verbatim strings arrive as one-field tables, as upstream.
fn to_lua3(lua: &Lua, frame: Frame) -> mlua::Result<Value> {
    Ok(match frame {
        Frame::Simple(s) => single(lua, "ok", s)?,
        Frame::Error(e) => err_table(lua, &e)?,
        Frame::Integer(i) => Value::Number(i as f64),
        Frame::Bulk(b) => Value::String(lua.create_string(&b)?),
        Frame::Null | Frame::NullArray => Value::Nil,
        Frame::Array(items) | Frame::Push(items) => list(lua, items, to_lua3)?,
        Frame::Pairs(items) => {
            let t = lua.create_table_with_capacity(items.len() / 2, 0)?;
            let mut items = items.into_iter();
            let mut i = 1;
            while let (Some(k), Some(v)) = (items.next(), items.next()) {
                t.raw_set(i, list(lua, vec![k, v], to_lua3)?)?;
                i += 1;
            }
            Value::Table(t)
        }
        Frame::Map(items) | Frame::PairMap(items) => {
            let m = lua.create_table()?;
            let mut items = items.into_iter();
            while let (Some(k), Some(v)) = (items.next(), items.next()) {
                m.raw_set(to_lua3(lua, k)?, to_lua3(lua, v)?)?;
            }
            single(lua, "map", m)?
        }
        Frame::Set(items) => {
            let m = lua.create_table()?;
            for item in items {
                m.raw_set(to_lua3(lua, item)?, true)?;
            }
            single(lua, "set", m)?
        }
        Frame::Double(v) => single(lua, "double", v)?,
        Frame::Boolean(b) => Value::Boolean(b),
        Frame::BigNumber(n) => single(lua, "big_number", n)?,
        Frame::Verbatim(text) => {
            let v = lua.create_table()?;
            v.raw_set("format", "txt")?;
            v.raw_set("string", lua.create_string(&text)?)?;
            single(lua, "verbatim_string", v)?
        }
    })
}

/// `{key = value}`.
fn single(lua: &Lua, key: &str, value: impl mlua::IntoLua) -> mlua::Result<Value> {
    let t = lua.create_table()?;
    t.raw_set(key, value)?;
    Ok(Value::Table(t))
}

fn list(
    lua: &Lua,
    items: Vec<Frame>,
    each: fn(&Lua, Frame) -> mlua::Result<Value>,
) -> mlua::Result<Value> {
    let t = lua.create_table_with_capacity(items.len(), 0)?;
    for (i, item) in items.into_iter().enumerate() {
        t.raw_set(i + 1, each(lua, item)?)?;
    }
    Ok(Value::Table(t))
}

/// A script's return value as a reply. Tables with a `double`, `map`,
/// `set`, `big_number` or `verbatim_string` field become those RESP3
/// types (downgraded for RESP2 clients when encoded); booleans are RESP3
/// booleans only after `redis.setresp(3)`.
fn to_frame(v: &Value) -> Frame {
    let resp3 = crate::script::resp() == 3;
    match v {
        Value::Boolean(b) if resp3 => Frame::Boolean(*b),
        Value::Boolean(true) => Frame::Integer(1),
        Value::Integer(i) => Frame::Integer(*i),
        // Truncates, saturating like the C cast does in practice.
        Value::Number(n) => Frame::Integer(*n as i64),
        Value::String(s) => Frame::Bulk(s.as_bytes().to_vec()),
        Value::Table(t) => {
            if let Ok(Value::String(e)) = t.raw_get::<Value>("err") {
                note_if_counted(t);
                return Frame::Error(single_line(&e.to_string_lossy()));
            }
            if let Ok(Value::String(s)) = t.raw_get::<Value>("ok") {
                return Frame::Simple(single_line(&s.to_string_lossy()));
            }
            match t.raw_get::<Value>("double") {
                Ok(Value::Number(n)) => return Frame::Double(n),
                Ok(Value::Integer(n)) => return Frame::Double(n as f64),
                _ => {}
            }
            if let Ok(Value::String(s)) = t.raw_get::<Value>("big_number") {
                return Frame::BigNumber(s.to_string_lossy());
            }
            if let Ok(Value::Table(m)) = t.raw_get::<Value>("map") {
                let mut items = Vec::new();
                for (k, v) in m.pairs::<Value, Value>().flatten() {
                    items.push(to_frame(&k));
                    items.push(to_frame(&v));
                }
                return Frame::Map(items);
            }
            if let Ok(Value::Table(m)) = t.raw_get::<Value>("set") {
                let items = m
                    .pairs::<Value, Value>()
                    .flatten()
                    .map(|(k, _)| to_frame(&k))
                    .collect();
                return Frame::Set(items);
            }
            if let Ok(Value::Table(v)) = t.raw_get::<Value>("verbatim_string") {
                if let Ok(Value::String(s)) = v.raw_get::<Value>("string") {
                    return Frame::Verbatim(s.as_bytes().to_vec());
                }
            }
            let mut items = Vec::new();
            for i in 1.. {
                match t.raw_get::<Value>(i) {
                    Ok(Value::Nil) | Err(_) => break,
                    Ok(item) => items.push(to_frame(&item)),
                }
            }
            Frame::Array(items)
        }
        _ => Frame::Null,
    }
}

/// The field (the reference server's name) that marks the error table of a
/// command the script called: the statistics have that error already, so
/// they don't count it again if the script replies with it.
const COUNTED: &str = "ignore_error_stats_update";

fn note_if_counted(t: &Table) {
    if matches!(t.raw_get::<Value>(COUNTED), Ok(Value::Boolean(true))) {
        crate::stats::note_error_counted();
    }
}

/// Replies can't contain line breaks in simple strings and errors.
fn single_line(s: &str) -> String {
    s.replace(['\r', '\n'], " ")
}

/// What a script is allowed to do.
#[derive(Clone, Copy)]
struct Limits {
    read_only: bool,
    allow_oom: bool,
}

/// What `redis.call` checks about a command, computed once per command
/// ([`introspect::command_index`]) instead of comparing names per call.
#[derive(Clone, Copy, Default)]
struct CmdInfo {
    /// Implemented here (in [`table`]), with these argument counts.
    known: bool,
    min: usize,
    max: usize,
    noscript: bool,
    /// Refused in read-only scripts.
    read_only_refused: bool,
    deny_oom: bool,
    /// May change data (also counts for `SCRIPT KILL`).
    may_write: bool,
    /// Logged and counted as a write ([`super::is_write`]).
    write: bool,
    /// Runs in [`dispatch`] on the keys of its arguments only.
    shared: bool,
    /// Has relative expiries to make absolute first.
    normalize: bool,
    /// Counts keyspace hits and misses.
    read_only: bool,
}

fn cmd_info(index: usize) -> CmdInfo {
    static INFO: std::sync::OnceLock<Vec<CmdInfo>> = std::sync::OnceLock::new();
    INFO.get_or_init(|| {
        (0..introspect::commands())
            .map(|i| {
                let upper = introspect::meta_at(i).name.to_ascii_uppercase();
                let name = upper.as_bytes();
                let Some((min, max)) = table::arity_of(name) else {
                    return CmdInfo::default();
                };
                let flags = command_flags(i);
                CmdInfo {
                    known: true,
                    min,
                    max,
                    noscript: NOSCRIPT.contains(&name),
                    // Also refused: commands that may propagate a change
                    // (PFCOUNT updates its cached count, PUBLISH reaches
                    // subscribers), as upstream.
                    read_only_refused: may_write(name) || matches!(name, b"PFCOUNT" | b"PUBLISH"),
                    deny_oom: evict::deny_oom(name),
                    may_write: may_write(name),
                    write: flags & WRITE != 0,
                    shared: flags & SHARED != 0,
                    read_only: introspect::meta_at(i).flags.contains(&"readonly"),
                    normalize: matches!(
                        name,
                        b"EXPIRE" | b"PEXPIRE" | b"SETEX" | b"PSETEX" | b"GETEX" | b"SET"
                    ),
                }
            })
            .collect()
    })[index]
}

/// A write on the shared path whose key holds more than this can't be
/// undone cheaply (its old value would have to be copied first), so the
/// script moves to the exclusive path instead.
const UNDO_MAX_ITEMS: usize = 128;
const UNDO_MAX_BYTES: usize = 64 * 1024;

fn cheap_to_copy(v: &DbValue) -> bool {
    match v {
        DbValue::Str(s) => s.len() <= UNDO_MAX_BYTES,
        DbValue::Hash(h) => h.len() <= UNDO_MAX_ITEMS,
        DbValue::List(l) => l.len() <= UNDO_MAX_ITEMS,
        DbValue::Set(m) => m.len() <= UNDO_MAX_ITEMS,
        DbValue::ZSet(z) => z.len() <= UNDO_MAX_ITEMS,
        DbValue::Stream(st) => st.len() <= UNDO_MAX_ITEMS && st.groups.is_empty(),
    }
}

/// A script running with the keyspace held shared (see [`eval_shared`]).
struct SharedRun<'a> {
    view: StripeView<'a>,
    signals: &'a Signals,
    /// The database it runs in (scripts that SELECT run exclusively).
    db: usize,
    script: &'a Script,
    /// The old value of every key written so far (`None`: didn't exist),
    /// oldest first, to put back if the run has to move.
    undo: Vec<(Vec<u8>, Option<Entry>)>,
    /// The writes' AOF entries, logged as one transaction when it ends.
    aof: Vec<Vec<Vec<u8>>>,
    writes: u64,
    /// Its commands for the statistics, counted when it ends: if it moves
    /// they run again.
    stats: Vec<crate::stats::Inner>,
    /// The run must start over on the exclusive path: its writes have
    /// been undone and every further `redis.call` fails.
    moved: bool,
}

impl SharedRun<'_> {
    /// Puts every key written back as it was.
    fn undo(&mut self) {
        while let Some((key, old)) = self.undo.pop() {
            match old {
                Some(entry) => self.view.set(key, entry),
                None => {
                    self.view.remove(&key);
                }
            }
        }
        self.aof.clear();
        self.writes = 0;
    }

    /// Gives up on the shared path; the caller reruns the script.
    fn moved(&mut self) {
        self.undo();
        self.stats.clear();
        self.moved = true;
    }

    /// Records the old values of the keys `name` may write, unless it
    /// can't do so cheaply.
    fn save_old_values(&mut self, name: &[u8], a: &Args) -> bool {
        let mut ok = true;
        let (view, undo) = (&mut self.view, &mut self.undo);
        written_keys(name, a, |k| {
            if !ok || undo.iter().any(|(saved, _)| saved.as_slice() == k) {
                return;
            }
            match view.peek(k) {
                None => undo.push((k.to_vec(), None)),
                // Gone already; putting it back would expire it twice.
                Some(e) if e.expires_at().is_some_and(|t| t <= crate::clock::now()) => {
                    undo.push((k.to_vec(), None))
                }
                Some(e) if cheap_to_copy(&e.value) => undo.push((k.to_vec(), Some(e.clone()))),
                Some(_) => ok = false,
            }
        });
        ok
    }

    /// Runs one command, or `None` if the script must move to the
    /// exclusive path.
    fn run(
        &mut self,
        name: &[u8],
        a: &Args,
        index: usize,
        info: CmdInfo,
        db: &Db,
        control: &Control,
    ) -> Option<Frame> {
        if !info.shared {
            // SELECT, keyspace-wide commands, PUBLISH (it can't be taken
            // back if the run moves), ...
            self.script.set_needs_exclusive();
            return None;
        }
        let Some(mask) = introspect::stripe_mask(index, a) else {
            self.script.set_needs_exclusive();
            return None;
        };
        if !mask.minus(self.view.mask()).is_empty() {
            // A key the script didn't declare. Before any write, starting
            // over exclusively costs nothing; after one, the key's stripe
            // can be taken if that can't deadlock, else the writes are
            // undone and it starts over.
            self.script.set_needs_exclusive();
            if self.undo.is_empty() || !self.view.extend(mask) {
                return None;
            }
        }
        if info.write && !self.save_old_values(name, a) {
            self.script.set_needs_exclusive();
            return None;
        }
        let p = db.persistence();
        let reply = dispatch(name, a, &mut self.view, p);
        if info.write && wrote(name, a, &reply) {
            self.writes += 1;
            control.note_write();
            touched_keys(name, a, |k| self.signals.touch(self.db, k));
            if p.aof().is_some() {
                self.aof.extend(aof_entries(name, a, &reply));
            }
        }
        Some(reply)
    }

    /// Makes the run's writes count: snapshot counter and the AOF (still
    /// holding the stripes, so writes to a key are logged in order).
    fn commit(&mut self, db: &Db) {
        if self.writes == 0 {
            return;
        }
        let p = db.persistence();
        p.record_writes(self.writes);
        if let Some(aof) = p.aof() {
            if !self.aof.is_empty() {
                let mut batch = Vec::with_capacity(self.aof.len() + 2);
                batch.push(vec![b"MULTI".to_vec()]);
                batch.append(&mut self.aof);
                batch.push(vec![b"EXEC".to_vec()]);
                aof.feed_batch(self.db, &batch);
            }
        }
    }
}

/// Where a script's commands run.
enum Target<'a> {
    /// The keyspace held exclusively.
    Locked(&'a mut Keyspace),
    Shared(SharedRun<'a>),
}

/// The error a `redis.call` raises once the run has to move: the result
/// is thrown away, so the text doesn't matter.
fn moved_error() -> mlua::Error {
    mlua::Error::RuntimeError("ERR script moved to the exclusive path".into())
}

/// Runs one command for `redis.call` / `redis.pcall`: the reply, or the
/// error message (`Ok(Err(..))`) for the caller to raise or return.
/// A Lua number passed to `redis.call` as an argument, as the reference
/// server writes it: `%lld` when it is a whole number in range, else the
/// shortest round-trip text (`inf`, `-inf`, `nan` included).
fn number_arg(n: f64) -> String {
    // 2^63 is exact as a double; whole numbers below it fit an i64.
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if n.fract() == 0.0 && (-LIMIT..LIMIT).contains(&n) {
        (n as i64).to_string()
    } else {
        nameokv_protocol::format_double(n)
    }
}

fn call(lua: &Lua, args: MultiValue, ctx: &mut CallCtx) -> mlua::Result<Result<Value, String>> {
    let fail = |msg: &str| Ok(Err(msg.to_string()));
    if let Target::Shared(run) = &ctx.target {
        if run.moved {
            return Err(moved_error());
        }
    }
    if args.is_empty() {
        return fail("ERR Please specify at least one argument for this redis lib call");
    }
    // Reuses the argument buffers of earlier calls.
    let mut argv = std::mem::take(&mut ctx.argv);
    argv.truncate(args.len());
    for (i, v) in args.into_iter().enumerate() {
        let s = match v {
            Value::String(s) => s,
            // Not Lua's own %.14g: the reference server writes a whole number
            // as an integer and any other as the shortest text that reads back
            // the same, so 1797122799835123 stays exact (BullMQ's delayed-job
            // scores are numbers like that).
            Value::Integer(i) => lua.create_string(i.to_string())?,
            Value::Number(n) => lua.create_string(number_arg(n))?,
            _ => {
                ctx.argv = argv;
                return fail("ERR Lua redis lib command arguments must be strings or integers");
            }
        };
        let bytes = s.as_bytes();
        match argv.get_mut(i) {
            Some(buf) => {
                buf.clear();
                buf.extend_from_slice(&bytes);
            }
            None => argv.push(bytes.to_vec()),
        }
    }
    let mut name = std::mem::take(&mut ctx.name);
    name.clear();
    name.extend(argv[0].iter().map(u8::to_ascii_uppercase));
    let slot = introspect::command_index(&name).and_then(|i| introspect::slot_at(i, &argv));
    let start = crate::clock::mono_ns();
    let mut ran = false;
    let result = call_args(lua, &mut argv, &mut name, ctx, &mut ran);
    if let Ok(reply) = &result {
        let error = reply.as_ref().err().map(String::as_str);
        let nanos = crate::clock::mono_ns().saturating_sub(start);
        let inner = inner_stats(slot, &argv, nanos, error, !ran, ctx.db);
        match &mut ctx.target {
            Target::Shared(run) => run.stats.push(inner),
            Target::Locked(_) => record_inner(inner, ctx.db, ctx.client),
        }
    }
    ctx.argv = argv;
    ctx.name = name;
    result
}

fn call_args(
    lua: &Lua,
    argv: &mut Vec<Vec<u8>>,
    name: &mut Vec<u8>,
    ctx: &mut CallCtx,
    ran: &mut bool,
) -> mlua::Result<Result<Value, String>> {
    let fail = |msg: &str| Ok(Err(msg.to_string()));
    let Some(mut index) = introspect::command_index(name) else {
        return fail("ERR Unknown Redis command called from script");
    };
    let mut info = cmd_info(index);
    if !info.known {
        return fail("ERR Unknown Redis command called from script");
    }
    if argv.len() < info.min || argv.len() > info.max {
        return fail("ERR Wrong number of args calling Redis command from script");
    }
    if info.noscript {
        return fail("ERR This Redis command is not allowed from script");
    }
    if !ctx.client.user.is_unrestricted() {
        let context = super::acl::Context::Script;
        if let Some(e) = super::acl::refuse(index, argv, ctx.db, ctx.client, context) {
            return Ok(Err(e));
        }
    }
    if ctx.limits.read_only && info.read_only_refused {
        return fail("ERR Write commands are not allowed from read-only scripts.");
    }
    if !ctx.limits.allow_oom && info.deny_oom && evict::over_limit(&ctx.db.persistence().live) {
        return fail("OOM command not allowed when used memory > 'maxmemory'.");
    }
    if info.normalize {
        // SETEX becomes SET, EXPIRE becomes PEXPIREAT.
        if let Some(renamed) = normalize_relative_expiry(argv, name) {
            name.clear();
            name.extend_from_slice(renamed);
            index = introspect::command_index(name).expect("a known command");
            info = cmd_info(index);
        }
    }
    crate::stats::count_reads(info.read_only);
    *ran = true;
    let reply = match &mut ctx.target {
        Target::Locked(ks) => {
            if info.may_write {
                ctx.control.note_write();
            }
            if info.shared {
                // Straight to the command, past `run_locked`'s list of
                // keyspace-wide commands.
                let current = ctx.client.db;
                let p = ctx.db.persistence();
                let _events = ctx.db.notify_scope(current);
                let reply = dispatch(name, argv, ks.db(current), p);
                if info.write {
                    note_locked_write(name, argv, &reply, ks, ctx.db, ctx.client);
                }
                reply
            } else {
                run_locked(name, argv, ks, ctx.db, ctx.client)
            }
        }
        Target::Shared(run) => match run.run(name, argv, index, info, ctx.db, ctx.control) {
            Some(reply) => reply,
            None => {
                run.moved();
                return Err(moved_error());
            }
        },
    };
    match reply {
        Frame::Error(e) => fail(&e),
        reply => Ok(Ok(to_lua(lua, reply)?)),
    }
}

/// The reply for a failed script: the error, plus where it happened.
fn script_error(t: &Table, sha: &str, killed: bool) -> Frame {
    let msg = if killed {
        "ERR Script killed by user with SCRIPT KILL...".to_string()
    } else {
        note_if_counted(t);
        match t.raw_get::<Value>("err") {
            Ok(Value::String(e)) => e.to_string_lossy(),
            _ => "ERR unknown error".to_string(),
        }
    };
    let source = t.raw_get::<Option<String>>("source").ok().flatten();
    let line = t.raw_get::<Option<i64>>("line").ok().flatten();
    let msg = single_line(&msg);
    Frame::Error(match (source, line) {
        (Some(source), Some(line)) => format!("{msg} script: {sha}, on {source}:{line}."),
        _ => msg,
    })
}

/// What `redis.call` needs while a script runs.
struct CallCtx<'a, 't> {
    target: Target<'t>,
    db: &'a Db,
    client: &'a mut Client,
    limits: Limits,
    control: &'a Control,
    argv: Vec<Vec<u8>>,
    /// The uppercase command name buffer `redis.call` reuses.
    name: Vec<u8>,
}

thread_local! {
    /// The running script's context. Scripts run synchronously on the
    /// thread that called `eval`, and can't start another script, so this
    /// is set for exactly the duration of one run.
    static ACTIVE: std::cell::Cell<*mut CallCtx<'static, 'static>> =
        const { std::cell::Cell::new(std::ptr::null_mut()) };
}

/// Publishes a context in `ACTIVE` until dropped (also on unwind).
struct Active;

impl Active {
    fn set(ctx: &mut CallCtx<'_, '_>) -> Active {
        // Raw pointers carry no lifetime; `Drop` clears it before `ctx` dies.
        let ptr: *mut CallCtx<'static, 'static> = (ctx as *mut CallCtx<'_, '_>).cast();
        ACTIVE.with(|a| a.set(ptr));
        Active
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.with(|a| a.set(std::ptr::null_mut()));
    }
}

/// Runs `call` against the active context.
fn with_ctx(lua: &Lua, args: MultiValue) -> mlua::Result<Result<Value, String>> {
    let ptr = ACTIVE.with(|a| a.get());
    if ptr.is_null() {
        return Ok(Err("ERR redis.call used outside of a script".into()));
    }
    // SAFETY: `ACTIVE` points at a live `CallCtx` while `run_script` runs
    // the script on this thread (see `Active`), and nothing else uses it
    // then: `run_script` itself is inside `st.run`, and scripts can't nest.
    let ctx = unsafe { &mut *ptr };
    call(lua, args, ctx)
}

/// `redis.acl_check_cmd(command, arg, ...)`: whether the script's user may
/// run it.
fn acl_check_cmd(args: MultiValue) -> mlua::Result<bool> {
    let plain = |msg: &str| raise(Raise::Plain(msg.into()));
    if args.is_empty() {
        return Err(plain(
            "Please specify at least one argument for this redis lib call",
        ));
    }
    let mut argv = Vec::with_capacity(args.len());
    for v in args {
        argv.push(match v {
            Value::String(s) => s.as_bytes().to_vec(),
            Value::Integer(i) => i.to_string().into_bytes(),
            Value::Number(n) => number_arg(n).into_bytes(),
            _ => {
                return Err(plain(
                    "redis.acl_check_cmd() command arguments must be strings or integers",
                ));
            }
        });
    }
    let ptr = ACTIVE.with(|a| a.get());
    if ptr.is_null() {
        return Err(plain("redis.acl_check_cmd used outside of a script"));
    }
    // SAFETY: as in `with_ctx`.
    let ctx = unsafe { &*ptr };
    super::acl::allowed(&ctx.client.user, &argv).map_err(|e| raise(Raise::Reply(e)))
}

/// `redis.call` and `redis.pcall`, created once per Lua state.
fn install_calls(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    let raising = lua.create_function(|lua, args: MultiValue| match with_ctx(lua, args)? {
        Ok(v) => Ok(v),
        Err(e) => Err(raise(Raise::Counted(e))),
    })?;
    let protected = lua.create_function(|lua, args: MultiValue| match with_ctx(lua, args)? {
        Ok(v) => Ok(v),
        Err(e) => {
            let t = lua.create_table()?;
            t.raw_set("err", e)?;
            t.raw_set(COUNTED, true)?;
            Ok(Value::Table(t))
        }
    })?;
    let check = lua.create_function(|_, args: MultiValue| acl_check_cmd(args))?;
    redis.raw_set("acl_check_cmd", check)?;
    redis.raw_set("call", raising)?;
    redis.raw_set("pcall", protected)?;
    Ok(())
}

/// `EVAL`'s numkeys, or the error to reply.
fn numkeys(a: &Args) -> Result<usize, Frame> {
    match parse_i64(&a[2]) {
        None => Err(Frame::error("ERR value is not an integer or out of range")),
        Some(n) if n < 0 => Err(Frame::error("ERR Number of keys can't be negative")),
        Some(n) if n as u64 > (a.len() - 3) as u64 => Err(Frame::error(
            "ERR Number of keys can't be greater than number of args",
        )),
        Some(n) => Ok(n as usize),
    }
}

/// The script an `EVAL*` call names, compiled in `st`; or the error.
fn resolve(
    name: &[u8],
    a: &Args,
    st: &mut State,
    engine: &Engine,
) -> Result<(String, Arc<Script>, mlua::Function), Frame> {
    if name.starts_with(b"EVALSHA") {
        let found = crate::script::sha_key(&a[1]).and_then(|sha| {
            let (script, func) = st.get(engine, &sha)?;
            Some((sha.into_owned(), script, func))
        });
        found.ok_or_else(|| Frame::error("NOSCRIPT No matching script. Please use EVAL."))
    } else {
        st.load(engine, &a[1], true).map_err(Frame::Error)
    }
}

/// What a script may do, or the error that refuses it.
fn limits(name: &[u8], script: &Script, db: &Db) -> Result<Limits, Frame> {
    let flags = script.flags;
    if flags.shebang
        && !flags.allow_oom
        && !flags.no_writes
        && evict::over_limit(&db.persistence().live)
    {
        return Err(super::memory::oom());
    }
    Ok(Limits {
        read_only: name.ends_with(b"_RO") || flags.no_writes,
        allow_oom: flags.allow_oom,
    })
}

/// What [`run_script`] gives back.
struct Ran<'a> {
    target: Target<'a>,
    result: mlua::Result<MultiValue>,
    killed: bool,
}

/// Runs a script with `ctx` as `redis.call`'s context, taking the reused
/// buffers from `st` and putting them back after.
fn run_script<'t>(
    st: &mut State,
    func: &mlua::Function,
    target: Target<'t>,
    db: &Db,
    client: &mut Client,
    limits: Limits,
) -> Ran<'t> {
    let mut ctx = CallCtx {
        target,
        db,
        client,
        limits,
        control: db.script_control().slot(st.slot),
        argv: std::mem::take(&mut st.argv),
        name: std::mem::take(&mut st.name),
    };
    let (result, killed) = {
        let _active = Active::set(&mut ctx);
        st.run(func)
    };
    st.argv = ctx.argv;
    st.name = ctx.name;
    Ran {
        target: ctx.target,
        result,
        killed,
    }
}

/// The reply for a finished run.
fn reply(ran: mlua::Result<MultiValue>, killed: bool, sha: &str) -> Frame {
    let values = match ran {
        Ok(values) => values,
        Err(e) => return Frame::Error(single_line(&format!("ERR {e}"))),
    };
    let mut values = values.into_iter();
    let ok = matches!(values.next(), Some(Value::Boolean(true)));
    let first = values.next().unwrap_or(Value::Nil);
    if ok && !killed {
        return to_frame(&first);
    }
    match first {
        Value::Table(t) => script_error(&t, sha, killed),
        _ => Frame::error("ERR unknown error"),
    }
}

fn prepare(st: &mut State, keys: &[Vec<u8>], argv: &[Vec<u8>]) -> Result<(), Frame> {
    st.set_args(keys, argv)
        .map_err(|e| Frame::Error(format!("ERR {e}")))?;
    if !st.calls_installed {
        install_calls(&st.lua, &st.redis).map_err(|e| Frame::Error(format!("ERR {e}")))?;
        st.calls_installed = true;
    }
    Ok(())
}

/// `EVAL`, `EVALSHA` and their `_RO` forms with the keyspace held shared
/// and only the stripes of the declared `KEYS` locked, so scripts on
/// other keys (and other commands) run at the same time. `None` means the
/// call goes to the exclusive path ([`eval`]): the script is known to need
/// it, or this run found out (see [`SharedRun::run`]), with nothing left
/// changed.
///
/// Lock order: keyspace (shared), then a Lua state, then stripes. The
/// exclusive path takes the keyspace, then a Lua state. A Lua state is
/// never waited for while holding stripes, and the stripes a script adds
/// later are waited for only in order (see [`StripeView::extend`]).
pub(super) fn eval_shared(name: &[u8], a: &Args, db: &Db, client: &mut Client) -> Option<Frame> {
    if a.len() < 3 {
        return None;
    }
    let numkeys = numkeys(a).ok()?;
    let started = crate::clock::mono_ns();
    let start = std::time::Instant::now();
    let shared = db.shared();
    let reply = eval_holding(name, a, numkeys, &shared, start, db, client)?;
    let pending = shared.signals().pending();
    drop(shared);
    if pending {
        super::blocking::serve_ready(&mut db.lock(), db);
    }
    crate::stats::note_ran(started);
    Some(reply)
}

/// [`eval_shared`] once the keyspace is held shared.
fn eval_holding(
    name: &[u8],
    a: &Args,
    numkeys: usize,
    shared: &crate::db::Shared<'_>,
    start: std::time::Instant,
    db: &Db,
    client: &mut Client,
) -> Option<Frame> {
    let current = client.db;
    let store = shared.store(current)?;
    let engine = db.scripting();
    let mut st = engine.acquire();
    let (sha, script, func) = match resolve(name, a, &mut st, engine) {
        Ok(found) => found,
        Err(e) => return Some(e),
    };
    if script.needs_exclusive() {
        return None;
    }
    let limits = match limits(name, &script, db) {
        Ok(l) => l,
        Err(e) => return Some(e),
    };
    let keys = &a[3..3 + numkeys];
    if let Err(e) = prepare(&mut st, keys, &a[3 + numkeys..]) {
        return Some(e);
    }
    let mask = crate::db::StripeMask::of_keys(keys.iter().map(Vec::as_slice));
    let view = store.lock_stripes(mask);
    let events = db.notify_scope(current);
    let target = Target::Shared(SharedRun {
        view,
        signals: shared.signals(),
        db: current,
        script: &script,
        undo: std::mem::take(&mut st.undo),
        aof: Vec::new(),
        writes: 0,
        stats: std::mem::take(&mut st.stats),
        moved: false,
    });
    // The script sees one time throughout, as in Redis.
    crate::clock::set_now(Some(start));
    let Ran {
        target,
        result: ran,
        killed,
    } = run_script(&mut st, &func, target, db, &mut *client, limits);
    crate::clock::set_now(None);
    let mut run = match target {
        Target::Shared(run) => run,
        Target::Locked(_ks) => unreachable!("set above"),
    };
    let moved = run.moved;
    if moved {
        events.taken_back();
    } else {
        run.commit(db);
    }
    drop(events); // published while the stripes are still held
    let mut undo = std::mem::take(&mut run.undo);
    let mut stats = std::mem::take(&mut run.stats);
    drop(run);
    undo.clear();
    st.undo = undo;
    for inner in stats.drain(..) {
        record_inner(inner, db, client);
    }
    st.stats = stats;
    if moved {
        return None;
    }
    Some(reply(ran, killed, &sha))
}

/// `EVAL script numkeys key... arg...` and its variants, with the keyspace
/// held exclusively: inside `MULTI`, and for scripts that need more than
/// [`eval_shared`] offers.
pub(super) fn eval(
    name: &[u8],
    a: &Args,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
) -> Frame {
    let numkeys = tri!(numkeys(a));
    let engine = db.scripting();
    let mut st = engine.acquire();
    let (sha, script, func) = tri!(resolve(name, a, &mut st, engine));
    let limits = tri!(limits(name, &script, db));
    tri!(prepare(&mut st, &a[3..3 + numkeys], &a[3 + numkeys..]));

    // The script's SELECT doesn't change the caller's database, and its
    // writes reach the AOF as one MULTI/EXEC (opened at the first write).
    let caller_db = client.db;
    let outer = client.script_multi;
    if outer.is_none() {
        client.script_multi = Some(false);
    }
    let Ran {
        result: ran,
        killed,
        ..
    } = run_script(&mut st, &func, Target::Locked(ks), db, &mut *client, limits);
    client.db = caller_db;
    if outer.is_none() {
        if client.script_multi == Some(true) {
            if let Some(aof) = db.persistence().aof() {
                aof.feed(client.db, &[b"EXEC".to_vec()]);
            }
        }
        client.script_multi = None;
    }
    reply(ran, killed, &sha)
}

const HELP: &[&str] = &[
    "SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "EXISTS <sha1> [<sha1> ...]",
    "    Return information about the existence of the scripts in the script cache.",
    "FLUSH [ASYNC|SYNC]",
    "    Flush the Lua scripts cache. Very dangerous on replicas.",
    "    When called without the optional mode argument, the behavior is determined by the",
    "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
    "    * ASYNC: Asynchronously flush the scripts cache.",
    "    * SYNC: Synchronously flush the scripts cache.",
    "KILL",
    "    Kill the currently executing Lua script.",
    "LOAD <script>",
    "    Load a script into the scripts cache without executing it.",
    "HELP",
    "    Print this help.",
];

/// `SCRIPT LOAD|EXISTS|FLUSH|KILL|HELP`.
pub(super) fn script(db: &Db, a: &Args) -> Frame {
    let sub = a[1].to_ascii_uppercase();
    let wrong = || {
        Frame::error(format!(
            "ERR wrong number of arguments for 'script|{}' command",
            String::from_utf8_lossy(&a[1]).to_lowercase()
        ))
    };
    match sub.as_slice() {
        b"LOAD" if a.len() == 3 => match db.scripting().load(&a[2]) {
            Ok(sha) => Frame::Bulk(sha.into_bytes()),
            Err(e) => Frame::Error(e),
        },
        b"EXISTS" if a.len() >= 3 => {
            let engine = db.scripting();
            Frame::Array(
                a[2..]
                    .iter()
                    .map(|sha| Frame::Integer(engine.exists(sha) as i64))
                    .collect(),
            )
        }
        b"FLUSH" if a.len() <= 3 => {
            if let Some(mode) = a.get(2) {
                if !mode.eq_ignore_ascii_case(b"SYNC") && !mode.eq_ignore_ascii_case(b"ASYNC") {
                    return Frame::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
            }
            db.scripting().flush();
            Frame::ok()
        }
        b"KILL" if a.len() == 2 => match db.script_control().kill() {
            Ok(()) => Frame::ok(),
            Err(e) => Frame::error(e),
        },
        b"HELP" if a.len() == 2 => bulk_array(
            HELP.iter()
                .map(|l| l.as_bytes().to_vec())
                .collect::<Vec<_>>(),
        ),
        b"LOAD" | b"EXISTS" | b"FLUSH" | b"KILL" | b"HELP" => wrong(),
        _ => Frame::error(format!(
            "ERR unknown subcommand '{}'. Try SCRIPT HELP.",
            String::from_utf8_lossy(&a[1])
        )),
    }
}
