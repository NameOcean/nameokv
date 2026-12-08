//! `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO` and `SCRIPT`, plus the
//! bridge `redis.call` / `redis.pcall` use to run commands.

use mlua::{Lua, MultiValue, Table, Value};
use nameokv_protocol::Frame;

use super::{Args, bulk_array, may_write, normalize_relative_expiry, parse_i64, run_locked, table};
use crate::db::{Db, Keyspace};
use crate::evict;
use crate::pubsub::Client;
use crate::script::libs::{Raise, raise};

/// Commands scripts may not call (flagged `noscript` upstream).
const NOSCRIPT: &[&[u8]] = &[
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
        Frame::Map(items) => {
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

/// Runs one command for `redis.call` / `redis.pcall`: the reply, or the
/// error message (`Ok(Err(..))`) for the caller to raise or return.
fn call(
    lua: &Lua,
    args: MultiValue,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
    limits: Limits,
) -> mlua::Result<Result<Value, String>> {
    let fail = |msg: &str| Ok(Err(msg.to_string()));
    if args.is_empty() {
        return fail("ERR Please specify at least one argument for this redis lib call");
    }
    let mut argv = Vec::with_capacity(args.len());
    for v in args {
        match v {
            Value::String(s) => argv.push(s.as_bytes().to_vec()),
            Value::Number(_) | Value::Integer(_) => match lua.coerce_string(v)? {
                Some(s) => argv.push(s.as_bytes().to_vec()),
                None => {
                    return fail("ERR Lua redis lib command arguments must be strings or integers");
                }
            },
            _ => return fail("ERR Lua redis lib command arguments must be strings or integers"),
        }
    }
    let name = argv[0].to_ascii_uppercase();
    match table::arity_of(&name) {
        None => return fail("ERR Unknown Redis command called from script"),
        Some((min, max)) if argv.len() < min || argv.len() > max => {
            return fail("ERR Wrong number of args calling Redis command from script");
        }
        Some(_) => {}
    }
    if NOSCRIPT.contains(&name.as_slice()) {
        return fail("ERR This Redis command is not allowed from script");
    }
    // Also refused: commands that may propagate a change (PFCOUNT updates
    // its cached count, PUBLISH reaches subscribers), as upstream.
    if limits.read_only
        && (may_write(&name) || [&b"PFCOUNT"[..], b"PUBLISH"].contains(&name.as_slice()))
    {
        return fail("ERR Write commands are not allowed from read-only scripts.");
    }
    if !limits.allow_oom && evict::deny_oom(&name) && evict::over_limit(&db.persistence().live) {
        return fail("OOM command not allowed when used memory > 'maxmemory'.");
    }
    let argv = normalize_relative_expiry(argv);
    let name = argv[0].to_ascii_uppercase();
    if may_write(&name) {
        db.script_control().note_write();
    }
    match run_locked(&name, &argv, ks, db, client) {
        Frame::Error(e) => fail(&e),
        reply => Ok(Ok(to_lua(lua, reply)?)),
    }
}

/// The reply for a failed script: the error, plus where it happened.
fn script_error(t: &Table, sha: &str, killed: bool) -> Frame {
    let msg = if killed {
        "ERR Script killed by user with SCRIPT KILL...".to_string()
    } else {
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
struct CallCtx<'a> {
    ks: &'a mut Keyspace,
    db: &'a Db,
    client: &'a mut Client,
    limits: Limits,
}

thread_local! {
    /// The running script's context. Scripts run synchronously on the
    /// thread that called `eval`, and can't start another script, so this
    /// is set for exactly the duration of one run.
    static ACTIVE: std::cell::Cell<*mut CallCtx<'static>> =
        const { std::cell::Cell::new(std::ptr::null_mut()) };
}

/// Publishes a context in `ACTIVE` until dropped (also on unwind).
struct Active;

impl Active {
    fn set(ctx: &mut CallCtx<'_>) -> Active {
        // Raw pointers carry no lifetime; `Drop` clears it before `ctx` dies.
        let ptr: *mut CallCtx<'static> = (ctx as *mut CallCtx<'_>).cast();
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
    // SAFETY: `ACTIVE` points at a live `CallCtx` while `eval` runs the
    // script on this thread (see `Active`), and nothing else uses it then:
    // `eval` itself is inside `st.run`, and scripts can't nest.
    let ctx = unsafe { &mut *ptr };
    call(lua, args, ctx.ks, ctx.db, ctx.client, ctx.limits)
}

/// `redis.call` and `redis.pcall`, created once per Lua state.
fn install_calls(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    let raising = lua.create_function(|lua, args: MultiValue| match with_ctx(lua, args)? {
        Ok(v) => Ok(v),
        Err(e) => Err(raise(Raise::Reply(e))),
    })?;
    let protected = lua.create_function(|lua, args: MultiValue| match with_ctx(lua, args)? {
        Ok(v) => Ok(v),
        Err(e) => err_table(lua, &e),
    })?;
    redis.raw_set("call", raising)?;
    redis.raw_set("pcall", protected)?;
    Ok(())
}

/// `EVAL script numkeys key... arg...` and its variants.
pub(super) fn eval(
    name: &[u8],
    a: &Args,
    ks: &mut Keyspace,
    db: &Db,
    client: &mut Client,
) -> Frame {
    let numkeys = match parse_i64(&a[2]) {
        None => return Frame::error("ERR value is not an integer or out of range"),
        Some(n) if n < 0 => return Frame::error("ERR Number of keys can't be negative"),
        Some(n) if n as u64 > (a.len() - 3) as u64 => {
            return Frame::error("ERR Number of keys can't be greater than number of args");
        }
        Some(n) => n as usize,
    };
    let engine = db.scripting();
    let mut st = engine.lock();
    let sha = if name.starts_with(b"EVALSHA") {
        match std::str::from_utf8(&a[1]) {
            Ok(sha) if st.get(sha).is_some() => sha.to_ascii_lowercase(),
            _ => return Frame::error("NOSCRIPT No matching script. Please use EVAL."),
        }
    } else {
        match st.load(&a[1], true) {
            Ok(sha) => sha,
            Err(e) => return Frame::Error(e),
        }
    };
    let (func, flags) = st.get(&sha).expect("just checked");
    let limits = Limits {
        read_only: name.ends_with(b"_RO") || flags.no_writes,
        allow_oom: flags.allow_oom,
    };
    if flags.shebang
        && !flags.allow_oom
        && !flags.no_writes
        && evict::over_limit(&db.persistence().live)
    {
        return super::memory::oom();
    }
    if let Err(e) = st.set_args(&a[3..3 + numkeys], &a[3 + numkeys..]) {
        return Frame::Error(format!("ERR {e}"));
    }

    // The script's SELECT doesn't change the caller's database, and its
    // writes reach the AOF as one MULTI/EXEC (opened at the first write).
    let caller_db = client.db;
    let outer = client.script_multi;
    if outer.is_none() {
        client.script_multi = Some(false);
    }
    let control = db.script_control();
    if !st.calls_installed {
        if let Err(e) = install_calls(&st.lua, &st.redis) {
            return Frame::Error(format!("ERR {e}"));
        }
        st.calls_installed = true;
    }
    let mut ctx = CallCtx {
        ks,
        db,
        client,
        limits,
    };
    let result = {
        let _active = Active::set(&mut ctx);
        st.run(&func, control)
    };
    let client = ctx.client;
    client.db = caller_db;
    if outer.is_none() {
        if client.script_multi == Some(true) {
            if let Some(aof) = db.persistence().aof() {
                aof.feed(client.db, &[b"EXEC".to_vec()]);
            }
        }
        client.script_multi = None;
    }

    let (ran, killed) = result;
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
        Value::Table(t) => script_error(&t, &sha, killed),
        _ => Frame::error("ERR unknown error"),
    }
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
        b"LOAD" if a.len() == 3 => match db.scripting().lock().load(&a[2], false) {
            Ok(sha) => Frame::Bulk(sha.into_bytes()),
            Err(e) => Frame::Error(e),
        },
        b"EXISTS" if a.len() >= 3 => {
            let st = db.scripting().lock();
            Frame::Array(
                a[2..]
                    .iter()
                    .map(|sha| Frame::Integer(st.exists(sha) as i64))
                    .collect(),
            )
        }
        b"FLUSH" if a.len() <= 3 => {
            if let Some(mode) = a.get(2) {
                if !mode.eq_ignore_ascii_case(b"SYNC") && !mode.eq_ignore_ascii_case(b"ASYNC") {
                    return Frame::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
            }
            db.scripting().lock().flush();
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
