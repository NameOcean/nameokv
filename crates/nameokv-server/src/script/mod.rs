//! Lua scripting engine: one Lua 5.1 state (the version the reference
//! server embeds) with the same sandbox and libraries scripts expect.
//!
//! Scripts run while the keyspace lock is held, so they are atomic. The
//! commands they call go through the normal write path, so the AOF records
//! their effects (wrapped in `MULTI`/`EXEC`), never the script itself.

pub mod libs;
mod structlib;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use mlua::{Function, HookTriggers, Lua, LuaOptions, StdLib, Table, VmState};

/// The version scripts see in `redis.REDIS_VERSION`, matching `INFO`.
pub const REFERENCE_VERSION: &str = "7.2.4";
pub const REFERENCE_VERSION_NUM: i64 = 0x0007_0204;

/// Scripts first seen through `EVAL` are forgotten beyond this many,
/// oldest first, as upstream does; `SCRIPT LOAD` ones are kept.
pub const EVAL_CACHE: usize = 500;

const KILLED: &str = "ERR Script killed by user with SCRIPT KILL...";

/// Flags from a `#!lua flags=...` first line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Flags {
    pub shebang: bool,
    pub no_writes: bool,
    pub allow_oom: bool,
}

pub struct Script {
    pub func: Function,
    pub flags: Flags,
    from_eval: bool,
}

/// What a running script is up to, readable without any lock, for `BUSY`
/// replies and `SCRIPT KILL`.
#[derive(Default)]
pub struct Control {
    running: AtomicBool,
    /// Milliseconds since `epoch()` when the running script started.
    started_ms: AtomicU64,
    wrote: AtomicBool,
    kill: AtomicBool,
    /// Set once the running script has woken the runtime (see `hook`).
    released: AtomicBool,
}

/// How long a script runs before it makes sure another worker thread is
/// serving the network, so other clients can get `BUSY` or send `SCRIPT
/// KILL`.
pub const RELEASE_AFTER: Duration = Duration::from_millis(10);

impl Control {
    /// Called from the Lua hook while a script runs.
    fn hook(&self) -> mlua::Result<VmState> {
        if self.kill.load(Ordering::Relaxed) {
            return Err(mlua::Error::RuntimeError(KILLED.into()));
        }
        if !self.released.load(Ordering::Relaxed) && self.busy_for() >= RELEASE_AFTER {
            self.released.store(true, Ordering::Relaxed);
            wake_runtime();
        }
        Ok(VmState::Continue)
    }
}

/// The script holds this worker thread, and tokio may have left every
/// other worker asleep with nobody polling for network events (the last
/// thread to do so is this one). A task spawned from outside the runtime
/// wakes an idle worker, which then polls for them.
fn wake_runtime() {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    if handle.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
        return;
    }
    std::thread::spawn(move || {
        handle.spawn(async {});
    });
}

fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

impl Control {
    pub fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// How long the running script has been going (zero if none).
    pub fn busy_for(&self) -> Duration {
        if !self.running() {
            return Duration::ZERO;
        }
        let started = Duration::from_millis(self.started_ms.load(Ordering::Relaxed));
        epoch().elapsed().saturating_sub(started)
    }

    pub fn note_write(&self) {
        self.wrote.store(true, Ordering::Relaxed);
    }

    /// `SCRIPT KILL`.
    pub fn kill(&self) -> Result<(), &'static str> {
        if !self.running() {
            return Err("NOTBUSY No scripts in execution right now.");
        }
        if self.wrote.load(Ordering::Relaxed) {
            return Err(
                "UNKILLABLE Sorry the script already executed write commands against the \
                 dataset. You can either wait the script termination or kill the server in a \
                 hard way using the SHUTDOWN NOSAVE command.",
            );
        }
        self.kill.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn start(&self) {
        self.wrote.store(false, Ordering::Relaxed);
        self.kill.store(false, Ordering::Relaxed);
        self.released.store(false, Ordering::Relaxed);
        self.started_ms
            .store(epoch().elapsed().as_millis() as u64, Ordering::Relaxed);
        self.running.store(true, Ordering::Release);
    }

    fn stop(&self) -> bool {
        self.running.store(false, Ordering::Release);
        self.kill.swap(false, Ordering::Relaxed)
    }
}

thread_local! {
    /// The protocol the running script chose with `redis.setresp`: how
    /// `redis.call` replies are converted to Lua, and how Lua booleans are
    /// returned. Each script starts at 2.
    static RESP: std::cell::Cell<u8> = const { std::cell::Cell::new(2) };
}

/// The running script's `redis.setresp` choice.
pub fn resp() -> u8 {
    RESP.with(|r| r.get())
}

pub fn set_resp(v: u8) {
    RESP.with(|r| r.set(v));
}

pub struct State {
    pub lua: Lua,
    /// `run(f)`: calls `f` under the error handler.
    runner: Function,
    /// The read-only global view scripts run in.
    env: Table,
    /// The real `redis` table, where `call`/`pcall` are installed.
    pub redis: Table,
    scripts: HashMap<String, Script>,
    eval_order: VecDeque<String>,
    /// Whether `redis.call`/`pcall` have been installed in `redis`.
    pub calls_installed: bool,
}

pub struct Engine {
    state: Mutex<State>,
    pub control: Arc<Control>,
}

impl Engine {
    pub fn new(control: Arc<Control>) -> Engine {
        let state = State::new(Arc::clone(&control)).expect("the Lua prelude loads");
        Engine {
            state: Mutex::new(state),
            control,
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// Parses an optional `#!lua ...` first line.
fn shebang(body: &[u8]) -> Result<Flags, String> {
    if !body.starts_with(b"#!") {
        return Ok(Flags::default());
    }
    let line_end = body.iter().position(|&b| b == b'\n').unwrap_or(body.len());
    let line = String::from_utf8_lossy(&body[..line_end]);
    let mut parts = line.split(' ').filter(|p| !p.is_empty());
    let engine = parts.next().unwrap_or("");
    if engine != "#!lua" {
        return Err(format!("ERR Unexpected engine in script shebang: {engine}"));
    }
    let mut flags = Flags {
        shebang: true,
        ..Flags::default()
    };
    for part in parts {
        let Some(list) = part.strip_prefix("flags=") else {
            return Err(format!("ERR Unknown lua shebang option: {part}"));
        };
        for flag in list.split(',').filter(|f| !f.is_empty()) {
            match flag {
                "no-writes" => flags.no_writes = true,
                "allow-oom" => flags.allow_oom = true,
                "allow-stale" | "no-cluster" | "allow-cross-slot-keys" => {}
                other => return Err(format!("ERR Unexpected flag in script shebang: {other}")),
            }
        }
    }
    Ok(flags)
}

impl State {
    fn new(control: Arc<Control>) -> mlua::Result<State> {
        // SAFETY: the debug library is only used by the prelude, which
        // keeps `debug.getinfo` private and removes `debug` from globals.
        let lua = unsafe {
            Lua::unsafe_new_with(
                StdLib::TABLE | StdLib::STRING | StdLib::MATH | StdLib::OS | StdLib::DEBUG,
                LuaOptions::default(),
            )
        };
        let natives = libs::natives(&lua)?;
        let (runner, env, redis): (Function, Table, Table) = lua
            .load(include_str!("prelude.lua"))
            .set_name("=nameokv_prelude")
            .call(natives)?;
        // Lets SCRIPT KILL stop a script that runs too long.
        lua.set_hook(
            HookTriggers::new().every_nth_instruction(100_000),
            move |_, _| control.hook(),
        )?;
        Ok(State {
            lua,
            runner,
            env,
            redis,
            scripts: HashMap::new(),
            eval_order: VecDeque::new(),
            calls_installed: false,
        })
    }

    /// Compiles and caches `body` (if not cached yet); returns its SHA1.
    pub fn load(&mut self, body: &[u8], from_eval: bool) -> Result<String, String> {
        let sha = libs::sha1_hex(body);
        if let Some(script) = self.scripts.get_mut(&sha) {
            if !from_eval && script.from_eval {
                // Now loaded explicitly: no longer subject to eviction.
                script.from_eval = false;
                self.eval_order.retain(|s| *s != sha);
            }
            return Ok(sha);
        }
        let flags = shebang(body)?;
        // Keep line numbers right: the shebang line becomes empty.
        let source: &[u8] = if flags.shebang {
            &body[body.iter().position(|&b| b == b'\n').unwrap_or(body.len())..]
        } else {
            body
        };
        let func = self
            .lua
            .load(source)
            .set_name("@user_script")
            .set_environment(self.env.clone())
            .into_function()
            .map_err(|e| {
                let msg = match e {
                    mlua::Error::SyntaxError { message, .. } => message,
                    other => other.to_string(),
                };
                format!("ERR Error compiling script (new function): {msg}")
            })?;
        if from_eval {
            self.eval_order.push_back(sha.clone());
            if self.eval_order.len() > EVAL_CACHE {
                if let Some(old) = self.eval_order.pop_front() {
                    self.scripts.remove(&old);
                }
            }
        }
        self.scripts.insert(
            sha.clone(),
            Script {
                func,
                flags,
                from_eval,
            },
        );
        Ok(sha)
    }

    pub fn get(&self, sha: &str) -> Option<(Function, Flags)> {
        self.scripts
            .get(&sha.to_ascii_lowercase())
            .map(|s| (s.func.clone(), s.flags))
    }

    pub fn exists(&self, sha: &[u8]) -> bool {
        std::str::from_utf8(sha).is_ok_and(|s| self.scripts.contains_key(&s.to_ascii_lowercase()))
    }

    pub fn flush(&mut self) {
        self.scripts.clear();
        self.eval_order.clear();
        // Let the collector reclaim the dropped functions.
        let _ = self.lua.gc_collect();
    }

    /// Sets `KEYS` and `ARGV` for the next call.
    pub fn set_args(&self, keys: &[Vec<u8>], argv: &[Vec<u8>]) -> mlua::Result<()> {
        let globals = self.lua.globals();
        for (name, items) in [("KEYS", keys), ("ARGV", argv)] {
            let t = self.lua.create_table_with_capacity(items.len(), 0)?;
            for (i, item) in items.iter().enumerate() {
                t.raw_set(i + 1, self.lua.create_string(item)?)?;
            }
            globals.raw_set(name, t)?;
        }
        Ok(())
    }

    /// Runs `func` under the error handler, marking the script as running
    /// for `BUSY` and `SCRIPT KILL`. Returns the script's return value, or
    /// the error table, plus whether it was killed.
    pub fn run(
        &self,
        func: &Function,
        control: &Control,
    ) -> (mlua::Result<mlua::MultiValue>, bool) {
        set_resp(2);
        control.start();
        let result = self.runner.call::<mlua::MultiValue>(func.clone());
        let killed = control.stop();
        (result, killed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_shebangs() {
        assert_eq!(shebang(b"return 1").unwrap(), Flags::default());
        let f = shebang(b"#!lua flags=no-writes,allow-oom\nreturn 1").unwrap();
        assert!(f.shebang && f.no_writes && f.allow_oom);
        assert!(shebang(b"#!lua\nreturn 1").unwrap().shebang);
        assert_eq!(
            shebang(b"#!lua flags=bogus\n").unwrap_err(),
            "ERR Unexpected flag in script shebang: bogus"
        );
        assert_eq!(
            shebang(b"#!python\n").unwrap_err(),
            "ERR Unexpected engine in script shebang: #!python"
        );
        assert_eq!(
            shebang(b"#!lua name=x\n").unwrap_err(),
            "ERR Unknown lua shebang option: name=x"
        );
    }
}
