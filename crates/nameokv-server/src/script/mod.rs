//! Lua scripting engine: a pool of Lua 5.1 states (the version the
//! reference server embeds), each with the same sandbox and libraries
//! scripts expect, so scripts on different keys run in parallel.
//!
//! The script cache (`SCRIPT LOAD`, and scripts first seen by `EVAL`) is
//! shared; each state compiles a script the first time it runs it there.
//! A script runs either with the keyspace held shared plus the stripes of
//! its declared keys (see `cmd::script::eval_shared`), or with the
//! keyspace held exclusively; either way it is atomic. The commands it
//! calls reach the AOF as their effects (wrapped in `MULTI`/`EXEC`), never
//! the script itself.

pub mod libs;
mod structlib;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};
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

/// A cached script, shared by every Lua state.
pub struct Script {
    /// The body with the shebang line emptied (line numbers stay right).
    source: Vec<u8>,
    pub flags: Flags,
    /// Cleared when the script leaves the cache (`SCRIPT FLUSH`, or EVAL
    /// cache eviction): states then drop their compiled copy.
    alive: AtomicBool,
    /// Set once a run needed more than the shared path offers (a key
    /// outside its declared `KEYS`, a keyspace-wide command, a write it
    /// couldn't undo cheaply): later runs go to the exclusive path.
    exclusive: AtomicBool,
}

impl Script {
    pub fn needs_exclusive(&self) -> bool {
        self.exclusive.load(Ordering::Relaxed)
    }

    pub fn set_needs_exclusive(&self) {
        self.exclusive.store(true, Ordering::Relaxed);
    }
}

/// What one running script is up to, readable without any lock, for
/// `BUSY` replies and `SCRIPT KILL`.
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
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// How long the running script has been going (zero if none).
    fn busy_for(&self) -> Duration {
        if !self.running() {
            return Duration::ZERO;
        }
        let started = Duration::from_millis(self.started_ms.load(Ordering::Relaxed));
        epoch().elapsed().saturating_sub(started)
    }

    pub fn note_write(&self) {
        if !self.wrote.load(Ordering::Relaxed) {
            self.wrote.store(true, Ordering::Relaxed);
        }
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

/// The [`Control`] of every Lua state, and how many scripts run now. Lives
/// apart from the engine so checking for running scripts never creates it.
pub struct Controls {
    slots: Box<[Control]>,
    running: AtomicUsize,
    /// Running scripts past [`RELEASE_AFTER`] (as their hook noticed).
    slow: AtomicUsize,
}

impl Default for Controls {
    fn default() -> Self {
        Controls::new(pool_size())
    }
}

/// One Lua state per core: more could never run at once.
fn pool_size() -> usize {
    std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .clamp(1, 64)
}

impl Controls {
    pub fn new(states: usize) -> Controls {
        Controls {
            slots: (0..states.max(1)).map(|_| Control::default()).collect(),
            running: AtomicUsize::new(0),
            slow: AtomicUsize::new(0),
        }
    }

    /// Called from the Lua hook while the script in slot `i` runs.
    fn hook(&self, i: usize) -> mlua::Result<VmState> {
        let c = &self.slots[i];
        if c.kill.load(Ordering::Relaxed) {
            return Err(mlua::Error::RuntimeError(KILLED.into()));
        }
        if !c.released.load(Ordering::Relaxed) && c.busy_for() >= RELEASE_AFTER {
            c.released.store(true, Ordering::Relaxed);
            self.slow.fetch_add(1, Ordering::AcqRel);
            wake_runtime();
        }
        Ok(VmState::Continue)
    }

    /// Whether a running script has been going for [`RELEASE_AFTER`] or
    /// more (noticed while it runs Lua code): one atomic load, so every
    /// command can ask.
    pub fn slow(&self) -> bool {
        self.slow.load(Ordering::Acquire) > 0
    }

    pub fn slot(&self, i: usize) -> &Control {
        &self.slots[i]
    }

    /// Whether any script is running.
    pub fn running(&self) -> bool {
        self.running.load(Ordering::Acquire) > 0
    }

    /// How long the longest-running script has been going (zero if none).
    pub fn busy_for(&self) -> Duration {
        if !self.running() {
            return Duration::ZERO;
        }
        self.slots
            .iter()
            .map(Control::busy_for)
            .max()
            .unwrap_or(Duration::ZERO)
    }

    /// `SCRIPT KILL`: stops the slow scripts (those past [`RELEASE_AFTER`];
    /// all running ones if none is that slow yet) that haven't written.
    pub fn kill(&self) -> Result<(), &'static str> {
        if !self.running() {
            return Err("NOTBUSY No scripts in execution right now.");
        }
        let slow = self.slots.iter().any(|c| c.busy_for() >= RELEASE_AFTER);
        let (mut killed, mut unkillable) = (false, false);
        for c in self.slots.iter().filter(|c| c.running()) {
            if slow && c.busy_for() < RELEASE_AFTER {
                continue;
            }
            if c.wrote.load(Ordering::Relaxed) {
                unkillable = true;
            } else {
                c.kill.store(true, Ordering::Relaxed);
                killed = true;
            }
        }
        if killed {
            Ok(())
        } else if unkillable {
            Err(
                "UNKILLABLE Sorry the script already executed write commands against the \
                 dataset. You can either wait the script termination or kill the server in a \
                 hard way using the SHUTDOWN NOSAVE command.",
            )
        } else {
            Err("NOTBUSY No scripts in execution right now.")
        }
    }

    fn start(&self, i: usize) {
        let c = &self.slots[i];
        c.wrote.store(false, Ordering::Relaxed);
        c.kill.store(false, Ordering::Relaxed);
        c.released.store(false, Ordering::Relaxed);
        c.started_ms
            .store(epoch().elapsed().as_millis() as u64, Ordering::Relaxed);
        c.running.store(true, Ordering::Release);
        self.running.fetch_add(1, Ordering::AcqRel);
    }

    /// Returns whether the script was killed.
    fn stop(&self, i: usize) -> bool {
        let c = &self.slots[i];
        if c.released.swap(false, Ordering::Relaxed) {
            self.slow.fetch_sub(1, Ordering::AcqRel);
        }
        c.running.store(false, Ordering::Release);
        self.running.fetch_sub(1, Ordering::AcqRel);
        c.kill.swap(false, Ordering::Relaxed)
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

/// One Lua state of the pool.
pub struct State {
    pub lua: Lua,
    /// Its index in the pool, and in [`Controls`].
    pub slot: usize,
    controls: Arc<Controls>,
    /// `run(f)`: calls `f` under the error handler.
    runner: Function,
    /// The read-only global view scripts run in.
    env: Table,
    /// The real `redis` table, where `call`/`pcall` are installed.
    pub redis: Table,
    /// Scripts compiled in this state, by SHA1.
    funcs: HashMap<String, (Arc<Script>, Function)>,
    /// When `funcs` grows to this, entries no longer cached are dropped.
    prune_at: usize,
    /// Whether `redis.call`/`pcall` have been installed in `redis`.
    pub calls_installed: bool,
    /// Buffers `redis.call` reuses: arguments, the command name, and the
    /// old values a shared-path run saves.
    pub argv: Vec<Vec<u8>>,
    pub name: Vec<u8>,
    pub undo: Vec<(Vec<u8>, Option<crate::db::Entry>)>,
    /// What a shared-path run counts when it ends (reused too).
    pub stats: Vec<crate::stats::Inner>,
}

struct Cached {
    script: Arc<Script>,
    from_eval: bool,
}

/// A cached script on its way to another process (an upgrade).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exported {
    pub sha: String,
    /// As [`Script::source`].
    pub source: Vec<u8>,
    pub flags: Flags,
    pub from_eval: bool,
}

#[derive(Default)]
struct Cache {
    scripts: HashMap<String, Cached>,
    eval_order: VecDeque<String>,
}

pub struct Engine {
    cache: RwLock<Cache>,
    states: Box<[OnceLock<Mutex<State>>]>,
    controls: Arc<Controls>,
}

thread_local! {
    /// The pool slot this thread tries first.
    static HOME: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

fn home_slot() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    HOME.with(|h| {
        if h.get() == usize::MAX {
            h.set(NEXT.fetch_add(1, Ordering::Relaxed));
        }
        h.get()
    })
}

fn relock<'a, T>(
    r: Result<MutexGuard<'a, T>, std::sync::PoisonError<MutexGuard<'a, T>>>,
) -> MutexGuard<'a, T> {
    r.unwrap_or_else(|p| p.into_inner())
}

impl Engine {
    pub fn new(controls: Arc<Controls>) -> Engine {
        Engine {
            cache: RwLock::default(),
            states: (0..controls.slots.len()).map(|_| OnceLock::new()).collect(),
            controls,
        }
    }

    fn state(&self, i: usize) -> &Mutex<State> {
        self.states[i].get_or_init(|| {
            Mutex::new(State::new(Arc::clone(&self.controls), i).expect("the Lua prelude loads"))
        })
    }

    /// A free Lua state: this thread's own if free, else any other free
    /// one (creating it if need be), else this thread's own once free.
    ///
    /// Lock order: callers hold the keyspace (shared or exclusive) first,
    /// and lock stripes only after this (see `cmd::script`).
    pub fn acquire(&self) -> MutexGuard<'_, State> {
        let n = self.states.len();
        let home = home_slot() % n;
        let own = self.state(home);
        if let Ok(g) = own.try_lock() {
            return g;
        }
        let mut fresh = None;
        for k in 1..n {
            let i = (home + k) % n;
            match self.states[i].get() {
                Some(m) => {
                    if let Ok(g) = m.try_lock() {
                        return g;
                    }
                }
                None if fresh.is_none() => fresh = Some(i),
                None => {}
            }
        }
        if let Some(i) = fresh {
            if let Ok(g) = self.state(i).try_lock() {
                return g;
            }
        }
        relock(own.lock())
    }

    /// `SCRIPT LOAD`: compiles and caches `body`; returns its SHA1.
    pub fn load(&self, body: &[u8]) -> Result<String, String> {
        let mut st = self.acquire();
        st.load(self, body, false).map(|(sha, _, _)| sha)
    }

    /// Whether the cached script `sha` (lowercase) is known to need the
    /// exclusive path; `None` if not cached.
    pub fn needs_exclusive(&self, sha: &str) -> Option<bool> {
        self.cached(sha).map(|s| s.needs_exclusive())
    }

    pub fn exists(&self, sha: &[u8]) -> bool {
        let cache = self.cache.read().unwrap_or_else(|p| p.into_inner());
        std::str::from_utf8(sha).is_ok_and(|s| cache.scripts.contains_key(&s.to_ascii_lowercase()))
    }

    /// `SCRIPT FLUSH`: empties the cache. States drop their compiled
    /// copies now if idle, else the next time they look one up.
    pub fn flush(&self) {
        {
            let mut cache = self.cache.write().unwrap_or_else(|p| p.into_inner());
            for c in cache.scripts.values() {
                c.script.alive.store(false, Ordering::Relaxed);
            }
            cache.scripts.clear();
            cache.eval_order.clear();
        }
        for m in self.states.iter().filter_map(OnceLock::get) {
            if let Ok(mut st) = m.try_lock() {
                st.prune();
            }
        }
    }

    /// Every cached script; those from `EVAL` oldest first.
    pub fn export(&self) -> Vec<Exported> {
        let cache = self.cache.read().unwrap_or_else(|p| p.into_inner());
        let loaded = cache.scripts.iter().filter(|(_, c)| !c.from_eval);
        let evaled = cache
            .eval_order
            .iter()
            .filter_map(|sha| cache.scripts.get_key_value(sha));
        loaded
            .chain(evaled)
            .map(|(sha, c)| Exported {
                sha: sha.clone(),
                source: c.script.source.clone(),
                flags: c.script.flags,
                from_eval: c.from_eval,
            })
            .collect()
    }

    /// Caches a script another process exported. States compile it when
    /// it first runs.
    pub fn import(&self, s: Exported) {
        let script = Arc::new(Script {
            source: s.source,
            flags: s.flags,
            alive: AtomicBool::new(true),
            exclusive: AtomicBool::new(false),
        });
        self.insert(&s.sha, script, s.from_eval);
    }

    /// The cached script `sha` (lowercase).
    fn cached(&self, sha: &str) -> Option<Arc<Script>> {
        let cache = self.cache.read().unwrap_or_else(|p| p.into_inner());
        cache.scripts.get(sha).map(|c| Arc::clone(&c.script))
    }

    /// Adds a script compiled from `body` to the cache (or marks an
    /// existing one as loaded explicitly); returns the cached one.
    fn insert(&self, sha: &str, script: Arc<Script>, from_eval: bool) -> Arc<Script> {
        let mut cache = self.cache.write().unwrap_or_else(|p| p.into_inner());
        if let Some(c) = cache.scripts.get_mut(sha) {
            if !from_eval && c.from_eval {
                // Now loaded explicitly: no longer subject to eviction.
                c.from_eval = false;
                cache.eval_order.retain(|s| s != sha);
            }
            return Arc::clone(&cache.scripts[sha].script);
        }
        if from_eval {
            cache.eval_order.push_back(sha.to_string());
            if cache.eval_order.len() > EVAL_CACHE {
                if let Some(old) = cache.eval_order.pop_front() {
                    if let Some(c) = cache.scripts.remove(&old) {
                        c.script.alive.store(false, Ordering::Relaxed);
                    }
                }
            }
        }
        cache.scripts.insert(
            sha.to_string(),
            Cached {
                script: Arc::clone(&script),
                from_eval,
            },
        );
        script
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

/// A SHA1 argument as the lowercase key the cache uses, without copying
/// when it already is lowercase.
pub fn sha_key(raw: &[u8]) -> Option<std::borrow::Cow<'_, str>> {
    let s = std::str::from_utf8(raw).ok()?;
    if s.bytes().any(|b| b.is_ascii_uppercase()) {
        Some(std::borrow::Cow::Owned(s.to_ascii_lowercase()))
    } else {
        Some(std::borrow::Cow::Borrowed(s))
    }
}

impl State {
    fn new(controls: Arc<Controls>, slot: usize) -> mlua::Result<State> {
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
        let hook_controls = Arc::clone(&controls);
        lua.set_hook(
            HookTriggers::new().every_nth_instruction(100_000),
            move |_, _| hook_controls.hook(slot),
        )?;
        Ok(State {
            lua,
            slot,
            controls,
            runner,
            env,
            redis,
            funcs: HashMap::new(),
            prune_at: 64,
            calls_installed: false,
            argv: Vec::new(),
            name: Vec::new(),
            undo: Vec::new(),
            stats: Vec::new(),
        })
    }

    pub fn control(&self) -> &Control {
        self.controls.slot(self.slot)
    }

    fn compile(&self, source: &[u8]) -> Result<Function, String> {
        self.lua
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
            })
    }

    /// Drops compiled scripts that left the cache.
    fn prune(&mut self) {
        let before = self.funcs.len();
        self.funcs
            .retain(|_, (s, _)| s.alive.load(Ordering::Relaxed));
        self.prune_at = (self.funcs.len() * 2).max(64);
        if self.funcs.len() != before {
            // Let the collector reclaim the dropped functions.
            let _ = self.lua.gc_collect();
        }
    }

    fn remember(&mut self, sha: &str, script: Arc<Script>, func: Function) {
        if self.funcs.len() >= self.prune_at {
            self.prune();
        }
        self.funcs.insert(sha.to_string(), (script, func));
    }

    /// The cached script `sha` (lowercase), compiled in this state.
    pub fn get(&mut self, engine: &Engine, sha: &str) -> Option<(Arc<Script>, Function)> {
        if let Some((s, f)) = self.funcs.get(sha) {
            if s.alive.load(Ordering::Relaxed) {
                return Some((Arc::clone(s), f.clone()));
            }
            self.funcs.remove(sha);
        }
        let script = engine.cached(sha)?;
        // Compiled before when cached, so this can't fail.
        let func = self.compile(&script.source).ok()?;
        self.remember(sha, Arc::clone(&script), func.clone());
        Some((script, func))
    }

    /// Caches `body` (if not cached yet) and returns its SHA1 and the
    /// script compiled in this state.
    pub fn load(
        &mut self,
        engine: &Engine,
        body: &[u8],
        from_eval: bool,
    ) -> Result<(String, Arc<Script>, Function), String> {
        let sha = libs::sha1_hex(body);
        if from_eval {
            if let Some((s, f)) = self.funcs.get(&sha) {
                if s.alive.load(Ordering::Relaxed) {
                    return Ok((sha.clone(), Arc::clone(s), f.clone()));
                }
            }
        }
        if let Some((s, f)) = self.get(engine, &sha) {
            if !from_eval {
                engine.insert(&sha, Arc::clone(&s), false);
            }
            return Ok((sha, s, f));
        }
        let flags = shebang(body)?;
        let source = if flags.shebang {
            body[body.iter().position(|&b| b == b'\n').unwrap_or(body.len())..].to_vec()
        } else {
            body.to_vec()
        };
        let func = self.compile(&source)?;
        let script = Arc::new(Script {
            source,
            flags,
            alive: AtomicBool::new(true),
            exclusive: AtomicBool::new(false),
        });
        // Another state may have cached it meanwhile: keep that one.
        let script = engine.insert(&sha, script, from_eval);
        self.remember(&sha, Arc::clone(&script), func.clone());
        Ok((sha, script, func))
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
    pub fn run(&self, func: &Function) -> (mlua::Result<mlua::MultiValue>, bool) {
        set_resp(2);
        self.controls.start(self.slot);
        let result = self.runner.call::<mlua::MultiValue>(func.clone());
        let killed = self.controls.stop(self.slot);
        (result, killed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SCRIPT KILL stops the slow script, not quick ones running beside it,
    /// and refuses when the slow one has written.
    #[test]
    fn kill_picks_the_slow_scripts() {
        let c = Controls::new(3);
        assert_eq!(c.kill(), Err("NOTBUSY No scripts in execution right now."));
        c.start(0);
        std::thread::sleep(RELEASE_AFTER * 2);
        c.start(1);
        assert!(c.busy_for() >= RELEASE_AFTER * 2);
        assert_eq!(c.kill(), Ok(()));
        assert!(c.slot(0).kill.load(Ordering::Relaxed));
        assert!(!c.slot(1).kill.load(Ordering::Relaxed));
        assert!(c.stop(0));
        assert!(!c.stop(1));
        assert!(!c.running());
        // A slow script that wrote can't be killed; quick ones are spared.
        c.start(0);
        c.slot(0).note_write();
        std::thread::sleep(RELEASE_AFTER * 2);
        c.start(2);
        assert!(c.kill().unwrap_err().starts_with("UNKILLABLE"));
        assert!(!c.slot(1).kill.load(Ordering::Relaxed));
        assert!(!c.slot(2).kill.load(Ordering::Relaxed));
        c.stop(0);
        assert!(c.running());
        assert!(!c.stop(2));
        assert!(!c.running());
        assert_eq!(c.busy_for(), Duration::ZERO);
    }

    /// Each state compiles a cached script on first use; SCRIPT FLUSH
    /// reaches every state, idle or busy.
    #[test]
    fn states_share_the_cache_and_flush_together() {
        let engine = Engine::new(Arc::new(Controls::new(4)));
        let mut a = engine.acquire();
        let mut b = engine.acquire(); // `a` is taken: another state
        assert_ne!(a.slot, b.slot);
        let (sha, _, _) = a.load(&engine, b"return 1", false).unwrap();
        assert!(b.funcs.is_empty());
        let (script, _) = b.get(&engine, &sha).unwrap();
        assert!(!script.needs_exclusive());
        assert_eq!(b.funcs.len(), 1);
        drop(b); // idle during the flush; `a` stays busy
        engine.flush();
        assert!(!engine.exists(sha.as_bytes()));
        assert!(a.get(&engine, &sha).is_none());
        assert!(a.funcs.is_empty());
        let b = engine.acquire();
        assert!(b.funcs.is_empty(), "pruned while idle");
        drop(b);
        // Loaded again, it's a new script (and not marked exclusive).
        script.set_needs_exclusive();
        a.load(&engine, b"return 1", true).unwrap();
        assert_eq!(engine.needs_exclusive(&sha), Some(false));
    }

    #[test]
    fn exported_scripts_run_in_another_engine() {
        let old = Engine::new(Arc::new(Controls::new(2)));
        let body = b"#!lua flags=no-writes\nreturn 7";
        let loaded = old.load(body).unwrap();
        let evaled: Vec<String> = {
            let mut st = old.acquire();
            (0..EVAL_CACHE)
                .map(|i| {
                    let body = format!("return {i}");
                    st.load(&old, body.as_bytes(), true).unwrap().0
                })
                .collect()
        };
        let new = Engine::new(Arc::new(Controls::new(2)));
        for s in old.export() {
            new.import(s);
        }
        assert!(evaled.iter().all(|sha| new.exists(sha.as_bytes())));
        let mut st = new.acquire();
        let (script, f) = st.get(&new, &loaded).unwrap();
        assert!(script.flags.shebang && script.flags.no_writes);
        assert_eq!(f.call::<i64>(()).unwrap(), 7);
        // The same SHA1 as if loaded here, and the oldest EVAL one goes
        // first.
        assert_eq!(st.load(&new, body, false).unwrap().0, loaded);
        st.load(&new, b"return 'more'", true).unwrap();
        assert!(!new.exists(evaled[0].as_bytes()));
        assert!(new.exists(evaled[1].as_bytes()) && new.exists(loaded.as_bytes()));
    }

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
