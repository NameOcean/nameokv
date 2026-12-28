//! Graceful upgrade: a running server hands its listening sockets, its
//! data and its open client connections to a new binary, so clients see
//! neither a refused connection nor a dropped one.
//!
//! `SIGUSR2` (`systemctl reload nameokv`) starts it. The old process runs
//! the binary it was started from (the file at that path now: the new
//! version) with the same arguments, passing it the listening sockets and
//! one end of a control socket:
//!
//! 1. The new process reads its config, takes the listening sockets it
//!    still needs and says `Ready`, with the optional messages it knows
//!    (`Script`; none from 0.3.0 and older). Until then nothing has changed; if it
//!    fails or exits, the old one carries on as before.
//! 2. The old one stops accepting, pauses writes (reads go on), waits for
//!    the commands running to finish, sends the cached Lua scripts
//!    (`Script`, one each), writes a snapshot and sends its path
//!    (`Data`): `dbfilename` when snapshots are on (the save counts), a
//!    temporary file otherwise.
//! 3. The new one loads it, opens the AOF without replaying it (it holds
//!    nothing the snapshot lacks), starts accepting and says `Loaded`.
//! 4. The old one hands over every connection (`Conn`: the socket over
//!    `SCM_RIGHTS`, plus what the new one needs to go on with it: database,
//!    authentication, protocol, name, `MULTI` / `WATCH` state,
//!    subscriptions, and input not yet run, a held write or a blocking
//!    command among it), each at a command boundary, then says `End`.
//! 5. The new one tells systemd it is the main process now (`MAINPID=`,
//!    so the unit needs `NotifyAccess=all`), says `Bye`, and the old one
//!    exits without saving and without removing the socket or pid file.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use crate::sharded::{ReadGuard, ShardedRwLock};

/// The variable that tells a new process it takes over from an old one:
/// the control socket's descriptor, then the listening sockets'.
pub const ENV: &str = "NAMEOKV_UPGRADE_FDS";

/// Upgrade bookkeeping shared by every connection.
pub struct State {
    /// Held shared by each batch of commands a connection runs, so the
    /// upgrade can wait for the writes that passed the pause check before
    /// it was set.
    gate: ShardedRwLock,
    /// An upgrade is under way.
    active: AtomicBool,
    /// The new process has the data: connections go over to it.
    taken_over: AtomicBool,
    /// Pid of the new process while it starts (0: none).
    child: AtomicI32,
    /// Where connections being handed over go.
    #[cfg(unix)]
    sink: Mutex<Option<std::sync::mpsc::Sender<Transfer>>>,
    /// False while the accept loops must leave new connections queued.
    accepting: tokio::sync::watch::Sender<bool>,
}

impl Default for State {
    fn default() -> Self {
        State {
            gate: ShardedRwLock::default(),
            active: AtomicBool::new(false),
            taken_over: AtomicBool::new(false),
            child: AtomicI32::new(0),
            #[cfg(unix)]
            sink: Mutex::new(None),
            accepting: tokio::sync::watch::channel(true).0,
        }
    }
}

impl State {
    /// Held while a connection runs a batch of commands.
    pub fn batch(&self) -> ReadGuard<'_> {
        self.gate.read()
    }

    /// Whether to accept connections, and its changes.
    pub fn accepting(&self) -> tokio::sync::watch::Receiver<bool> {
        self.accepting.subscribe()
    }

    /// True while an upgrade is under way.
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// True once the new process has the data (this one only hands over).
    pub fn is_taken_over(&self) -> bool {
        self.taken_over.load(Ordering::Acquire)
    }

    /// Stops a new process that hasn't taken over yet (this one is being
    /// stopped). Returns true if this process should exit without saving:
    /// the new one has the data.
    pub fn abandon(&self) -> bool {
        if self.is_taken_over() {
            return true;
        }
        #[cfg(unix)]
        {
            let pid = self.child.swap(0, Ordering::AcqRel);
            if pid > 0 {
                // SAFETY: plain kill(2) of our own child.
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
        false
    }
}

/// What a connection carries over to the new process besides its socket.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Session {
    pub unix: bool,
    pub db: usize,
    pub authenticated: bool,
    /// The ACL user's name.
    pub user: Vec<u8>,
    pub resp3: bool,
    pub name: Option<Vec<u8>>,
    pub lib_name: Option<Vec<u8>>,
    pub lib_ver: Option<Vec<u8>>,
    pub no_evict: bool,
    pub no_touch: bool,
    /// Commands queued since `MULTI`.
    pub multi: Option<Vec<Vec<Vec<u8>>>>,
    pub multi_failed: bool,
    /// Watched keys: database, key, and whether it changed already.
    pub watched: Vec<(usize, Vec<u8>, bool)>,
    pub channels: Vec<Vec<u8>>,
    pub patterns: Vec<Vec<u8>>,
    /// Bytes received and not run yet.
    pub input: Vec<u8>,
}

/// Version 1 has no user (0.2.0): the default one. It is still what is
/// sent for that user, so 0.2.0 can take the connection.
const SESSION_VERSION: u8 = 1;
/// Version 2 ends with the user's name.
const SESSION_WITH_USER: u8 = 2;

impl Session {
    pub fn encode(&self) -> Vec<u8> {
        let with_user = !self.user.is_empty() && self.user != crate::acl::DEFAULT_USER;
        let mut out = vec![if with_user {
            SESSION_WITH_USER
        } else {
            SESSION_VERSION
        }];
        let flags = u8::from(self.unix)
            | u8::from(self.authenticated) << 1
            | u8::from(self.resp3) << 2
            | u8::from(self.no_evict) << 3
            | u8::from(self.no_touch) << 4
            | u8::from(self.multi_failed) << 5;
        out.push(flags);
        put_u64(&mut out, self.db as u64);
        for v in [&self.name, &self.lib_name, &self.lib_ver] {
            put_opt(&mut out, v.as_deref());
        }
        match &self.multi {
            None => out.push(0),
            Some(queued) => {
                out.push(1);
                put_u64(&mut out, queued.len() as u64);
                for args in queued {
                    put_list(&mut out, args);
                }
            }
        }
        put_u64(&mut out, self.watched.len() as u64);
        for (db, key, dirty) in &self.watched {
            put_u64(&mut out, *db as u64);
            put_bytes(&mut out, key);
            out.push(u8::from(*dirty));
        }
        put_list(&mut out, &self.channels);
        put_list(&mut out, &self.patterns);
        put_bytes(&mut out, &self.input);
        if with_user {
            put_bytes(&mut out, &self.user);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Option<Session> {
        let mut r = Reader { buf };
        let version = r.u8()?;
        if !matches!(version, SESSION_VERSION | SESSION_WITH_USER) {
            return None;
        }
        let flags = r.u8()?;
        let mut s = Session {
            unix: flags & 1 != 0,
            authenticated: flags & 2 != 0,
            resp3: flags & 4 != 0,
            no_evict: flags & 8 != 0,
            no_touch: flags & 16 != 0,
            multi_failed: flags & 32 != 0,
            db: usize::try_from(r.u64()?).ok()?,
            name: r.opt()?,
            lib_name: r.opt()?,
            lib_ver: r.opt()?,
            ..Session::default()
        };
        if r.u8()? == 1 {
            let n = r.len()?;
            let mut queued = Vec::new();
            for _ in 0..n {
                queued.push(r.list()?);
            }
            s.multi = Some(queued);
        }
        for _ in 0..r.len()? {
            let db = usize::try_from(r.u64()?).ok()?;
            let key = r.bytes()?;
            let dirty = r.u8()? != 0;
            s.watched.push((db, key, dirty));
        }
        s.channels = r.list()?;
        s.patterns = r.list()?;
        s.input = r.bytes()?;
        s.user = if version == SESSION_WITH_USER {
            r.bytes()?
        } else {
            crate::acl::DEFAULT_USER.to_vec()
        };
        r.buf.is_empty().then_some(s)
    }
}

fn put_u64(out: &mut Vec<u8>, n: u64) {
    out.extend_from_slice(&n.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_u64(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn put_opt(out: &mut Vec<u8>, b: Option<&[u8]>) {
    match b {
        None => out.push(0),
        Some(b) => {
            out.push(1);
            put_bytes(out, b);
        }
    }
}

fn put_list(out: &mut Vec<u8>, items: &[Vec<u8>]) {
    put_u64(out, items.len() as u64);
    for item in items {
        put_bytes(out, item);
    }
}

/// A cached script as the `Script` message carries it.
#[cfg(unix)]
fn encode_script(s: &crate::script::Exported) -> Vec<u8> {
    let flags = u8::from(s.from_eval)
        | u8::from(s.flags.shebang) << 1
        | u8::from(s.flags.no_writes) << 2
        | u8::from(s.flags.allow_oom) << 3;
    let mut out = vec![flags];
    put_bytes(&mut out, s.sha.as_bytes());
    put_bytes(&mut out, &s.source);
    out
}

#[cfg(unix)]
fn decode_script(buf: &[u8]) -> Option<crate::script::Exported> {
    let mut r = Reader { buf };
    let flags = r.u8()?;
    Some(crate::script::Exported {
        sha: String::from_utf8(r.bytes()?).ok()?,
        source: r.bytes()?,
        flags: crate::script::Flags {
            shebang: flags & 2 != 0,
            no_writes: flags & 4 != 0,
            allow_oom: flags & 8 != 0,
        },
        from_eval: flags & 1 != 0,
    })
}

struct Reader<'a> {
    buf: &'a [u8],
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        if self.buf.len() < n {
            return None;
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Some(head)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    /// A count, no larger than the bytes left could hold.
    fn len(&mut self) -> Option<usize> {
        let n = usize::try_from(self.u64()?).ok()?;
        (n <= self.buf.len()).then_some(n)
    }

    fn bytes(&mut self) -> Option<Vec<u8>> {
        let n = self.len()?;
        Some(self.take(n)?.to_vec())
    }

    fn opt(&mut self) -> Option<Option<Vec<u8>>> {
        match self.u8()? {
            0 => Some(None),
            _ => Some(Some(self.bytes()?)),
        }
    }

    fn list(&mut self) -> Option<Vec<Vec<u8>>> {
        let n = self.len()?;
        (0..n).map(|_| self.bytes()).collect()
    }
}

#[cfg(unix)]
pub use unix::*;

/// Upgrades in place need unix sockets; elsewhere nothing is handed over.
#[cfg(not(unix))]
pub enum Transfer {}

#[cfg(unix)]
mod unix {
    use std::ffi::OsString;
    use std::io::{self, Read, Write};
    use std::mem::ManuallyDrop;
    use std::net::SocketAddr;
    use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::CommandExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use std::sync::{OnceLock, mpsc};
    use std::time::{Duration, Instant};

    use super::{ENV, Session, State};
    use crate::db::Db;
    use crate::persist::{self, StartupReport};

    /// A connection on its way to the new process.
    pub struct Transfer {
        pub fd: OwnedFd,
        pub session: Session,
    }

    /// How this process was started, to start the new one the same way.
    struct Launch {
        exe: PathBuf,
        args: Vec<OsString>,
        listeners: Vec<RawFd>,
    }

    static LAUNCH: OnceLock<Result<Launch, String>> = OnceLock::new();

    /// Records how to start the new binary: the executable's path (taken
    /// now, before a new file replaces it), the arguments, and the
    /// listening sockets to pass on.
    pub fn set_launch(listeners: Vec<RawFd>) {
        let args: Vec<OsString> = std::env::args_os().skip(1).collect();
        let launch = if args.first().is_some_and(|a| a == "-") {
            Err("the config was read from standard input, which can't be read again".into())
        } else {
            std::env::current_exe()
                .map_err(|e| format!("can't tell which file this binary is: {e}"))
                .map(|exe| Launch {
                    exe,
                    args,
                    listeners,
                })
        };
        let _ = LAUNCH.set(launch);
    }

    /// How long the new process may take to read its config.
    const READY_TIMEOUT: Duration = Duration::from_secs(60);
    /// How long connections get to reach a command boundary (a script
    /// that runs on, a client that doesn't read its replies).
    const HANDOVER_GRACE: Duration = Duration::from_secs(30);

    // Control messages.
    const READY: u8 = b'R';
    const SCRIPT: u8 = b'S';
    const DATA: u8 = b'D';
    const LOADED: u8 = b'L';
    const CONN: u8 = b'C';
    const END: u8 = b'E';
    const BYE: u8 = b'B';

    /// Runs an upgrade (on `SIGUSR2`). Returns only if it was given up, in
    /// which case this process serves on as before; once the new process
    /// has taken over, this one exits.
    pub fn run(db: &Db) -> Result<(), String> {
        let state = &db.hub().upgrade;
        if state.active.swap(true, Ordering::AcqRel) {
            return Err("an upgrade is already under way".into());
        }
        let result = attempt(db, state);
        state.child.store(0, Ordering::Release);
        state.active.store(false, Ordering::Release);
        result
    }

    fn attempt(db: &Db, state: &State) -> Result<(), String> {
        let launch = match LAUNCH.get() {
            Some(Ok(launch)) => launch,
            Some(Err(why)) => return Err(why.clone()),
            None => return Err("this server can't be upgraded in place".into()),
        };
        let p = db.persistence();
        // An AOF rewrite switches the AOF's files: wait for one that runs,
        // and keep a new one from starting (here, not in the new process).
        let aof = p.aof().cloned();
        if let Some(aof) = &aof {
            let start = Instant::now();
            while aof.rewrite_in_progress.swap(true, Ordering::AcqRel) {
                if start.elapsed() > Duration::from_secs(300) {
                    return Err("an AOF rewrite is still running".into());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let release_aof = || {
            if let Some(aof) = &aof {
                aof.rewrite_in_progress.store(false, Ordering::Release);
            }
        };
        let result = hand_over(db, state, launch);
        // Only reached if the upgrade was given up.
        release_aof();
        result
    }

    fn hand_over(db: &Db, state: &State, launch: &Launch) -> Result<(), String> {
        let p = db.persistence();
        let (mut ctl, theirs) =
            UnixStream::pair().map_err(|e| format!("could not make the control socket: {e}"))?;
        let mut fds = vec![theirs.as_raw_fd()];
        fds.extend(&launch.listeners);
        let list = fds
            .iter()
            .map(|fd| fd.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mut cmd = std::process::Command::new(&launch.exe);
        cmd.args(&launch.args)
            .env(ENV, list)
            .stdin(std::process::Stdio::null());
        let inherit = fds.clone();
        // SAFETY: fcntl is async-signal-safe; the descriptors are open.
        unsafe {
            cmd.pre_exec(move || {
                for &fd in &inherit {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        eprintln!("upgrade: starting {} to take over", launch.exe.display());
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("could not start {}: {e}", launch.exe.display()))?;
        drop(theirs);
        state.child.store(child.id() as i32, Ordering::Release);
        // Reaps the new process if it doesn't take over.
        let give_up = |child: &mut std::process::Child, why: String| -> Result<(), String> {
            if state.child.swap(0, Ordering::AcqRel) > 0 {
                let _ = child.kill();
            }
            let _ = child.wait();
            Err(why)
        };

        let _ = ctl.set_read_timeout(Some(READY_TIMEOUT));
        let takes_scripts = match recv(&mut ctl) {
            Ok(Some((READY, knows, _))) => knows.contains(&SCRIPT),
            Ok(_) | Err(_) => {
                return give_up(
                    &mut child,
                    "the new process did not get ready (its log says why)".into(),
                );
            }
        };
        let _ = ctl.set_read_timeout(None);

        // From here clients wait (writes and new connections) rather than
        // change what is being handed over.
        let hub = db.hub();
        state.accepting.send_replace(false);
        hub.clients.pause(
            Duration::from_secs(10 * 365 * 86400),
            crate::clients::PauseMode::Upgrade,
        );
        let resume = || {
            hub.clients.end_upgrade();
            state.accepting.send_replace(true);
        };
        // Batches that passed the pause check before it was set finish.
        drop(state.gate.write());
        let start = Instant::now();
        if takes_scripts {
            for s in db.scripting().export() {
                if let Err(err) = send(&mut ctl, SCRIPT, &super::encode_script(&s), None) {
                    resume();
                    return give_up(&mut child, format!("could not send the scripts: {err}"));
                }
            }
        }
        while p.bgsave_in_progress.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let snapshot = {
            let ks = db.lock();
            ks.clone()
        };
        if let Err(err) = p.sync_aof() {
            resume();
            return give_up(&mut child, format!("could not flush the AOF: {err}"));
        }
        let keys = snapshot.len();
        // With snapshots on this is the regular save; otherwise a file of
        // its own that the new process removes once it is loaded.
        let saving = !p.live.save_points().is_empty();
        let path = if saving {
            p.config.rdb_path()
        } else {
            p.config
                .dir
                .join(format!("nameokv-upgrade-{}.rdb", std::process::id()))
        };
        let dirty = p.dirty();
        if let Err(err) = crate::rdb::save_snapshot_to_path(snapshot, &path) {
            resume();
            return give_up(
                &mut child,
                format!("could not write {}: {err}", path.display()),
            );
        }
        if saving {
            p.mark_saved(dirty);
        }
        eprintln!(
            "upgrade: writes paused, {keys} keys written to {} in {} ms",
            path.display(),
            start.elapsed().as_millis()
        );
        let mut msg = vec![u8::from(!saving)];
        msg.extend_from_slice(path.as_os_str().as_encoded_bytes());
        let loaded = send(&mut ctl, DATA, &msg, None).is_ok()
            && matches!(recv(&mut ctl), Ok(Some((LOADED, _, _))));
        if !loaded {
            if !saving {
                let _ = std::fs::remove_file(&path);
            }
            resume();
            return give_up(
                &mut child,
                "the new process could not load the data (its log says why)".into(),
            );
        }

        // The new process serves from here on; this one hands its
        // connections over and goes.
        state.taken_over.store(true, Ordering::Release);
        state.child.store(0, Ordering::Release);
        let (tx, rx) = mpsc::channel();
        *state.sink.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        let mut sent = 0usize;
        let mut failed = false;
        let deadline = Instant::now() + HANDOVER_GRACE;
        loop {
            for info in hub.clients.all() {
                info.hand_over();
            }
            match rx.recv_timeout(Duration::from_millis(20)) {
                Ok(t) => {
                    if send(&mut ctl, CONN, &t.session.encode(), Some(t.fd.as_raw_fd())).is_err() {
                        failed = true;
                        break;
                    }
                    sent += 1;
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if hub.connected.load(Ordering::Acquire) == 0 {
                // A connection sends its socket before it stops counting.
                while let Ok(t) = rx.try_recv() {
                    if send(&mut ctl, CONN, &t.session.encode(), Some(t.fd.as_raw_fd())).is_err() {
                        failed = true;
                        break;
                    }
                    sent += 1;
                }
                break;
            }
            if Instant::now() > deadline {
                eprintln!(
                    "upgrade: {} connections did not reach a command boundary in {} s; closing them",
                    hub.connected.load(Ordering::Acquire),
                    HANDOVER_GRACE.as_secs()
                );
                break;
            }
        }
        let _ = ctl.set_read_timeout(Some(Duration::from_secs(30)));
        let done = !failed
            && send(&mut ctl, END, &[], None).is_ok()
            && matches!(recv(&mut ctl), Ok(Some((BYE, _, _))));
        if !done {
            // The new process is gone after taking the data; what it
            // acknowledged since is only in its AOF, if anywhere. Exit
            // with an error so systemd starts the service again.
            eprintln!(
                "upgrade: the new process went away after taking over; exiting so the service restarts"
            );
            std::process::exit(1);
        }
        eprintln!(
            "upgrade: handed {sent} connections to process {}; exiting",
            child.id()
        );
        // Not through main's exit path: the socket and pid files are the
        // new process's now, and the data is saved.
        std::process::exit(0)
    }

    /// Sends a connection to the new process. False if no upgrade takes
    /// it (it is closed).
    pub fn send_connection(state: &State, t: Transfer) -> bool {
        let sink = state.sink.lock().unwrap_or_else(|e| e.into_inner());
        sink.as_ref().is_some_and(|tx| tx.send(t).is_ok())
    }

    /// What a process started by [`run`] got from the old one.
    pub struct Inherited {
        ctl: UnixStream,
        /// Listening sockets not taken yet.
        pub listeners: Vec<OwnedFd>,
    }

    /// The control socket and listening sockets of an upgrade, if this
    /// process was started by one.
    pub fn inherited() -> Option<Inherited> {
        let list = std::env::var(ENV).ok()?;
        let mut fds = list.split(',').filter_map(|s| s.parse::<RawFd>().ok());
        // SAFETY: the old process opened these for us and nothing else in
        // this process knows the numbers.
        let ctl = unsafe { UnixStream::from_raw_fd(fds.next()?) };
        let listeners = fds
            .map(|fd| {
                // SAFETY: as above.
                let fd = unsafe { OwnedFd::from_raw_fd(fd) };
                set_cloexec(fd.as_raw_fd());
                fd
            })
            .collect();
        set_cloexec(ctl.as_raw_fd());
        Some(Inherited { ctl, listeners })
    }

    fn set_cloexec(fd: RawFd) {
        // SAFETY: an open descriptor.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }

    impl Inherited {
        /// Takes the inherited TCP listener bound to one of `addrs`.
        pub fn take_tcp(&mut self, addrs: &[SocketAddr]) -> Option<std::net::TcpListener> {
            let i = self.listeners.iter().position(|fd| {
                // SAFETY: borrowed for the call only, never closed here.
                let l = ManuallyDrop::new(unsafe {
                    std::net::TcpListener::from_raw_fd(fd.as_raw_fd())
                });
                l.local_addr().is_ok_and(|a| addrs.contains(&a))
            })?;
            Some(std::net::TcpListener::from(self.listeners.swap_remove(i)))
        }

        /// Takes the inherited unix socket listener at `path`.
        pub fn take_unix(&mut self, path: &Path) -> Option<std::os::unix::net::UnixListener> {
            let i = self.listeners.iter().position(|fd| {
                // SAFETY: as in `take_tcp`.
                let l = ManuallyDrop::new(unsafe {
                    std::os::unix::net::UnixListener::from_raw_fd(fd.as_raw_fd())
                });
                l.local_addr()
                    .ok()
                    .and_then(|a| a.as_pathname().map(Path::to_path_buf))
                    .is_some_and(|p| p == path)
            })?;
            Some(std::os::unix::net::UnixListener::from(
                self.listeners.swap_remove(i),
            ))
        }

        /// Says it is ready, then loads the data the old process saves.
        pub fn load(&mut self, db: &Db) -> Result<StartupReport, String> {
            let gone = |e: io::Error| format!("upgrade: lost the old process: {e}");
            send(&mut self.ctl, READY, &[SCRIPT], None).map_err(gone)?;
            let mut scripts = 0usize;
            let msg = loop {
                match recv(&mut self.ctl).map_err(gone)? {
                    Some((SCRIPT, msg, _)) => {
                        // One it can't read is only missing from the cache.
                        if let Some(s) = super::decode_script(&msg) {
                            db.scripting().import(s);
                            scripts += 1;
                        }
                    }
                    Some((DATA, msg, _)) if !msg.is_empty() => break msg,
                    _ => return Err("upgrade: the old process gave up".into()),
                }
            };
            let temporary = msg[0] == 1;
            // SAFETY: the bytes came from `as_encoded_bytes` of the same
            // platform's path.
            let path = PathBuf::from(unsafe {
                std::ffi::OsString::from_encoded_bytes_unchecked(msg[1..].to_vec())
            });
            let start = Instant::now();
            let cfg = &db.persistence().config;
            let (ks, stats) = crate::rdb::load_from_path(&path, cfg.databases)
                .map_err(|e| format!("{}: {e}", path.display()))?;
            if temporary {
                let _ = std::fs::remove_file(&path);
            }
            let mut report = StartupReport::default();
            report.lines.push(format!(
                "upgrade: took over {} keys from the old process in {} ms",
                stats.keys,
                start.elapsed().as_millis()
            ));
            if scripts > 0 {
                report
                    .lines
                    .push(format!("upgrade: {scripts} cached scripts came along"));
            }
            persist::adopt(db, ks, &mut report)?;
            send(&mut self.ctl, LOADED, &[], None).map_err(gone)?;
            Ok(report)
        }

        /// Receives the old process's connections on a thread of its own,
        /// handing each to `serve`. Once they are all here, tells systemd
        /// this process is the service's main one and lets the old go.
        pub fn receive_connections(mut self, serve: tokio::sync::mpsc::UnboundedSender<Transfer>) {
            let spawned = std::thread::Builder::new()
                .name("nameokv-upgrade".into())
                .spawn(move || {
                    let mut n = 0usize;
                    loop {
                        match recv(&mut self.ctl) {
                            Ok(Some((CONN, msg, Some(fd)))) => match Session::decode(&msg) {
                                Some(session) => {
                                    n += 1;
                                    let _ = serve.send(Transfer { fd, session });
                                }
                                None => eprintln!("upgrade: unreadable connection state; closed"),
                            },
                            Ok(Some((END, _, _))) => break,
                            Ok(Some(_)) => {}
                            Ok(None) | Err(_) => {
                                eprintln!("upgrade: the old process went away while handing over");
                                break;
                            }
                        }
                    }
                    notify(&format!("MAINPID={}\nREADY=1", std::process::id()));
                    let _ = send(&mut self.ctl, BYE, &[], None);
                    eprintln!("upgrade: took over {n} connections; this is the server now");
                });
            if let Err(err) = spawned {
                eprintln!("upgrade: could not start the handover thread: {err}");
            }
        }
    }

    /// Sends `msg` to systemd's notify socket, if the service has one
    /// (`Type=notify`). Best effort.
    pub fn notify(msg: &str) {
        let Some(path) = std::env::var_os("NOTIFY_SOCKET") else {
            return;
        };
        let Ok(sock) = std::os::unix::net::UnixDatagram::unbound() else {
            return;
        };
        let bytes = path.as_encoded_bytes();
        if let Some(name) = bytes.strip_prefix(b"@") {
            #[cfg(target_os = "linux")]
            {
                use std::os::linux::net::SocketAddrExt;
                if let Ok(addr) = std::os::unix::net::SocketAddr::from_abstract_name(name) {
                    let _ = sock.send_to_addr(msg.as_bytes(), &addr);
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = name;
            return;
        }
        let _ = sock.send_to(msg.as_bytes(), Path::new(&path));
    }

    /// Writes one message: kind, length, bytes, and `fd` riding along.
    fn send(ctl: &mut UnixStream, kind: u8, msg: &[u8], fd: Option<RawFd>) -> io::Result<()> {
        let mut head = [0u8; 5];
        head[0] = kind;
        head[1..].copy_from_slice(&(msg.len() as u32).to_le_bytes());
        match fd {
            None => {
                ctl.write_all(&head)?;
            }
            Some(fd) => {
                // The descriptor goes with the header's bytes; the body
                // follows as plain data.
                let mut iov = libc::iovec {
                    iov_base: head.as_mut_ptr().cast(),
                    iov_len: head.len(),
                };
                let space =
                    // SAFETY: a size computation.
                    unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
                let mut cbuf = vec![0u8; space];
                // SAFETY: msghdr is plain data; every pointer set in it
                // outlives the sendmsg call.
                unsafe {
                    let mut mh: libc::msghdr = std::mem::zeroed();
                    mh.msg_iov = &mut iov;
                    mh.msg_iovlen = 1;
                    mh.msg_control = cbuf.as_mut_ptr().cast();
                    mh.msg_controllen = space as _;
                    let cm = libc::CMSG_FIRSTHDR(&mh);
                    (*cm).cmsg_level = libc::SOL_SOCKET;
                    (*cm).cmsg_type = libc::SCM_RIGHTS;
                    (*cm).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
                    std::ptr::write_unaligned(libc::CMSG_DATA(cm).cast::<RawFd>(), fd);
                    let n = loop {
                        let n = libc::sendmsg(ctl.as_raw_fd(), &mh, 0);
                        if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
                        {
                            continue;
                        }
                        break n;
                    };
                    if n < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    if (n as usize) < head.len() {
                        ctl.write_all(&head[n as usize..])?;
                    }
                }
            }
        }
        ctl.write_all(msg)
    }

    /// Reads one message; `None` at the end of the stream.
    #[allow(clippy::type_complexity)]
    fn recv(ctl: &mut UnixStream) -> io::Result<Option<(u8, Vec<u8>, Option<OwnedFd>)>> {
        let mut head = [0u8; 5];
        let space =
            // SAFETY: a size computation.
            unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
        let mut cbuf = vec![0u8; space];
        let mut iov = libc::iovec {
            iov_base: head.as_mut_ptr().cast(),
            iov_len: head.len(),
        };
        let mut fd = None;
        // SAFETY: as in `send`; a descriptor received is owned from here.
        let n = unsafe {
            let mut mh: libc::msghdr = std::mem::zeroed();
            mh.msg_iov = &mut iov;
            mh.msg_iovlen = 1;
            mh.msg_control = cbuf.as_mut_ptr().cast();
            mh.msg_controllen = space as _;
            #[cfg(target_os = "linux")]
            let flags = libc::MSG_CMSG_CLOEXEC;
            #[cfg(not(target_os = "linux"))]
            let flags = 0;
            let n = loop {
                let n = libc::recvmsg(ctl.as_raw_fd(), &mut mh, flags);
                if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break n;
            };
            if n < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut cm = libc::CMSG_FIRSTHDR(&mh);
            while !cm.is_null() {
                if (*cm).cmsg_level == libc::SOL_SOCKET && (*cm).cmsg_type == libc::SCM_RIGHTS {
                    let raw = std::ptr::read_unaligned(libc::CMSG_DATA(cm).cast::<RawFd>());
                    set_cloexec(raw);
                    fd = Some(OwnedFd::from_raw_fd(raw));
                }
                cm = libc::CMSG_NXTHDR(&mh, cm);
            }
            n as usize
        };
        if n == 0 {
            return Ok(None);
        }
        ctl.read_exact(&mut head[n..])?;
        let len = u32::from_le_bytes(head[1..].try_into().expect("4 bytes")) as usize;
        let mut msg = vec![0u8; len];
        ctl.read_exact(&mut msg)?;
        Ok(Some((head[0], msg, fd)))
    }

    /// Turns a received socket back into a connection's stream.
    pub fn into_stream(fd: OwnedFd, unix: bool) -> io::Result<StreamFd> {
        let raw = fd.into_raw_fd();
        // SAFETY: we own `raw`; the session says which kind it is.
        Ok(if unix {
            let s = unsafe { std::os::unix::net::UnixStream::from_raw_fd(raw) };
            s.set_nonblocking(true)?;
            StreamFd::Unix(s)
        } else {
            let s = unsafe { std::net::TcpStream::from_raw_fd(raw) };
            s.set_nonblocking(true)?;
            StreamFd::Tcp(s)
        })
    }

    /// A handed-over connection's socket.
    pub enum StreamFd {
        Tcp(std::net::TcpStream),
        Unix(std::os::unix::net::UnixStream),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_round_trip() {
        let s = Session {
            unix: true,
            db: 7,
            authenticated: true,
            user: b"bob".to_vec(),
            resp3: true,
            name: Some(b"worker".to_vec()),
            lib_name: None,
            lib_ver: Some(b"5.0".to_vec()),
            no_evict: false,
            no_touch: true,
            multi: Some(vec![vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]]),
            multi_failed: false,
            watched: vec![(1, b"w".to_vec(), true), (0, b"x".to_vec(), false)],
            channels: vec![b"news".to_vec()],
            patterns: vec![b"n*".to_vec()],
            input: b"*1\r\n$4\r\nEXEC\r\n".to_vec(),
        };
        assert_eq!(Session::decode(&s.encode()), Some(s.clone()));
        assert_eq!(
            Session::decode(&Session::default().encode()),
            Some(Session {
                user: b"default".to_vec(),
                ..Session::default()
            })
        );
        // The default user's connections can go to a 0.2.0 server.
        assert_eq!(Session::default().encode()[0], SESSION_VERSION);
        let bytes = s.encode();
        assert_eq!(Session::decode(&bytes[..bytes.len() - 1]), None);
        assert_eq!(Session::decode(&[9]), None);
    }

    #[cfg(unix)]
    #[test]
    fn script_round_trip() {
        for from_eval in [false, true] {
            let s = crate::script::Exported {
                sha: "e0e1f9fabfc9d4800c877a703b823ac0578ff8db".into(),
                source: b"\nreturn '\xff'".to_vec(),
                flags: crate::script::Flags {
                    shebang: true,
                    no_writes: !from_eval,
                    allow_oom: from_eval,
                },
                from_eval,
            };
            let bytes = encode_script(&s);
            assert_eq!(decode_script(&bytes), Some(s));
            assert_eq!(decode_script(&bytes[..bytes.len() - 1]), None);
        }
    }
}
