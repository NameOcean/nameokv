//! The connected clients as other connections see them, for `CLIENT LIST`,
//! `CLIENT KILL`, `CLIENT UNBLOCK` and `CLIENT PAUSE`.
//!
//! Each connection owns its [`crate::pubsub::Client`]; what others may read
//! or act on lives in a shared [`ClientInfo`], updated after every command
//! with relaxed atomic stores to fields only that connection writes.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

/// Milliseconds since the process started, for idle times.
pub fn now_ms() -> u64 {
    crate::clock::coarse_ms()
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

pub struct ClientInfo {
    pub id: u64,
    /// `ip:port` of the peer and of our end; empty for internal clients.
    pub addr: String,
    pub laddr: String,
    pub fd: i64,
    /// Connected through the unix socket (`U` in `CLIENT LIST`); set
    /// before its first command.
    pub unix_socket: AtomicBool,
    /// The user the connection acts as.
    user: Mutex<Arc<crate::acl::User>>,
    created_ms: u64,
    last_active_ms: AtomicU64,
    pub db: AtomicUsize,
    name: Mutex<Option<Vec<u8>>>,
    lib_name: Mutex<Option<Vec<u8>>>,
    lib_ver: Mutex<Option<Vec<u8>>>,
    /// Statistics slot of the last command, plus one (0: none yet).
    last_cmd: AtomicUsize,
    pub sub: AtomicUsize,
    pub psub: AtomicUsize,
    /// Queued commands in an open `MULTI`, or -1.
    pub multi: AtomicI64,
    pub watch: AtomicUsize,
    /// The blocking command's waiter id, 0 when not blocked.
    pub waiter: AtomicU64,
    pub no_evict: AtomicBool,
    pub no_touch: AtomicBool,
    /// Speaks RESP3 (after `HELLO 3`) instead of RESP2.
    pub resp3: AtomicBool,
    killed: AtomicBool,
    /// Asked to go over to the new process (graceful upgrade).
    handing_over: AtomicBool,
    pub net_in: AtomicU64,
    pub net_out: AtomicU64,
    pub cmds: AtomicU64,
    /// Wakes the connection to close it (shared with the pub/sub queue).
    kill: Arc<Notify>,
}

impl ClientInfo {
    pub fn new(
        id: u64,
        addr: String,
        laddr: String,
        fd: i64,
        user: Arc<crate::acl::User>,
        kill: Arc<Notify>,
    ) -> ClientInfo {
        let now = now_ms();
        ClientInfo {
            id,
            addr,
            laddr,
            fd,
            unix_socket: AtomicBool::new(false),
            user: Mutex::new(user),
            created_ms: now,
            last_active_ms: AtomicU64::new(now),
            db: AtomicUsize::new(0),
            name: Mutex::new(None),
            lib_name: Mutex::new(None),
            lib_ver: Mutex::new(None),
            last_cmd: AtomicUsize::new(0),
            sub: AtomicUsize::new(0),
            psub: AtomicUsize::new(0),
            multi: AtomicI64::new(-1),
            watch: AtomicUsize::new(0),
            waiter: AtomicU64::new(0),
            no_evict: AtomicBool::new(false),
            no_touch: AtomicBool::new(false),
            resp3: AtomicBool::new(false),
            killed: AtomicBool::new(false),
            handing_over: AtomicBool::new(false),
            net_in: AtomicU64::new(0),
            net_out: AtomicU64::new(0),
            cmds: AtomicU64::new(0),
            kill,
        }
    }

    pub fn set_user(&self, user: Arc<crate::acl::User>) {
        *lock(&self.user) = user;
    }

    pub fn user(&self) -> Arc<crate::acl::User> {
        Arc::clone(&lock(&self.user))
    }

    pub fn set_name(&self, name: Option<Vec<u8>>) {
        *lock(&self.name) = name;
    }

    pub fn name(&self) -> Option<Vec<u8>> {
        lock(&self.name).clone()
    }

    pub fn set_lib(&self, name: Option<Vec<u8>>, ver: Option<Vec<u8>>) {
        if let Some(n) = name {
            *lock(&self.lib_name) = Some(n);
        }
        if let Some(v) = ver {
            *lock(&self.lib_ver) = Some(v);
        }
    }

    /// Notes a finished command.
    pub fn after_command(&self, slot: Option<usize>, now_ms: u64) {
        self.last_cmd
            .store(slot.map_or(0, |s| s + 1), Ordering::Relaxed);
        self.last_active_ms.store(now_ms, Ordering::Relaxed);
        self.cmds.fetch_add(1, Ordering::Relaxed);
    }

    pub fn age_secs(&self) -> u64 {
        now_ms().saturating_sub(self.created_ms) / 1000
    }

    pub fn idle_secs(&self) -> u64 {
        now_ms().saturating_sub(self.last_active_ms.load(Ordering::Relaxed)) / 1000
    }

    pub fn is_pubsub(&self) -> bool {
        self.sub.load(Ordering::Relaxed) + self.psub.load(Ordering::Relaxed) > 0
    }

    /// Asks the connection to close (after its current reply).
    pub fn kill(&self) {
        self.killed.store(true, Ordering::Release);
        self.kill.notify_one();
    }

    /// Asks the connection to go over to the new process at its next
    /// command boundary (graceful upgrade).
    pub fn hand_over(&self) {
        if !self.handing_over.swap(true, Ordering::AcqRel) {
            self.kill.notify_one();
        }
    }

    pub fn is_handing_over(&self) -> bool {
        self.handing_over.load(Ordering::Acquire)
    }

    /// The `CLIENT SETINFO` library name and version.
    pub fn lib(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        (lock(&self.lib_name).clone(), lock(&self.lib_ver).clone())
    }

    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::Acquire)
    }

    /// The `CLIENT LIST` line for this client (without the newline).
    pub fn line(&self) -> String {
        let mut flags = String::new();
        if self.is_killed() {
            flags.push('A');
        }
        if self.waiter.load(Ordering::Relaxed) != 0 {
            flags.push('b');
        }
        if self.unix_socket.load(Ordering::Relaxed) {
            flags.push('U');
        }
        if self.no_evict.load(Ordering::Relaxed) {
            flags.push('e');
        }
        if self.is_pubsub() {
            flags.push('P');
        }
        if self.no_touch.load(Ordering::Relaxed) {
            flags.push('T');
        }
        let multi = self.multi.load(Ordering::Relaxed);
        if multi >= 0 {
            flags.push('x');
        }
        if flags.is_empty() {
            flags.push('N');
        }
        let text = |v: &Mutex<Option<Vec<u8>>>| {
            lock(v)
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default()
        };
        let cmd = match self.last_cmd.load(Ordering::Relaxed) {
            0 => "NULL",
            n => crate::cmd::command_name(n - 1),
        };
        format!(
            "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={flags} db={} sub={} \
             psub={} ssub=0 multi={multi} watch={} qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 \
             rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={cmd} user={} \
             redir=-1 resp={} lib-name={} lib-ver={} io-thread=0 tot-net-in={} tot-net-out={} \
             tot-cmds={}",
            self.id,
            self.addr,
            self.laddr,
            self.fd,
            text(&self.name),
            self.age_secs(),
            self.idle_secs(),
            self.db.load(Ordering::Relaxed),
            self.sub.load(Ordering::Relaxed),
            self.psub.load(Ordering::Relaxed),
            self.watch.load(Ordering::Relaxed),
            String::from_utf8_lossy(&self.user().name),
            if self.resp3.load(Ordering::Relaxed) {
                3
            } else {
                2
            },
            text(&self.lib_name),
            text(&self.lib_ver),
            self.net_in.load(Ordering::Relaxed),
            self.net_out.load(Ordering::Relaxed),
            self.cmds.load(Ordering::Relaxed),
        )
    }
}

/// What `CLIENT PAUSE` holds back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PauseMode {
    /// Commands that may change data (and `EVAL`, `PUBLISH`, ...).
    Write,
    All,
    /// An upgrade in place: what `Write` holds, and changes to the script
    /// cache. Clients can't lift it.
    Upgrade,
}

struct Pause {
    until: Instant,
    mode: PauseMode,
}

/// Every network connection, and the pause state.
#[derive(Default)]
pub struct Registry {
    clients: Mutex<BTreeMap<u64, Arc<ClientInfo>>>,
    pause: Mutex<Option<Pause>>,
    /// Fast check: is a pause possibly in effect?
    paused: AtomicBool,
    /// Notified when a pause is lifted.
    unpaused: Notify,
}

impl Registry {
    pub fn add(&self, info: Arc<ClientInfo>) {
        lock(&self.clients).insert(info.id, info);
    }

    pub fn remove(&self, id: u64) {
        lock(&self.clients).remove(&id);
    }

    pub fn get(&self, id: u64) -> Option<Arc<ClientInfo>> {
        lock(&self.clients).get(&id).cloned()
    }

    /// All clients, by id.
    pub fn all(&self) -> Vec<Arc<ClientInfo>> {
        lock(&self.clients).values().cloned().collect()
    }

    pub fn count(&self, pred: impl Fn(&ClientInfo) -> bool) -> usize {
        lock(&self.clients).values().filter(|c| pred(c)).count()
    }

    /// `CLIENT PAUSE`: a later end wins; the mode is the new one, except
    /// that an upgrade's stays.
    pub fn pause(&self, d: Duration, mode: PauseMode) {
        let until = crate::clock::deadline_in(d);
        let mut p = lock(&self.pause);
        let until = match &*p {
            Some(old) if old.until > until => old.until,
            _ => until,
        };
        let mode = match &*p {
            Some(p) if p.mode == PauseMode::Upgrade => PauseMode::Upgrade,
            _ => mode,
        };
        *p = Some(Pause { until, mode });
        self.paused.store(true, Ordering::Release);
    }

    /// `CLIENT UNPAUSE`. An upgrade's pause stays: a write let through now
    /// would be missing in the new process.
    pub fn unpause(&self) {
        let mut p = lock(&self.pause);
        if p.as_ref().is_some_and(|p| p.mode == PauseMode::Upgrade) {
            return;
        }
        *p = None;
        drop(p);
        self.lifted();
    }

    /// Lifts the pause of an upgrade that was given up.
    pub fn end_upgrade(&self) {
        *lock(&self.pause) = None;
        self.lifted();
    }

    fn lifted(&self) {
        self.paused.store(false, Ordering::Release);
        self.unpaused.notify_waiters();
    }

    /// The pause in effect now, if any (expired pauses are cleared).
    pub fn paused(&self) -> Option<PauseMode> {
        if !self.paused.load(Ordering::Acquire) {
            return None;
        }
        let mut p = lock(&self.pause);
        match &*p {
            Some(pause) if pause.until > Instant::now() => Some(pause.mode),
            _ => {
                *p = None;
                self.paused.store(false, Ordering::Release);
                self.unpaused.notify_waiters();
                None
            }
        }
    }

    /// Waits until no pause is in effect, or the current one may have
    /// changed (`CLIENT UNPAUSE`, a new `CLIENT PAUSE`, its end).
    pub async fn wait_unpaused(&self) {
        let until = match &*lock(&self.pause) {
            Some(p) => p.until,
            None => return,
        };
        let notified = self.unpaused.notified();
        tokio::select! {
            () = notified => {}
            () = tokio::time::sleep_until(until.into()) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pauses_extend_and_expire() {
        let r = Registry::default();
        assert_eq!(r.paused(), None);
        r.pause(Duration::from_millis(50), PauseMode::All);
        r.pause(Duration::from_millis(1), PauseMode::Write);
        // The later end stays, the newer mode applies.
        assert_eq!(r.paused(), Some(PauseMode::Write));
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(r.paused(), None);
        r.pause(Duration::from_secs(10), PauseMode::All);
        r.unpause();
        assert_eq!(r.paused(), None);
        // Clients can't lift or loosen an upgrade's.
        r.pause(Duration::from_secs(10), PauseMode::Upgrade);
        r.pause(Duration::from_millis(1), PauseMode::Write);
        r.unpause();
        assert_eq!(r.paused(), Some(PauseMode::Upgrade));
        r.end_upgrade();
        assert_eq!(r.paused(), None);
    }

    #[test]
    fn list_lines() {
        let info = ClientInfo::new(
            7,
            "1.2.3.4:5".into(),
            "1.2.3.4:6379".into(),
            9,
            crate::acl::User::internal(),
            Arc::default(),
        );
        info.set_name(Some(b"app".to_vec()));
        info.multi.store(2, Ordering::Relaxed);
        let line = info.line();
        assert!(
            line.starts_with("id=7 addr=1.2.3.4:5 laddr=1.2.3.4:6379 fd=9 name=app "),
            "{line}"
        );
        assert!(
            line.contains(" flags=x db=0 ") && line.contains(" multi=2 "),
            "{line}"
        );
        assert!(line.contains(" cmd=NULL "), "{line}");
        info.kill();
        assert!(info.is_killed() && info.line().contains(" flags=Ax "));

        let info = ClientInfo::new(
            8,
            "/run/k.sock:0".into(),
            "/run/k.sock:0".into(),
            9,
            crate::acl::User::internal(),
            Arc::default(),
        );
        info.unix_socket.store(true, Ordering::Relaxed);
        let line = info.line();
        assert!(
            line.starts_with("id=8 addr=/run/k.sock:0 laddr=/run/k.sock:0 fd=9 ")
                && line.contains(" flags=U db=0 "),
            "{line}"
        );
    }
}
