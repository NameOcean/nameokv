//! Server configuration.

use std::path::PathBuf;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// "Snapshot after `seconds` if at least `changes` writes happened."
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavePoint {
    pub seconds: u64,
    pub changes: u64,
}

/// Startup settings. Those `CONFIG SET` can change at runtime are copied
/// into [`Live`] (`Persistence::live`), which is what the server reads.
#[derive(Debug, Clone)]
pub struct Config {
    pub bind: String,
    /// TCP port; 0 listens on no TCP port (then `unixsocket` must be set).
    pub port: u16,
    /// Also listen on this unix socket.
    pub unixsocket: Option<PathBuf>,
    /// Permissions of the socket file (`0o770`); 0 leaves them to the umask.
    pub unixsocketperm: u32,
    /// Group (name or number) the socket file is given to after binding.
    pub unixsocketgroup: Option<String>,
    /// Number of databases (`SELECT 0` to `SELECT databases-1`).
    pub databases: usize,
    /// Threads serving connections, each with its own single-threaded
    /// runtime; 0 means one per CPU the process may run on.
    pub connection_threads: usize,
    /// Directory for the RDB file.
    pub dir: PathBuf,
    pub dbfilename: String,
    /// Automatic snapshot rules; empty disables automatic snapshots.
    pub save_points: Vec<SavePoint>,
    /// Log every write to an append-only file.
    pub appendonly: bool,
    pub appendfsync: Fsync,
    /// Directory (inside `dir`) holding the AOF files and manifest.
    pub appenddirname: String,
    /// Base name of the AOF files.
    pub appendfilename: String,
    /// Password of the default user; `None` lets every client in.
    pub requirepass: Option<String>,
    /// TCP port for TLS connections (0: none).
    pub tls_port: u16,
    pub tls: crate::tls::Settings,
    /// Users from the config file or the ACL file, with their rules.
    pub acl_users: Vec<(Vec<u8>, crate::acl::Rules)>,
    /// Where `ACL LOAD` and `ACL SAVE` keep the users.
    pub aclfile: Option<PathBuf>,
    /// New users may use every channel (`acl-pubsub-default allchannels`).
    pub acl_all_channels: bool,
    /// Entries kept by `ACL LOG`.
    pub acllog_max_len: usize,
    /// Without a password, accept connections only from loopback.
    pub protected_mode: bool,
    /// Most clients connected at once.
    pub maxclients: usize,
    /// Close clients idle for this many seconds (0 = never).
    pub timeout: u64,
    /// Memory limit in bytes (0 = none).
    pub maxmemory: u64,
    pub maxmemory_policy: crate::evict::Policy,
    /// Keys sampled per database when looking for LRU/LFU candidates.
    pub maxmemory_samples: usize,
    /// How long a script may run before other clients get `BUSY` replies
    /// (and `SCRIPT KILL` becomes possible), in milliseconds.
    pub busy_reply_threshold: u64,
    /// Background task frequency (reported in `INFO`; 1..=500).
    pub hz: u64,
    /// Commands slower than this many microseconds go to the slow log
    /// (-1 = never, 0 = every command).
    pub slowlog_log_slower_than: i64,
    pub slowlog_max_len: usize,
    /// `notify-keyspace-events`, as [`crate::notify`] flags (0 = off).
    pub notify_keyspace_events: u32,
    /// Where to write the process id at startup (removed on exit).
    pub pidfile: Option<PathBuf>,
    /// Where log lines go; `None` = standard error.
    pub logfile: Option<PathBuf>,
    /// When collections stay compact (`hash-max-listpack-entries`, ...).
    pub encodings: crate::limits::Limits,
    /// The config file the server started from, as an absolute path.
    /// `CONFIG REWRITE` writes to it.
    pub config_file: Option<PathBuf>,
}

/// When the append-only file is flushed to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fsync {
    /// After every write batch, before replying. Safest, slowest.
    Always,
    /// Once per second in the background. At most ~1s of writes lost on a
    /// power failure; nothing lost if only the process crashes.
    EverySec,
    /// Leave it to the operating system.
    No,
}

impl Fsync {
    pub fn from_u8(n: u8) -> Fsync {
        match n {
            0 => Fsync::Always,
            1 => Fsync::EverySec,
            _ => Fsync::No,
        }
    }

    pub fn parse(s: &str) -> Result<Fsync, String> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Ok(Fsync::Always),
            "everysec" => Ok(Fsync::EverySec),
            "no" => Ok(Fsync::No),
            _ => Err(format!(
                "invalid appendfsync value: {s} (always|everysec|no)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Fsync::Always => "always",
            Fsync::EverySec => "everysec",
            Fsync::No => "no",
        }
    }
}

/// AOF file names end up in the manifest, which is whitespace-separated.
pub fn validate_file_name(kind: &str, name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.contains(['/', '\\', '"', '\''])
        || name.chars().any(char::is_whitespace)
    {
        return Err(format!("invalid {kind}: {name:?}"));
    }
    Ok(())
}

/// Same defaults as the reference implementation: `3600 1 300 100 60 10000`.
pub const DEFAULT_SAVE: &str = "3600 1 300 100 60 10000";

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: "127.0.0.1".into(),
            port: 6379,
            unixsocket: None,
            unixsocketperm: 0,
            unixsocketgroup: None,
            databases: crate::db::DEFAULT_DATABASES,
            connection_threads: 0,
            dir: PathBuf::from("."),
            dbfilename: "dump.rdb".into(),
            save_points: parse_save_points(DEFAULT_SAVE).expect("valid default"),
            appendonly: false,
            appendfsync: Fsync::EverySec,
            appenddirname: "appendonlydir".into(),
            appendfilename: "appendonly.aof".into(),
            requirepass: None,
            tls_port: 0,
            tls: crate::tls::Settings::default(),
            acl_users: Vec::new(),
            aclfile: None,
            acl_all_channels: false,
            acllog_max_len: 128,
            protected_mode: true,
            maxclients: 10_000,
            timeout: 0,
            maxmemory: 0,
            maxmemory_policy: crate::evict::Policy::NoEviction,
            maxmemory_samples: 5,
            busy_reply_threshold: 5000,
            hz: 10,
            slowlog_log_slower_than: 10_000,
            slowlog_max_len: 128,
            notify_keyspace_events: 0,
            pidfile: None,
            logfile: None,
            encodings: crate::limits::Limits::default(),
            config_file: None,
        }
    }
}

impl Config {
    /// A config for tests and embedding: nothing is ever written to disk
    /// unless a command asks for it.
    pub fn in_memory() -> Self {
        Config {
            save_points: Vec::new(),
            ..Config::default()
        }
    }

    pub fn aof_dir(&self) -> PathBuf {
        self.dir.join(&self.appenddirname)
    }

    pub fn rdb_path(&self) -> PathBuf {
        self.dir.join(&self.dbfilename)
    }

    /// The `save` setting rendered back as `"<seconds> <changes> ..."`.
    pub fn save_string(&self) -> String {
        self.save_points
            .iter()
            .map(|p| format!("{} {}", p.seconds, p.changes))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Parses `"3600 1 300 100"` into save points. An empty string disables saving.
pub fn parse_save_points(s: &str) -> Result<Vec<SavePoint>, String> {
    let nums: Vec<u64> = s
        .split_whitespace()
        .map(|n| n.parse().map_err(|_| format!("invalid save value: {n}")))
        .collect::<Result<_, _>>()?;
    if nums.len() % 2 != 0 {
        return Err("save needs pairs of <seconds> <changes>".into());
    }
    Ok(nums
        .chunks_exact(2)
        .map(|p| SavePoint {
            seconds: p[0],
            changes: p[1],
        })
        .collect())
}

/// The settings `CONFIG SET` can change while the server runs.
pub struct Live {
    maxmemory: AtomicU64,
    maxmemory_policy: RwLock<crate::evict::Policy>,
    maxmemory_samples: AtomicUsize,
    timeout: AtomicU64,
    maxclients: AtomicUsize,
    protected_mode: AtomicBool,
    requirepass: RwLock<Option<String>>,
    acl: crate::acl::Acl,
    tls: crate::tls::Tls,
    busy_reply_threshold: AtomicU64,
    save_points: RwLock<Vec<SavePoint>>,
    appendfsync: std::sync::atomic::AtomicU8,
    hz: AtomicU64,
    notify_events: std::sync::atomic::AtomicU32,
}

fn read<T: Clone>(l: &RwLock<T>) -> T {
    l.read().unwrap_or_else(|p| p.into_inner()).clone()
}

fn write<T>(l: &RwLock<T>, v: T) {
    *l.write().unwrap_or_else(|p| p.into_inner()) = v;
}

impl Live {
    pub fn new(cfg: &Config) -> Live {
        Live {
            maxmemory: AtomicU64::new(cfg.maxmemory),
            maxmemory_policy: RwLock::new(cfg.maxmemory_policy),
            maxmemory_samples: AtomicUsize::new(cfg.maxmemory_samples),
            timeout: AtomicU64::new(cfg.timeout),
            maxclients: AtomicUsize::new(cfg.maxclients),
            protected_mode: AtomicBool::new(cfg.protected_mode),
            requirepass: RwLock::new(cfg.requirepass.clone()),
            tls: crate::tls::Tls::new(cfg.tls.clone()),
            acl: crate::acl::Acl::new(
                cfg.requirepass.as_deref(),
                cfg.acl_users.clone(),
                cfg.acl_all_channels,
                cfg.acllog_max_len,
            ),
            busy_reply_threshold: AtomicU64::new(cfg.busy_reply_threshold),
            save_points: RwLock::new(cfg.save_points.clone()),
            appendfsync: std::sync::atomic::AtomicU8::new(cfg.appendfsync as u8),
            hz: AtomicU64::new(cfg.hz.clamp(1, 500)),
            notify_events: std::sync::atomic::AtomicU32::new(cfg.notify_keyspace_events),
        }
    }

    pub fn maxmemory(&self) -> u64 {
        self.maxmemory.load(Ordering::Relaxed)
    }
    pub fn set_maxmemory(&self, v: u64) {
        self.maxmemory.store(v, Ordering::Relaxed);
    }
    pub fn maxmemory_policy(&self) -> crate::evict::Policy {
        read(&self.maxmemory_policy)
    }
    pub fn set_maxmemory_policy(&self, v: crate::evict::Policy) {
        crate::evict::set_lfu(v.is_lfu());
        write(&self.maxmemory_policy, v);
    }
    pub fn maxmemory_samples(&self) -> usize {
        self.maxmemory_samples.load(Ordering::Relaxed)
    }
    pub fn set_maxmemory_samples(&self, v: usize) {
        self.maxmemory_samples.store(v, Ordering::Relaxed);
    }
    /// Idle client timeout in seconds (0 = never).
    pub fn timeout(&self) -> u64 {
        self.timeout.load(Ordering::Relaxed)
    }
    pub fn set_timeout(&self, v: u64) {
        self.timeout.store(v, Ordering::Relaxed);
    }
    pub fn maxclients(&self) -> usize {
        self.maxclients.load(Ordering::Relaxed)
    }
    pub fn set_maxclients(&self, v: usize) {
        self.maxclients.store(v, Ordering::Relaxed);
    }
    pub fn protected_mode(&self) -> bool {
        self.protected_mode.load(Ordering::Relaxed)
    }
    pub fn set_protected_mode(&self, v: bool) {
        self.protected_mode.store(v, Ordering::Relaxed);
    }
    pub fn requirepass(&self) -> Option<String> {
        read(&self.requirepass)
    }
    pub fn set_requirepass(&self, v: Option<String>) {
        self.acl.set_default_password(v.as_deref());
        write(&self.requirepass, v);
    }
    /// The users and what they may do.
    pub fn acl(&self) -> &crate::acl::Acl {
        &self.acl
    }
    pub fn tls(&self) -> &crate::tls::Tls {
        &self.tls
    }
    /// Whether the default user needs a password.
    pub fn has_password(&self) -> bool {
        !self.acl.default_user().rules().nopass
    }
    /// Milliseconds a script runs before other clients get `BUSY`.
    pub fn busy_reply_threshold(&self) -> u64 {
        self.busy_reply_threshold.load(Ordering::Relaxed)
    }
    pub fn set_busy_reply_threshold(&self, v: u64) {
        self.busy_reply_threshold.store(v, Ordering::Relaxed);
    }
    pub fn save_points(&self) -> Vec<SavePoint> {
        read(&self.save_points)
    }
    pub fn set_save_points(&self, v: Vec<SavePoint>) {
        write(&self.save_points, v);
    }
    pub fn appendfsync(&self) -> Fsync {
        Fsync::from_u8(self.appendfsync.load(Ordering::Relaxed))
    }
    pub fn set_appendfsync(&self, v: Fsync) {
        self.appendfsync.store(v as u8, Ordering::Relaxed);
    }
    /// Background task frequency (reported only; the tasks here run on
    /// their own timers).
    pub fn hz(&self) -> u64 {
        self.hz.load(Ordering::Relaxed)
    }
    pub fn set_hz(&self, v: u64) {
        self.hz.store(v, Ordering::Relaxed);
    }
    /// `notify-keyspace-events`, as [`crate::notify`] flags.
    #[inline]
    pub fn notify_events(&self) -> u32 {
        self.notify_events.load(Ordering::Relaxed)
    }
    pub fn set_notify_events(&self, v: u32) {
        self.notify_events.store(v, Ordering::Relaxed);
    }
    /// The `save` setting as `"<seconds> <changes> ..."`.
    pub fn save_string(&self) -> String {
        self.save_points()
            .iter()
            .map(|p| format!("{} {}", p.seconds, p.changes))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_save_points() {
        assert_eq!(parse_save_points("").unwrap(), vec![]);
        assert_eq!(
            parse_save_points("60 1000").unwrap(),
            vec![SavePoint {
                seconds: 60,
                changes: 1000
            }]
        );
        assert!(parse_save_points("60").is_err());
        assert!(parse_save_points("x 1").is_err());
        assert_eq!(Config::default().save_string(), DEFAULT_SAVE);
    }
}
