//! Server configuration.

use std::path::PathBuf;

/// "Snapshot after `seconds` if at least `changes` writes happened."
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavePoint {
    pub seconds: u64,
    pub changes: u64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind: String,
    pub port: u16,
    /// Number of databases (`SELECT 0` to `SELECT databases-1`).
    pub databases: usize,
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
            databases: crate::db::DEFAULT_DATABASES,
            dir: PathBuf::from("."),
            dbfilename: "dump.rdb".into(),
            save_points: parse_save_points(DEFAULT_SAVE).expect("valid default"),
            appendonly: false,
            appendfsync: Fsync::EverySec,
            appenddirname: "appendonlydir".into(),
            appendfilename: "appendonly.aof".into(),
            requirepass: None,
            protected_mode: true,
            maxclients: 10_000,
            timeout: 0,
            maxmemory: 0,
            maxmemory_policy: crate::evict::Policy::NoEviction,
            maxmemory_samples: 5,
            busy_reply_threshold: 5000,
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
