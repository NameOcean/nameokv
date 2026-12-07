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
    /// Directory for the RDB file.
    pub dir: PathBuf,
    pub dbfilename: String,
    /// Automatic snapshot rules; empty disables automatic snapshots.
    pub save_points: Vec<SavePoint>,
}

/// Same defaults as the reference implementation: `3600 1 300 100 60 10000`.
pub const DEFAULT_SAVE: &str = "3600 1 300 100 60 10000";

impl Default for Config {
    fn default() -> Self {
        Config {
            bind: "127.0.0.1".into(),
            port: 6379,
            dir: PathBuf::from("."),
            dbfilename: "dump.rdb".into(),
            save_points: parse_save_points(DEFAULT_SAVE).expect("valid default"),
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
