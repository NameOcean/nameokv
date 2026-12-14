//! Rebuilding the keyspace from an AOF directory.

use std::fs::{self, OpenOptions};
use std::path::Path;

use nameokv_protocol::{Frame, parse};

use super::{Manifest, manifest_path};
use crate::cmd::{self, Outcome};
use crate::config::Config;
use crate::db::{Db, Keyspace};
use crate::pubsub::Client;
use crate::rdb;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LoadReport {
    pub keys: usize,
    /// Commands replayed from the incremental files (and AOF-format base).
    pub commands: usize,
    /// Set when the last file ended in the middle of a command (a crash
    /// during a write); the file was cut back to the last complete command.
    pub truncated: Option<(String, u64)>,
}

/// Loads the AOF in `dir` into a keyspace of `databases` databases.
/// Returns `Ok(None)` if there is no manifest.
pub fn load(
    dir: &Path,
    basename: &str,
    databases: usize,
) -> Result<Option<(Keyspace, LoadReport)>, String> {
    let mpath = manifest_path(dir, basename);
    if !mpath.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(&mpath).map_err(|e| format!("{}: {e}", mpath.display()))?;
    let manifest = Manifest::parse(&text)?;
    let db = Db::with_config(Config {
        databases,
        ..Config::in_memory()
    });
    let mut report = LoadReport::default();

    if let Some(base) = &manifest.base {
        let path = dir.join(&base.name);
        let bytes = fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        // A base is an RDB file, or AOF commands optionally preceded by an
        // RDB image (the "RDB preamble").
        let rest = if bytes.starts_with(b"REDIS") || bytes.starts_with(b"VALKEY") {
            let (mut ks, _, used) =
                rdb::read_prefix(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
            ks.set_databases(databases).map_err(|i| {
                format!(
                    "{} has keys in database {i}, but only {databases} databases are \
                     configured (use --databases)",
                    path.display()
                )
            })?;
            *db.lock() = ks;
            &bytes[used..]
        } else {
            &bytes[..]
        };
        let last = manifest.incrs.is_empty();
        replay(&db, rest, &base.name, last, &mut report)?;
        if let Some((_, valid)) = &report.truncated {
            let preamble = (bytes.len() - rest.len()) as u64;
            truncate(&path, preamble + valid)?;
        }
    }

    for (i, incr) in manifest.incrs.iter().enumerate() {
        let path = dir.join(&incr.name);
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            // The newest incr may not have been created yet if we crashed
            // right after writing the manifest.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && i + 1 == manifest.incrs.len() => {
                Vec::new()
            }
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let last = i + 1 == manifest.incrs.len();
        replay(&db, &bytes, &incr.name, last, &mut report)?;
        if last {
            if let Some((_, valid)) = &report.truncated {
                truncate(&path, *valid)?;
            }
        }
    }

    let ks = std::mem::take(&mut *db.lock());
    report.keys = ks.len();
    Ok(Some((ks, report)))
}

fn truncate(path: &Path, len: u64) -> Result<(), String> {
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|f| f.set_len(len))
        .map_err(|e| format!("could not truncate {}: {e}", path.display()))
}

/// Executes the commands in `buf` against `db`. A partial command at the
/// very end is tolerated only in the last file of the log, and so is a
/// transaction whose `EXEC` never made it to disk: both are cut off.
fn replay(
    db: &Db,
    buf: &[u8],
    name: &str,
    last_file: bool,
    report: &mut LoadReport,
) -> Result<(), String> {
    let (mut client, _inbox) = Client::new(db.hub().clone());
    // Commands of an open transaction, and where its MULTI starts.
    let mut txn: Option<(usize, Vec<Frame>)> = None;
    let mut pos = 0;
    let mut run = |frame: Frame, at: &dyn Fn() -> String| -> Result<(), String> {
        if let Outcome::Reply(Frame::Error(e)) = cmd::execute(frame, db, &mut client) {
            if e.starts_with("ERR unknown command") {
                return Err(format!("{}: unsupported command: {e}", at()));
            }
            if e.starts_with("ERR DB index") {
                return Err(format!(
                    "{}: {e} (the log uses more databases than configured; \
                     use --databases)",
                    at()
                ));
            }
        }
        report.commands += 1;
        Ok(())
    };
    let incomplete = loop {
        if pos >= buf.len() {
            break None;
        }
        let at = |pos: usize| format!("{name} at byte {pos}");
        let parsed = match buf[pos] {
            b'*' => parse(&buf[pos..]),
            // Annotations such as "#TS:1700000000", one per line.
            b'#' => match buf[pos..].iter().position(|&b| b == b'\n') {
                Some(nl) => {
                    pos += nl + 1;
                    continue;
                }
                None => Ok(None), // cut off mid-annotation
            },
            _ => return Err(format!("{}: expected a command", at(pos))),
        };
        match parsed {
            Ok(Some((frame, used))) => {
                let start = pos;
                pos += used;
                let marker = match &frame {
                    Frame::Array(items) => match items.first() {
                        Some(Frame::Bulk(n)) if n.eq_ignore_ascii_case(b"MULTI") => Some(true),
                        Some(Frame::Bulk(n)) if n.eq_ignore_ascii_case(b"EXEC") => Some(false),
                        _ => None,
                    },
                    _ => None,
                };
                match (marker, &mut txn) {
                    (Some(true), Some(_)) => {
                        return Err(format!("{}: MULTI inside a transaction", at(start)));
                    }
                    (Some(true), None) => txn = Some((start, Vec::new())),
                    (Some(false), None) => {
                        return Err(format!("{}: EXEC without MULTI", at(start)));
                    }
                    (Some(false), Some(_)) => {
                        let (_, frames) = txn.take().expect("checked");
                        for frame in frames {
                            run(frame, &|| at(start))?;
                        }
                    }
                    (None, Some((_, frames))) => frames.push(frame),
                    (None, None) => run(frame, &|| at(start))?,
                }
            }
            Ok(None) => break Some(pos),
            Err(e) => return Err(format!("{}: {e}", at(pos))),
        }
    };
    // Where the valid part of the file ends, if it doesn't end at its end.
    let valid = match (&txn, incomplete) {
        (Some((multi_at, _)), _) => Some((*multi_at, "a transaction without EXEC")),
        (None, Some(at)) => Some((at, "an incomplete command")),
        (None, None) => None,
    };
    if let Some((valid, what)) = valid {
        if !last_file {
            return Err(format!("{name} ends with {what}"));
        }
        eprintln!(
            "WARNING: {name} ends with {what} (crash during a write?); \
             discarding the last {} bytes",
            buf.len() - valid
        );
        report.truncated = Some((name.to_string(), valid as u64));
    }
    Ok(())
}
