//! RDB snapshot files, compatible with the format used by Redis and Valkey.
//!
//! NameoKV writes RDB version 11 using the plain (non-compact) value types,
//! which every server from Redis 7.2 / Valkey 7.2 onward can load. It reads
//! those plus the compact encodings (listpack, ziplist, intset, quicklist)
//! and LZF-compressed strings, so dumps from other servers load directly.

mod crc64;
mod decode;
mod encode;
mod lzf;
mod packed;

use std::fmt;
use std::fs::{self, File};
use std::io;
use std::path::Path;

use crate::db::Keyspace;

pub use decode::{LoadStats, RestoreError, read, read_prefix, restore};
pub use encode::{dump, write};
pub use packed::encode_listpack;

/// Version written into new files (`REDIS0011`).
pub const WRITE_VERSION: u32 = 11;
/// Newest version we know how to read.
pub const MAX_READ_VERSION: u32 = 13;

// Opcodes.
const OP_SLOT_INFO: u8 = 244;
const OP_FUNCTION2: u8 = 245;
const OP_FUNCTION_PRE_GA: u8 = 246;
const OP_MODULE_AUX: u8 = 247;
const OP_IDLE: u8 = 248;
const OP_FREQ: u8 = 249;
const OP_AUX: u8 = 250;
const OP_RESIZEDB: u8 = 251;
const OP_EXPIRETIME_MS: u8 = 252;
const OP_EXPIRETIME: u8 = 253;
const OP_SELECTDB: u8 = 254;
const OP_EOF: u8 = 255;

// Value types.
const TYPE_STRING: u8 = 0;
const TYPE_LIST: u8 = 1;
const TYPE_SET: u8 = 2;
const TYPE_ZSET: u8 = 3;
const TYPE_HASH: u8 = 4;
const TYPE_ZSET_2: u8 = 5;
const TYPE_HASH_ZIPLIST: u8 = 13;
const TYPE_LIST_ZIPLIST: u8 = 10;
const TYPE_SET_INTSET: u8 = 11;
const TYPE_ZSET_ZIPLIST: u8 = 12;
const TYPE_LIST_QUICKLIST: u8 = 14;
const TYPE_HASH_LISTPACK: u8 = 16;
const TYPE_ZSET_LISTPACK: u8 = 17;
const TYPE_LIST_QUICKLIST_2: u8 = 18;
const TYPE_SET_LISTPACK: u8 = 20;
/// Streams of the reference server 5.x (no deletion bookkeeping), 7.0
/// (first and max-deleted IDs, entries added, group read counters) and 7.2+
/// (consumers' active time). NameoKV writes the last.
const TYPE_STREAM_LISTPACKS: u8 = 15;
const TYPE_STREAM_LISTPACKS_2: u8 = 19;
const TYPE_STREAM_LISTPACKS_3: u8 = 21;
/// Redis 8.6: type 21 followed by the idempotent-producer (IDMP) state.
const TYPE_STREAM_LISTPACKS_4: u8 = 26;

#[derive(Debug)]
pub enum RdbError {
    Io(io::Error),
    BadMagic,
    UnsupportedVersion(u32),
    Truncated,
    Corrupt(&'static str),
    BadChecksum {
        expected: u64,
        actual: u64,
    },
    /// A value type or feature NameoKV does not support yet.
    Unsupported(String),
}

impl fmt::Display for RdbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RdbError::Io(e) => write!(f, "{e}"),
            RdbError::BadMagic => f.write_str("not an RDB file"),
            RdbError::UnsupportedVersion(v) => {
                write!(
                    f,
                    "RDB version {v} is newer than supported ({MAX_READ_VERSION})"
                )
            }
            RdbError::Truncated => f.write_str("unexpected end of file"),
            RdbError::Corrupt(what) => write!(f, "corrupt RDB: {what}"),
            RdbError::BadChecksum { expected, actual } => write!(
                f,
                "checksum mismatch (file says {expected:016x}, computed {actual:016x})"
            ),
            RdbError::Unsupported(what) => write!(f, "unsupported in this version: {what}"),
        }
    }
}

impl std::error::Error for RdbError {}

impl From<io::Error> for RdbError {
    fn from(e: io::Error) -> Self {
        RdbError::Io(e)
    }
}

/// Writes a snapshot atomically: to a temp file in the same directory,
/// fsynced, then renamed over `path`.
pub fn save_to_path(ks: &Keyspace, path: &Path) -> io::Result<()> {
    save_snapshot_to_path(ks.clone(), path)
}

/// [`save_to_path`] from a snapshot it owns ([`encode::write_snapshot`]).
pub fn save_snapshot_to_path(ks: Keyspace, path: &Path) -> io::Result<()> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    // Unique per call: an RDB save and an AOF rewrite may run at once.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = dir.join(format!("temp-{}-{n}.rdb", std::process::id()));
    let result = (|| {
        // Unbuffered: the writer gets whole blocks.
        let file = File::create(&tmp)?;
        encode::write_snapshot(ks, &file)?;
        file.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

pub fn load_from_path(path: &Path) -> Result<(Keyspace, LoadStats), RdbError> {
    let bytes = fs::read(path)?;
    read(&bytes)
}

#[cfg(test)]
mod tests;
