//! RDB snapshot files, compatible with the format used by Redis and Valkey.
//!
//! NameoKV writes RDB version 11 using the plain (non-compact) value types,
//! which every server from Redis 7.2 / Valkey 7.2 onward can load. It reads
//! those plus the compact encodings (listpack, ziplist, intset, quicklist)
//! and LZF-compressed strings, so dumps from other servers load directly:
//! `REDIS0001` to `REDIS0017` (Redis 8.12) and `VALKEY080`/`VALKEY081`
//! (Valkey 9.0, 9.2).
//!
//! From version 12 on the two servers number their new value types and
//! opcodes independently (Valkey's type 22 is not Redis's), so what a code
//! means depends on the magic: see [`Family`].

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
/// Version written instead when hash fields have their own deadline
/// (types 24 and 25 came with Redis 7.4's `REDIS0012`).
pub const FIELD_TTL_VERSION: u32 = 12;
/// Newest `REDIS` version we read (Redis 8.12 writes 17).
pub const MAX_READ_VERSION: u32 = 17;
/// `VALKEY` versions we read: 80 (Valkey 9.0, 9.1) and 81 (9.2).
pub const VALKEY_READ_VERSIONS: std::ops::RangeInclusive<u32> = 80..=81;

/// Whose numbering the type codes and opcodes past 21 / below 244 follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Family {
    /// `REDIS` magic, or a `DUMP` payload of version 79 or less.
    Redis,
    /// `VALKEY` magic, or a `DUMP` payload of version 80 or more (Valkey
    /// writes these from 9.0 on and keeps 12-79 for Redis files).
    Valkey,
}

impl Family {
    fn of_version(version: u32) -> Family {
        if version >= 80 {
            Family::Valkey
        } else {
            Family::Redis
        }
    }
}

// Opcodes.
/// Redis 8.12: the next key is exempt from eviction. No payload.
const OP_KEY_NOEVICT: u8 = 241;
/// Redis 8.10: a hash template (the field names shared by `TMPL_*_REF`
/// hashes): ID, count, the names.
const OP_HASH_TEMPLATE: u8 = 242;
/// Redis 8.6: module metadata attached to the next key.
const OP_KEY_META: u8 = 243;
/// Valkey 9.2: an inline replication command (forkless sync only).
const OP_VALKEY_UPDATE: u8 = 242;
/// Valkey 9.0: a cluster slot import in progress: job name, slot ranges.
const OP_VALKEY_SLOT_IMPORT: u8 = 243;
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
const TYPE_MODULE_PRE_GA: u8 = 6;
const TYPE_MODULE_2: u8 = 7;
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
/// Redis 8.8: type 26 with each group's NACKed entries (`XNACK`).
const TYPE_STREAM_LISTPACKS_5: u8 = 27;

// Redis value types from RDB 12 on (Valkey uses these numbers otherwise).
/// Redis 7.4 hashes with field TTLs (`HEXPIRE`): a table, then a listpack;
/// the release candidates' form, then the final one (with the minimum TTL
/// first and TTLs relative to it in the table form).
const TYPE_HASH_METADATA_PRE_GA: u8 = 22;
const TYPE_HASH_LISTPACK_EX_PRE_GA: u8 = 23;
const TYPE_HASH_METADATA: u8 = 24;
const TYPE_HASH_LISTPACK_EX: u8 = 25;
/// Redis 8.8 arrays (`AR*` commands), a type NameoKV doesn't have.
const TYPE_ARRAY: u8 = 28;
/// Redis 8.10 template hashes: the field names are kept once per template.
/// `DUMP` payloads carry the names (29, 31); RDB files refer to an
/// `OP_HASH_TEMPLATE` record by ID (30, 32).
const TYPE_HASH_TMPL_LP: u8 = 29;
const TYPE_HASH_TMPL_LP_REF: u8 = 30;
const TYPE_HASH_TMPL_ARRAY: u8 = 31;
const TYPE_HASH_TMPL_ARRAY_REF: u8 = 32;
/// Redis 8.12 roaring bitmaps, a type NameoKV doesn't have.
const TYPE_BITMAP: u8 = 33;
/// Redis 8.12 sets with member TTLs: a listpack, then a table.
const TYPE_SET_LISTPACK_EX: u8 = 34;
const TYPE_SET_METADATA: u8 = 35;
/// Redis 8.12 rate limiter state (only in builds with `ENABLE_GCRA`).
const TYPE_GCRA: u8 = 36;

// Valkey value types from RDB 80 on.
/// Valkey 9.0 hashes with field TTLs: field, value, expiry (-1 for none).
const VALKEY_TYPE_HASH_2: u8 = 22;
/// Valkey 9.2 path hashes, a type NameoKV doesn't have.
const VALKEY_TYPE_PATH_HASH: u8 = 23;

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
    /// A key in a database past the configured ones.
    NoDatabase {
        db: u64,
        databases: usize,
    },
}

impl fmt::Display for RdbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RdbError::Io(e) => write!(f, "{e}"),
            RdbError::BadMagic => f.write_str("not an RDB file"),
            RdbError::UnsupportedVersion(v) => write!(
                f,
                "RDB version {v} is not supported (this version reads REDIS0001 to \
                 REDIS{MAX_READ_VERSION:04} and VALKEY{:03} to VALKEY{:03})",
                VALKEY_READ_VERSIONS.start(),
                VALKEY_READ_VERSIONS.end()
            ),
            RdbError::Truncated => f.write_str("unexpected end of file"),
            RdbError::Corrupt(what) => write!(f, "corrupt RDB: {what}"),
            RdbError::BadChecksum { expected, actual } => write!(
                f,
                "checksum mismatch (file says {expected:016x}, computed {actual:016x})"
            ),
            RdbError::Unsupported(what) => write!(f, "unsupported in this version: {what}"),
            RdbError::NoDatabase { db, databases } => write!(
                f,
                "it has keys in database {db}, but only {databases} databases are configured \
                 (use --databases)"
            ),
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

pub fn load_from_path(path: &Path, databases: usize) -> Result<(Keyspace, LoadStats), RdbError> {
    let bytes = fs::read(path)?;
    read(&bytes, databases)
}

#[cfg(test)]
mod newer_tests;
#[cfg(test)]
mod tests;
