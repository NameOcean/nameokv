//! NameoKV server library: keyspace, command dispatch and the TCP accept loop.

pub mod acl;
pub mod alloc;
pub mod aof;
pub mod block;
pub mod clients;
pub mod clock;
pub mod cmd;
pub mod conffile;
pub mod config;
pub mod db;
pub mod dict;
pub mod evict;
pub mod glob;
pub mod hll;
pub mod key;
pub mod limits;
pub mod members;
pub mod notify;
pub mod persist;
pub mod pubsub;
pub mod rdb;
pub mod scan;
pub mod script;
pub mod server;
pub mod sharded;
pub mod stats;
pub mod stream;
pub mod table;
pub mod tls;
pub mod tx;
pub mod upgrade;
pub mod zset;

pub use config::Config;
pub use db::Db;
pub use server::{Listener, serve, serve_all};

/// Unit tests count memory too, so `maxmemory` can be exercised.
#[cfg(test)]
#[global_allocator]
static ALLOC: alloc::Counting = alloc::Counting;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The commit this binary was built from (8 hex digits, `00000000` if
/// unknown).
pub const GIT_SHA: &str = env!("NAMEOKV_GIT_SHA");
/// `1` if the checkout had uncommitted changes.
pub const GIT_DIRTY: &str = env!("NAMEOKV_GIT_DIRTY");
/// The target triple, e.g. `x86_64-unknown-linux-musl`.
pub const TARGET: &str = env!("NAMEOKV_TARGET");

/// `0.1.0 (1a2b3c4d, x86_64-unknown-linux-musl)`.
pub fn long_version() -> String {
    let dirty = if GIT_DIRTY == "1" { "-dirty" } else { "" };
    format!("{VERSION} ({GIT_SHA}{dirty}, {TARGET})")
}
