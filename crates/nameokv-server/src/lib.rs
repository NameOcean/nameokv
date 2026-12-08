//! NameoKV server library: keyspace, command dispatch and the TCP accept loop.

pub mod alloc;
pub mod aof;
pub mod block;
pub mod clients;
pub mod clock;
pub mod cmd;
pub mod conffile;
pub mod config;
pub mod db;
pub mod evict;
pub mod glob;
pub mod hll;
pub mod persist;
pub mod pubsub;
pub mod rdb;
pub mod scan;
pub mod script;
pub mod server;
pub mod stats;
pub mod table;
pub mod tx;
pub mod zset;

pub use config::Config;
pub use db::Db;
pub use server::{serve, serve_all};

/// Unit tests count memory too, so `maxmemory` can be exercised.
#[cfg(test)]
#[global_allocator]
static ALLOC: alloc::Counting = alloc::Counting;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
