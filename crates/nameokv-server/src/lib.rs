//! NameoKV server library: keyspace, command dispatch and the TCP accept loop.

pub mod aof;
pub mod block;
pub mod clock;
pub mod cmd;
pub mod config;
pub mod db;
pub mod glob;
pub mod persist;
pub mod pubsub;
pub mod rdb;
pub mod scan;
pub mod server;
pub mod tx;
pub mod zset;

pub use config::Config;
pub use db::Db;
pub use server::serve;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
