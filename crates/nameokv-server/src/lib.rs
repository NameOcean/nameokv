//! NameoKV server library: keyspace, command dispatch and the TCP accept loop.

pub mod cmd;
pub mod db;
pub mod glob;
pub mod server;
pub mod zset;

pub use db::Db;
pub use server::serve;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
