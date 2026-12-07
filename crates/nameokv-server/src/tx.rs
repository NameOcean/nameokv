//! Per-connection transaction state: `MULTI` / `EXEC` / `WATCH`.

use std::time::Instant;

#[derive(Debug, Default)]
pub struct Tx {
    /// Commands queued since `MULTI`; `None` outside a transaction.
    pub queued: Option<Vec<Vec<Vec<u8>>>>,
    /// A command could not be queued; `EXEC` will discard the transaction.
    pub failed: bool,
    /// Keys watched since the last `EXEC`, `DISCARD` or `UNWATCH`.
    pub watched: Vec<Watch>,
}

#[derive(Debug)]
pub struct Watch {
    pub db: usize,
    pub key: Vec<u8>,
    /// The key's version when it was watched.
    pub version: u64,
    /// The key's expiry when it was watched: if that passes before `EXEC`,
    /// the key changed (it's gone).
    pub deadline: Option<Instant>,
}
