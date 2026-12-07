//! Clients blocked in `BLPOP` and friends.

use std::time::Instant;

use nameokv_protocol::Frame;
use tokio::sync::oneshot;

/// A blocked client, as the keyspace sees it.
pub struct Waiter {
    /// Database the command runs in.
    pub db: usize,
    /// Keys it is waiting on.
    pub keys: Vec<Vec<u8>>,
    /// The blocking command, retried whenever one of `keys` changes.
    pub args: Vec<Vec<u8>>,
    /// Where to send the reply once it is served.
    pub tx: oneshot::Sender<Frame>,
}

/// A blocked client, as its connection sees it.
pub struct Wait {
    pub id: u64,
    pub rx: oneshot::Receiver<Frame>,
    /// `None` waits forever (timeout 0).
    pub deadline: Option<Instant>,
    /// Sent if the deadline passes first.
    pub timeout_reply: Frame,
}

impl std::fmt::Debug for Wait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wait")
            .field("id", &self.id)
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl PartialEq for Wait {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Wait {}
