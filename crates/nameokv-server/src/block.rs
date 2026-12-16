//! Clients blocked in `BLPOP` and friends.

use std::sync::Arc;
use std::time::Instant;

use nameokv_protocol::Frame;
use tokio::sync::oneshot;

use crate::clients::ClientInfo;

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
    /// The connection, to tell whether it is still there.
    pub client: Arc<ClientInfo>,
}

impl Waiter {
    /// True once the client has closed its connection or was killed, which
    /// its task may not have got to yet. An element popped for it would be
    /// lost; one thread that takes events in order, as in the reference
    /// server, sees the close before any later push.
    pub fn is_gone(&self) -> bool {
        self.client.is_killed() || hung_up(self.client.fd)
    }
}

/// True if the peer has closed its end of the socket `fd` (negative: there
/// is none). The connection's task drops its waiter before the socket, so
/// the number is still that connection's.
#[cfg(target_os = "linux")]
fn hung_up(fd: i64) -> bool {
    let Ok(fd @ 0..) = libc::c_int::try_from(fd) else {
        return false;
    };
    let mut p = libc::pollfd {
        fd,
        events: libc::POLLRDHUP,
        revents: 0,
    };
    // SAFETY: one valid pollfd; a zero timeout returns at once.
    let n = unsafe { libc::poll(&mut p, 1, 0) };
    n == 1 && p.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0
}

/// As on Linux, except that a close behind unread input isn't seen.
#[cfg(all(unix, not(target_os = "linux")))]
fn hung_up(fd: i64) -> bool {
    let Ok(fd @ 0..) = libc::c_int::try_from(fd) else {
        return false;
    };
    let mut byte = 0u8;
    // SAFETY: one writable byte; MSG_PEEK leaves the input in place and
    // MSG_DONTWAIT returns at once.
    let n = unsafe {
        libc::recv(
            fd,
            (&raw mut byte).cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    n == 0
        || (n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::ConnectionReset)
}

#[cfg(not(unix))]
fn hung_up(_fd: i64) -> bool {
    false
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
