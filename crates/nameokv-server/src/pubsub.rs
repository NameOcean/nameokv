//! Publish/subscribe: the shared subscription registry ([`Hub`]) and each
//! connection's view of its own subscriptions ([`Client`]).
//!
//! Messages are encoded once per publish and handed to subscribers as shared
//! byte buffers through a per-connection queue. A subscriber whose undelivered
//! messages exceed [`QUEUE_LIMIT_BYTES`] is disconnected, like the reference
//! server's default pub/sub output buffer hard limit (32 MB).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use nameokv_protocol::Frame;
use tokio::sync::Notify;
use tokio::sync::mpsc;

use crate::glob::glob_match;

/// How many bytes of undelivered messages a subscriber may have queued
/// before it is disconnected.
pub const QUEUE_LIMIT_BYTES: usize = 32 * 1024 * 1024;

/// An encoded RESP message ready to be written to a socket.
pub type Push = Arc<Vec<u8>>;

#[derive(Clone)]
struct Subscriber {
    tx: mpsc::UnboundedSender<Push>,
    /// Bytes queued but not yet taken by the connection.
    queued: Arc<AtomicUsize>,
    overflowed: Arc<AtomicBool>,
    /// Wakes the connection even if it is stuck writing to a peer that
    /// stopped reading.
    kill: Arc<Notify>,
}

impl Subscriber {
    /// Queues `msg`; returns false if the subscriber could not take it.
    fn deliver(&self, msg: &Push) -> bool {
        let size = msg.len();
        let before = self.queued.fetch_add(size, Ordering::AcqRel);
        if before + size > QUEUE_LIMIT_BYTES {
            self.queued.fetch_sub(size, Ordering::AcqRel);
            if !self.overflowed.swap(true, Ordering::AcqRel) {
                self.kill.notify_one();
            }
            return false;
        }
        if self.tx.send(Arc::clone(msg)).is_err() {
            // The connection is gone; its Drop will unsubscribe it.
            self.queued.fetch_sub(size, Ordering::AcqRel);
            return false;
        }
        true
    }
}

type Subscribers = HashMap<Vec<u8>, HashMap<u64, Subscriber>>;

#[derive(Default)]
struct Registry {
    channels: Subscribers,
    patterns: Subscribers,
}

/// The server-wide subscription registry.
#[derive(Default)]
pub struct Hub {
    registry: Mutex<Registry>,
    next_client_id: AtomicU64,
    /// Channels and patterns with a subscriber, readable without the lock.
    subscribed: AtomicUsize,
    /// Network connections currently open.
    pub connected: AtomicUsize,
    /// The network clients, for `CLIENT LIST` / `KILL` / `PAUSE`.
    pub clients: crate::clients::Registry,
    /// Graceful upgrade state (see `upgrade`).
    pub upgrade: crate::upgrade::State,
}

fn add(map: &mut Subscribers, key: &[u8], id: u64, sub: &Subscriber) {
    map.entry(key.to_vec()).or_default().insert(id, sub.clone());
}

fn remove(map: &mut Subscribers, key: &[u8], id: u64) {
    if let Some(subs) = map.get_mut(key) {
        subs.remove(&id);
        if subs.is_empty() {
            map.remove(key);
        }
    }
}

impl Hub {
    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Changes the registry.
    fn change(&self, f: impl FnOnce(&mut Registry)) {
        let mut reg = self.lock();
        f(&mut reg);
        self.subscribed
            .store(reg.channels.len() + reg.patterns.len(), Ordering::Release);
    }

    /// Whether anybody is subscribed to anything.
    #[inline]
    pub fn has_subscribers(&self) -> bool {
        self.subscribed.load(Ordering::Acquire) != 0
    }

    /// Sends `payload` to everyone subscribed to `channel` or to a pattern
    /// matching it. Returns the number of deliveries.
    pub fn publish(&self, channel: &[u8], payload: &[u8]) -> usize {
        let reg = self.lock();
        let mut delivered = 0;

        if let Some(subs) = reg.channels.get(channel) {
            let msg: Push = Arc::new(
                Frame::Array(vec![
                    Frame::bulk("message"),
                    Frame::bulk(channel),
                    Frame::bulk(payload),
                ])
                .to_bytes(),
            );
            delivered += subs.values().filter(|s| s.deliver(&msg)).count();
        }

        for (pattern, subs) in &reg.patterns {
            if !glob_match(pattern, channel) {
                continue;
            }
            let msg: Push = Arc::new(
                Frame::Array(vec![
                    Frame::bulk("pmessage"),
                    Frame::bulk(pattern.as_slice()),
                    Frame::bulk(channel),
                    Frame::bulk(payload),
                ])
                .to_bytes(),
            );
            delivered += subs.values().filter(|s| s.deliver(&msg)).count();
        }
        delivered
    }

    /// Channels with at least one subscriber, optionally filtered by a glob.
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        self.lock()
            .channels
            .keys()
            .filter(|c| pattern.is_none_or(|p| glob_match(p, c)))
            .cloned()
            .collect()
    }

    pub fn subscriber_count(&self, channel: &[u8]) -> usize {
        self.lock().channels.get(channel).map_or(0, HashMap::len)
    }

    /// The channels and patterns a client is subscribed to.
    pub fn subscriptions_of(&self, id: u64) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let reg = self.lock();
        let of = |map: &Subscribers| {
            map.iter()
                .filter(|(_, subs)| subs.contains_key(&id))
                .map(|(name, _)| name.clone())
                .collect()
        };
        (of(&reg.channels), of(&reg.patterns))
    }

    /// Number of distinct patterns with at least one subscriber.
    pub fn pattern_count(&self) -> usize {
        self.lock().patterns.len()
    }
}

/// One connection's pub/sub state. Dropping it removes all of the
/// connection's subscriptions from the hub.
pub struct Client {
    pub id: u64,
    /// Database selected with `SELECT`.
    pub db: usize,
    /// `MULTI` / `WATCH` state.
    pub tx: crate::tx::Tx,
    /// Id of the blocking command this client is waiting in, if any.
    pub waiter: Option<u64>,
    /// False until a client of a password-protected server sends `AUTH`.
    pub authenticated: bool,
    /// Whose permissions apply: the default user's until `AUTH`.
    pub user: Arc<crate::acl::User>,
    /// What other connections can see of this one (name, flags, ...).
    pub info: Arc<crate::clients::ClientInfo>,
    /// While a script runs: whether its `MULTI` was written to the AOF
    /// yet (`Some(true)` also inside `EXEC`, which wrote its own).
    pub script_multi: Option<bool>,
    hub: Arc<Hub>,
    me: Subscriber,
    channels: HashSet<Vec<u8>>,
    patterns: HashSet<Vec<u8>>,
}

/// The receiving side of a client's message queue.
pub struct Inbox {
    messages: mpsc::UnboundedReceiver<Push>,
    queued: Arc<AtomicUsize>,
    /// Set when the queue filled up; the connection should be closed.
    pub overflowed: Arc<AtomicBool>,
    /// Notified once when `overflowed` is first set.
    pub kill: Arc<Notify>,
}

impl Inbox {
    /// Waits for the next message. Cancel-safe.
    pub async fn recv(&mut self) -> Option<Push> {
        let msg = self.messages.recv().await?;
        self.queued.fetch_sub(msg.len(), Ordering::AcqRel);
        Some(msg)
    }

    pub fn try_recv(&mut self) -> Option<Push> {
        let msg = self.messages.try_recv().ok()?;
        self.queued.fetch_sub(msg.len(), Ordering::AcqRel);
        Some(msg)
    }
}

impl Client {
    /// Whether replies go out in RESP3.
    pub fn resp3(&self) -> bool {
        self.info.resp3.load(Ordering::Relaxed)
    }

    /// A client not attached to a network connection (AOF loading, tests).
    pub fn new(hub: Arc<Hub>) -> (Client, Inbox) {
        Client::with_addr(hub, String::new(), String::new(), -1)
    }

    /// A network client, listed by `CLIENT LIST` until dropped.
    pub fn connection(hub: Arc<Hub>, addr: String, laddr: String, fd: i64) -> (Client, Inbox) {
        let (client, inbox) = Client::with_addr(Arc::clone(&hub), addr, laddr, fd);
        hub.clients.add(Arc::clone(&client.info));
        (client, inbox)
    }

    fn with_addr(hub: Arc<Hub>, addr: String, laddr: String, fd: i64) -> (Client, Inbox) {
        let (tx, rx) = mpsc::unbounded_channel();
        let queued = Arc::new(AtomicUsize::new(0));
        let overflowed = Arc::new(AtomicBool::new(false));
        let kill = Arc::new(Notify::new());
        let id = hub.next_client_id.fetch_add(1, Ordering::Relaxed) + 1;
        let user = crate::acl::User::internal();
        let client = Client {
            id,
            user: Arc::clone(&user),
            db: 0,
            tx: crate::tx::Tx::default(),
            waiter: None,
            authenticated: true,
            info: Arc::new(crate::clients::ClientInfo::new(
                id,
                addr,
                laddr,
                fd,
                user,
                Arc::clone(&kill),
            )),
            script_multi: None,
            hub,
            me: Subscriber {
                tx,
                queued: Arc::clone(&queued),
                overflowed: Arc::clone(&overflowed),
                kill: Arc::clone(&kill),
            },
            channels: HashSet::new(),
            patterns: HashSet::new(),
        };
        let inbox = Inbox {
            messages: rx,
            queued,
            overflowed,
            kill,
        };
        (client, inbox)
    }

    pub fn hub(&self) -> &Arc<Hub> {
        &self.hub
    }

    /// Channels and patterns this connection is subscribed to.
    pub fn subscriptions(&self) -> (usize, usize) {
        (self.channels.len(), self.patterns.len())
    }

    /// Channels plus patterns this connection is subscribed to.
    pub fn subscription_count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }

    /// In RESP2, a connection with any subscription may only run pub/sub
    /// commands, PING, QUIT and RESET.
    pub fn in_subscriber_mode(&self) -> bool {
        self.subscription_count() > 0
    }

    pub fn subscribe(&mut self, channel: &[u8]) {
        if self.channels.insert(channel.to_vec()) {
            self.hub
                .change(|reg| add(&mut reg.channels, channel, self.id, &self.me));
        }
    }

    pub fn unsubscribe(&mut self, channel: &[u8]) {
        if self.channels.remove(channel) {
            self.hub
                .change(|reg| remove(&mut reg.channels, channel, self.id));
        }
    }

    pub fn psubscribe(&mut self, pattern: &[u8]) {
        if self.patterns.insert(pattern.to_vec()) {
            self.hub
                .change(|reg| add(&mut reg.patterns, pattern, self.id, &self.me));
        }
    }

    pub fn punsubscribe(&mut self, pattern: &[u8]) {
        if self.patterns.remove(pattern) {
            self.hub
                .change(|reg| remove(&mut reg.patterns, pattern, self.id));
        }
    }

    pub fn subscribed_channels(&self) -> Vec<Vec<u8>> {
        self.channels.iter().cloned().collect()
    }

    pub fn subscribed_patterns(&self) -> Vec<Vec<u8>> {
        self.patterns.iter().cloned().collect()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.hub.clients.remove(self.id);
        if self.channels.is_empty() && self.patterns.is_empty() {
            return;
        }
        self.hub.change(|reg| {
            for channel in &self.channels {
                remove(&mut reg.channels, channel, self.id);
            }
            for pattern in &self.patterns {
                remove(&mut reg.patterns, pattern, self.id);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(msg: &Push) -> String {
        String::from_utf8_lossy(msg).into_owned()
    }

    #[test]
    fn delivers_to_channel_and_pattern_subscribers() {
        let hub = Arc::new(Hub::default());
        let (mut a, mut inbox_a) = Client::new(hub.clone());
        let (mut b, mut inbox_b) = Client::new(hub.clone());
        a.subscribe(b"news");
        b.psubscribe(b"n*");
        b.psubscribe(b"x*");

        assert_eq!(hub.publish(b"news", b"hi"), 2);
        assert_eq!(
            text(&inbox_a.try_recv().unwrap()),
            "*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n"
        );
        assert_eq!(
            text(&inbox_b.try_recv().unwrap()),
            "*4\r\n$8\r\npmessage\r\n$2\r\nn*\r\n$4\r\nnews\r\n$2\r\nhi\r\n"
        );
        assert!(inbox_b.try_recv().is_none());
        assert_eq!(hub.publish(b"other", b"x"), 0);

        assert_eq!(hub.channels(None), vec![b"news".to_vec()]);
        assert_eq!(hub.subscriber_count(b"news"), 1);
        assert_eq!(hub.pattern_count(), 2);
    }

    #[test]
    fn dropping_a_client_unsubscribes_it() {
        let hub = Arc::new(Hub::default());
        let (mut a, _inbox) = Client::new(hub.clone());
        a.subscribe(b"c");
        a.psubscribe(b"p*");
        drop(a);
        assert_eq!(hub.publish(b"c", b"x"), 0);
        assert!(hub.channels(None).is_empty());
        assert_eq!(hub.pattern_count(), 0);
    }

    #[test]
    fn slow_subscribers_are_cut_off_by_queued_bytes() {
        let hub = Arc::new(Hub::default());
        let (mut a, mut inbox) = Client::new(hub.clone());
        a.subscribe(b"c");
        let payload = vec![b'x'; 1024 * 1024];
        let mut accepted = 0;
        while hub.publish(b"c", &payload) == 1 {
            accepted += 1;
            assert!(accepted <= 32, "limit not enforced");
        }
        assert_eq!(accepted, 31); // 32 MiB / (1 MiB + framing)
        assert!(inbox.overflowed.load(Ordering::Acquire));

        // Taking messages frees room again.
        while inbox.try_recv().is_some() {}
        assert_eq!(inbox.queued.load(Ordering::Acquire), 0);
    }
}
