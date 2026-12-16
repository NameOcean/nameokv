//! Keyspace notifications (`notify-keyspace-events`): what commands,
//! expiry and eviction do to keys, published on
//! `__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>`.
//!
//! The code that changes a key calls [`event`], which only queues it on
//! this thread. Whoever runs the command opens a [`scope`] around it, while
//! it holds the key's stripe or the whole keyspace; closing the scope
//! publishes the queue, so one key's events go out in the order its
//! changes happened. Outside a scope (loading files, or with notifications
//! off or nobody subscribed) [`event`] does nothing.

use std::cell::{Cell, RefCell};

use crate::config::Live;
use crate::pubsub::Hub;

/// Publish on `__keyspace@<db>__:<key>` (`K`).
pub const KEYSPACE: u32 = 1;
/// Publish on `__keyevent@<db>__:<event>` (`E`).
pub const KEYEVENT: u32 = 1 << 1;
/// `g`: commands of no particular type (`DEL`, `EXPIRE`, `RENAME`, ...).
pub const GENERIC: u32 = 1 << 2;
pub const STRING: u32 = 1 << 3;
pub const LIST: u32 = 1 << 4;
pub const SET: u32 = 1 << 5;
pub const HASH: u32 = 1 << 6;
pub const ZSET: u32 = 1 << 7;
pub const EXPIRED: u32 = 1 << 8;
pub const EVICTED: u32 = 1 << 9;
pub const STREAM: u32 = 1 << 10;
/// `m`: a read of a missing key. Not part of `A`, like the next three.
pub const KEY_MISS: u32 = 1 << 11;
/// `d`: accepted for compatibility; there are no modules here.
const MODULE: u32 = 1 << 12;
pub const NEW: u32 = 1 << 13;
pub const OVERWRITTEN: u32 = 1 << 14;
pub const TYPE_CHANGED: u32 = 1 << 15;
/// `A`: every class but `m`, `n`, `o` and `c`.
const ALL: u32 = GENERIC | STRING | LIST | SET | HASH | ZSET | EXPIRED | EVICTED | STREAM | MODULE;

/// What `CONFIG SET` says about a value [`parse_flags`] refuses.
pub const BAD_FLAGS: &str = "Invalid event class character. Use 'Ag$lshzxeKEtmdnoc'.";

/// The flag characters, in the order `CONFIG GET` writes them.
const CLASSES: &[(char, u32)] = &[
    ('g', GENERIC),
    ('$', STRING),
    ('l', LIST),
    ('s', SET),
    ('h', HASH),
    ('z', ZSET),
    ('x', EXPIRED),
    ('e', EVICTED),
    ('t', STREAM),
    ('d', MODULE),
];
const EXTRA: &[(char, u32)] = &[
    ('n', NEW),
    ('o', OVERWRITTEN),
    ('c', TYPE_CHANGED),
    ('K', KEYSPACE),
    ('E', KEYEVENT),
    ('m', KEY_MISS),
];

/// The flags of a `notify-keyspace-events` value, or `None` if it has a
/// character that isn't one.
pub fn parse_flags(s: &str) -> Option<u32> {
    s.chars().try_fold(0, |acc, c| {
        if c == 'A' {
            return Some(acc | ALL);
        }
        let (_, flag) = CLASSES.iter().chain(EXTRA).find(|(k, _)| *k == c)?;
        Some(acc | flag)
    })
}

/// The flags as `CONFIG GET` shows them (`AKE` for `KEA`).
pub fn format_flags(flags: u32) -> String {
    let mut out = String::new();
    if flags & ALL == ALL {
        out.push('A');
    } else {
        out.extend(CLASSES.iter().filter(|(_, f)| flags & f != 0).map(|c| c.0));
    }
    out.extend(EXTRA.iter().filter(|(_, f)| flags & f != 0).map(|c| c.0));
    out
}

struct Event {
    class: u32,
    db: usize,
    name: &'static str,
    key: Vec<u8>,
}

thread_local! {
    /// The flags of the open scope (0: none open, or nothing to publish).
    static FLAGS: Cell<u32> = const { Cell::new(0) };
    static DB: Cell<usize> = const { Cell::new(0) };
    static QUEUE: RefCell<Vec<Event>> = const { RefCell::new(Vec::new()) };
    /// Set while a key is evicted: scopes opened meanwhile stay silent.
    static MUTED: Cell<bool> = const { Cell::new(false) };
}

/// Whether events of any class in `classes` are being published.
#[inline]
pub fn wants(classes: u32) -> bool {
    FLAGS.with(Cell::get) & classes != 0
}

/// Records that `name` happened to `key` in the scope's database.
#[inline]
pub fn event(class: u32, name: &'static str, key: &[u8]) {
    if wants(class) {
        push(class, DB.with(Cell::get), name, key);
    }
}

#[cold]
fn push(class: u32, db: usize, name: &'static str, key: &[u8]) {
    QUEUE.with(|q| {
        q.borrow_mut().push(Event {
            class,
            db,
            name,
            key: key.to_vec(),
        })
    });
}

/// Runs `f` with its events in database `db` (`MOVE` writes to two).
pub fn in_db<R>(db: usize, f: impl FnOnce() -> R) -> R {
    let outer = DB.with(|d| d.replace(db));
    let r = f();
    DB.with(|d| d.set(outer));
    r
}

/// An open scope; see the module docs. Scopes nest: closing an inner one
/// publishes everything queued so far.
pub struct Scope<'a> {
    hub: &'a Hub,
    outer: Option<(u32, usize)>,
}

/// Publishes the events of what runs until the scope is dropped, as
/// `notify-keyspace-events` says, for keys in database `db`.
#[inline]
pub fn scope<'a>(live: &Live, hub: &'a Hub, db: usize) -> Scope<'a> {
    let mut flags = live.notify_events();
    if flags != 0
        && (flags & (KEYSPACE | KEYEVENT) == 0 || !hub.has_subscribers() || MUTED.with(Cell::get))
    {
        flags = 0;
    }
    let outer = FLAGS.with(Cell::get);
    if flags == 0 && outer == 0 {
        return Scope { hub, outer: None };
    }
    FLAGS.with(|f| f.set(flags));
    Scope {
        hub,
        outer: Some((outer, DB.with(|d| d.replace(db)))),
    }
}

impl Scope<'_> {
    /// Publishes what is queued now, without closing the scope.
    pub fn flush(&self) {
        if self.outer.is_none() {
            return;
        }
        let flags = FLAGS.with(Cell::get);
        for e in QUEUE.with(|q| std::mem::take(&mut *q.borrow_mut())) {
            if flags & KEYSPACE != 0 {
                let mut channel = format!("__keyspace@{}__:", e.db).into_bytes();
                channel.extend_from_slice(&e.key);
                self.hub.publish(&channel, e.name.as_bytes());
            }
            if flags & KEYEVENT != 0 {
                let channel = format!("__keyevent@{}__:{}", e.db, e.name);
                self.hub.publish(channel.as_bytes(), &e.key);
            }
        }
    }

    /// Forgets the queued events of changes that were taken back. Keys
    /// that had expired stay gone, so their events stay.
    pub fn taken_back(&self) {
        QUEUE.with(|q| q.borrow_mut().retain(|e| e.class == EXPIRED));
    }

    /// Runs `f`, which deletes `key` to evict it, with an `evicted` event
    /// instead of its own ones.
    pub fn evicting(&self, key: &[u8], f: impl FnOnce()) {
        let flags = FLAGS.with(|f| f.replace(0));
        MUTED.with(|m| m.set(true));
        f();
        MUTED.with(|m| m.set(false));
        FLAGS.with(|f| f.set(flags));
        event(EVICTED, "evicted", key);
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        self.flush();
        if let Some((flags, db)) = self.outer {
            FLAGS.with(|f| f.set(flags));
            DB.with(|d| d.set(db));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_read_and_write_like_the_reference_server() {
        for (given, shown) in [
            ("", ""),
            ("KEA", "AKE"),
            ("Ex", "xE"),
            ("K$l", "$lK"),
            ("g$lshzxetdK", "AK"),
            ("KAm", "AKm"),
            ("Kg", "gK"),
            ("KEAmnoc", "AnocKEm"),
        ] {
            let flags = parse_flags(given).unwrap();
            assert_eq!(format_flags(flags), shown, "{given}");
            assert_eq!(parse_flags(shown), Some(flags));
        }
        assert_eq!(parse_flags("KEq"), None);
        assert_eq!(parse_flags("k"), None);
    }
}
