//! When small collections stay in their compact encodings: the reference
//! server's `*-max-listpack-*` and `set-max-intset-entries` settings.
//! Process-wide; changing one affects later writes only (a collection
//! converts on the write that takes it past a limit, never back).

use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub hash_entries: usize,
    pub hash_value: usize,
    pub set_intset_entries: usize,
    pub set_entries: usize,
    pub set_value: usize,
    pub zset_entries: usize,
    pub zset_value: usize,
}

impl Default for Limits {
    /// The reference server's defaults.
    fn default() -> Self {
        Limits {
            hash_entries: 512,
            hash_value: 64,
            set_intset_entries: 512,
            set_entries: 128,
            set_value: 64,
            zset_entries: 128,
            zset_value: 64,
        }
    }
}

/// The directives, each with its older name if it has one.
pub const NAMES: &[(&str, Option<&str>)] = &[
    (
        "hash-max-listpack-entries",
        Some("hash-max-ziplist-entries"),
    ),
    ("hash-max-listpack-value", Some("hash-max-ziplist-value")),
    ("set-max-intset-entries", None),
    ("set-max-listpack-entries", None),
    ("set-max-listpack-value", None),
    (
        "zset-max-listpack-entries",
        Some("zset-max-ziplist-entries"),
    ),
    ("zset-max-listpack-value", Some("zset-max-ziplist-value")),
];

/// The current name of a directive given by either name.
pub fn canonical(name: &str) -> Option<&'static str> {
    NAMES
        .iter()
        .find(|(n, old)| *n == name || *old == Some(name))
        .map(|(n, _)| *n)
}

impl Limits {
    /// The setting a directive names (either name).
    pub fn field_mut(&mut self, name: &str) -> Option<&mut usize> {
        Some(match canonical(name)? {
            "hash-max-listpack-entries" => &mut self.hash_entries,
            "hash-max-listpack-value" => &mut self.hash_value,
            "set-max-intset-entries" => &mut self.set_intset_entries,
            "set-max-listpack-entries" => &mut self.set_entries,
            "set-max-listpack-value" => &mut self.set_value,
            "zset-max-listpack-entries" => &mut self.zset_entries,
            _ => &mut self.zset_value,
        })
    }

    pub fn field(mut self, name: &str) -> Option<usize> {
        self.field_mut(name).map(|v| *v)
    }
}

static CURRENT: [AtomicUsize; 7] = [
    AtomicUsize::new(512),
    AtomicUsize::new(64),
    AtomicUsize::new(512),
    AtomicUsize::new(128),
    AtomicUsize::new(64),
    AtomicUsize::new(128),
    AtomicUsize::new(64),
];

#[cfg(test)]
thread_local! {
    // Tests run in parallel in one process: each test thread has its own
    // limits, so one test's CONFIG SET doesn't change another's encodings.
    static TEST: std::cell::Cell<Option<Limits>> = const { std::cell::Cell::new(None) };
}

/// The limits in force.
pub fn get() -> Limits {
    #[cfg(test)]
    if let Some(l) = TEST.with(|t| t.get()) {
        return l;
    }
    let v = |i: usize| CURRENT[i].load(Ordering::Relaxed);
    Limits {
        hash_entries: v(0),
        hash_value: v(1),
        set_intset_entries: v(2),
        set_entries: v(3),
        set_value: v(4),
        zset_entries: v(5),
        zset_value: v(6),
    }
}

pub fn set(l: Limits) {
    #[cfg(test)]
    {
        TEST.with(|t| t.set(Some(l)));
    }
    #[cfg(not(test))]
    {
        let all = [
            l.hash_entries,
            l.hash_value,
            l.set_intset_entries,
            l.set_entries,
            l.set_value,
            l.zset_entries,
            l.zset_value,
        ];
        for (slot, v) in CURRENT.iter().zip(all) {
            slot.store(v, Ordering::Relaxed);
        }
    }
}

/// Every limit 0: every collection in its big encoding (tests).
#[cfg(test)]
pub fn none() -> Limits {
    Limits {
        hash_entries: 0,
        hash_value: 0,
        set_intset_entries: 0,
        set_entries: 0,
        set_value: 0,
        zset_entries: 0,
        zset_value: 0,
    }
}
