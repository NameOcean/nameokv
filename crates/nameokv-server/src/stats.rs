//! Server statistics: per-command counters (`INFO commandstats`), error
//! counts (`INFO errorstats`), the slow log, and the totals `INFO stats`
//! reports.
//!
//! Per-command counters are bumped on every call from every thread, so
//! like the memory counter they are sharded per thread and summed when read.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nameokv_protocol::Frame;

/// Per-thread shards of hot counters. Shard 0 is shared by the threads
/// that find no free one; every other shard belongs to one thread at a
/// time, which adds to its counters without a locked instruction.
pub(crate) const SHARDS: usize = 64;
/// Distinct error codes tracked, as upstream; further ones aren't counted.
const MAX_ERROR_CODES: usize = 128;
/// Slow log arguments kept per entry, and bytes kept per argument.
const SLOWLOG_ARGS: usize = 32;
const SLOWLOG_ARG_BYTES: usize = 128;
/// Samples for the `instantaneous_*` figures, one per 100 ms.
const SAMPLES: usize = 16;

#[derive(Default)]
struct Counters {
    calls: AtomicU64,
    /// Nanoseconds, so sub-microsecond calls add up.
    nanos: AtomicU64,
    rejected: AtomicU64,
    failed: AtomicU64,
}

/// One call's totals for a command.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CommandStat {
    pub calls: u64,
    pub nanos: u64,
    pub rejected: u64,
    pub failed: u64,
}

/// Network byte counters of one shard, on their own cache line.
#[derive(Default)]
#[repr(align(128))]
struct Net {
    inb: AtomicU64,
    outb: AtomicU64,
}

thread_local! {
    static SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
    /// Gives the thread's own shard back when it exits.
    static OWNED: OwnedShard = const { OwnedShard(Cell::new(0)) };
}
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(1);
static FREE_SHARDS: Mutex<Vec<usize>> = Mutex::new(Vec::new());

struct OwnedShard(Cell<usize>);

impl Drop for OwnedShard {
    fn drop(&mut self) {
        let i = self.0.get();
        if i != 0 {
            // Anything this thread still counts goes to the shared shard.
            let _ = SHARD.try_with(|s| s.set(0));
            FREE_SHARDS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(i);
        }
    }
}

/// This thread's shard: its own (1..) while there are free ones, else
/// the shared shard 0.
pub(crate) fn my_shard() -> usize {
    SHARD.with(|s| {
        let i = s.get();
        if i != usize::MAX {
            return i;
        }
        let free = FREE_SHARDS.lock().unwrap_or_else(|p| p.into_inner()).pop();
        let i = free.unwrap_or_else(|| {
            let n = NEXT_SHARD.fetch_add(1, Ordering::Relaxed);
            if n < SHARDS { n } else { 0 }
        });
        s.set(i);
        if i != 0 {
            OWNED.with(|o| o.0.set(i));
        }
        i
    })
}

/// Adds `n` to a counter of shard `shard`: a plain load and store on a
/// thread's own shard (no other thread writes it; readers only load), an
/// atomic add on the shared one. A locked add is a full barrier: it waits
/// for every store the command made, which showed up in profiles.
#[inline]
pub(crate) fn bump(counter: &AtomicU64, n: u64, shard: usize) {
    if shard == 0 {
        counter.fetch_add(n, Ordering::Relaxed);
    } else {
        counter.store(
            counter.load(Ordering::Relaxed).wrapping_add(n),
            Ordering::Relaxed,
        );
    }
}

/// [`bump`] for a counter only its owner writes (a connection's own).
#[inline]
pub(crate) fn bump_owned(counter: &AtomicU64, n: u64) {
    bump(counter, n, 1);
}

/// How a command call ended, for the counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Result {
    Ok,
    /// Ran and replied with an error.
    Failed,
    /// Refused before running (arity, `NOAUTH`, `OOM`, ...).
    Rejected,
}

pub struct SlowEntry {
    id: u64,
    unix_secs: u64,
    micros: u64,
    args: Vec<Vec<u8>>,
    addr: String,
    name: Vec<u8>,
}

#[derive(Default)]
struct Rates {
    samples: VecDeque<(u64, u64, u64)>,
    last: Option<(Instant, u64, u64, u64)>,
}

pub struct Stats {
    /// Allocated on first use: most shards never are.
    shards: Box<[std::sync::OnceLock<Box<[Counters]>>]>,
    slots: usize,
    errors: Mutex<HashMap<String, u64>>,
    pub total_errors: AtomicU64,
    pub connections_received: AtomicU64,
    pub rejected_connections: AtomicU64,
    net: Box<[Net]>,
    pub started: Instant,
    slowlog: Mutex<VecDeque<SlowEntry>>,
    slowlog_next_id: AtomicU64,
    /// Microseconds; negative disables the slow log.
    pub slowlog_slower_than: AtomicI64,
    pub slowlog_max_len: AtomicUsize,
    rates: Mutex<Rates>,
}

impl Default for Stats {
    fn default() -> Self {
        Stats::new()
    }
}

impl Stats {
    pub fn new() -> Stats {
        let slots = crate::cmd::stat_slots();
        Stats {
            shards: (0..SHARDS).map(|_| std::sync::OnceLock::new()).collect(),
            slots,
            errors: Mutex::default(),
            total_errors: AtomicU64::new(0),
            connections_received: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            net: (0..SHARDS).map(|_| Net::default()).collect(),
            started: Instant::now(),
            slowlog: Mutex::default(),
            slowlog_next_id: AtomicU64::new(0),
            slowlog_slower_than: AtomicI64::new(10_000),
            slowlog_max_len: AtomicUsize::new(128),
            rates: Mutex::default(),
        }
    }

    /// Counts a call of the command in `slot` (if it is a known command).
    pub fn record(&self, slot: Option<usize>, elapsed: Duration, result: Result) {
        let Some(slot) = slot else { return };
        let shard = my_shard();
        let c = &self.shards[shard]
            .get_or_init(|| (0..self.slots).map(|_| Counters::default()).collect())[slot];
        match result {
            Result::Rejected => bump(&c.rejected, 1, shard),
            Result::Ok | Result::Failed => {
                bump(&c.calls, 1, shard);
                bump(&c.nanos, elapsed.as_nanos() as u64, shard);
                if result == Result::Failed {
                    bump(&c.failed, 1, shard);
                }
            }
        }
    }

    /// Counts an error reply by its code (`ERR`, `WRONGTYPE`, ...).
    pub fn record_error(&self, message: &str) {
        self.total_errors.fetch_add(1, Ordering::Relaxed);
        let code = message.split(' ').next().unwrap_or("ERR");
        let mut errors = self.errors.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(n) = errors.get_mut(code) {
            *n += 1;
        } else if errors.len() < MAX_ERROR_CODES {
            errors.insert(code.to_string(), 1);
        }
    }

    pub fn command(&self, slot: usize) -> CommandStat {
        let mut s = CommandStat::default();
        for shard in self.shards.iter().filter_map(|s| s.get()) {
            let c = &shard[slot];
            s.calls += c.calls.load(Ordering::Relaxed);
            s.nanos += c.nanos.load(Ordering::Relaxed);
            s.rejected += c.rejected.load(Ordering::Relaxed);
            s.failed += c.failed.load(Ordering::Relaxed);
        }
        s
    }

    /// Calls of every command, `total_commands_processed`.
    pub fn total_calls(&self) -> u64 {
        self.shards
            .iter()
            .filter_map(|s| s.get())
            .flat_map(|s| s.iter())
            .map(|c| c.calls.load(Ordering::Relaxed))
            .sum()
    }

    pub fn errors(&self) -> Vec<(String, u64)> {
        let mut v: Vec<_> = self
            .errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        v.sort();
        v
    }

    /// `CONFIG RESETSTAT` (the slow log stays).
    pub fn reset(&self) {
        for c in self
            .shards
            .iter()
            .filter_map(|s| s.get())
            .flat_map(|s| s.iter())
        {
            c.calls.store(0, Ordering::Relaxed);
            c.nanos.store(0, Ordering::Relaxed);
            c.rejected.store(0, Ordering::Relaxed);
            c.failed.store(0, Ordering::Relaxed);
        }
        self.errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        for a in [
            &self.total_errors,
            &self.connections_received,
            &self.rejected_connections,
        ] {
            a.store(0, Ordering::Relaxed);
        }
        for n in self.net.iter() {
            n.inb.store(0, Ordering::Relaxed);
            n.outb.store(0, Ordering::Relaxed);
        }
        *self.rates.lock().unwrap_or_else(|p| p.into_inner()) = Rates::default();
    }

    pub fn add_net_in(&self, n: u64) {
        let shard = my_shard();
        bump(&self.net[shard].inb, n, shard);
    }

    pub fn add_net_out(&self, n: u64) {
        let shard = my_shard();
        bump(&self.net[shard].outb, n, shard);
    }

    pub fn net_in(&self) -> u64 {
        self.net.iter().map(|n| n.inb.load(Ordering::Relaxed)).sum()
    }

    pub fn net_out(&self) -> u64 {
        self.net
            .iter()
            .map(|n| n.outb.load(Ordering::Relaxed))
            .sum()
    }

    /// Whether a call this long belongs in the slow log.
    pub fn is_slow(&self, elapsed: Duration) -> bool {
        let limit = self.slowlog_slower_than.load(Ordering::Relaxed);
        limit >= 0 && elapsed.as_micros() as i64 >= limit
    }

    pub fn log_slow(&self, args: &[Vec<u8>], elapsed: Duration, addr: &str, name: Vec<u8>) {
        let max = self.slowlog_max_len.load(Ordering::Relaxed);
        let mut kept: Vec<Vec<u8>> = Vec::new();
        let shown = if args.len() > SLOWLOG_ARGS {
            SLOWLOG_ARGS - 1
        } else {
            args.len()
        };
        for arg in &args[..shown] {
            if arg.len() > SLOWLOG_ARG_BYTES {
                let mut a = arg[..SLOWLOG_ARG_BYTES].to_vec();
                a.extend_from_slice(
                    format!("... ({} more bytes)", arg.len() - SLOWLOG_ARG_BYTES).as_bytes(),
                );
                kept.push(a);
            } else {
                kept.push(arg.clone());
            }
        }
        if args.len() > shown {
            kept.push(format!("... ({} more arguments)", args.len() - shown).into_bytes());
        }
        let entry = SlowEntry {
            id: self.slowlog_next_id.fetch_add(1, Ordering::Relaxed),
            unix_secs: crate::clock::unix_now().as_secs(),
            micros: elapsed.as_micros() as u64,
            args: kept,
            addr: addr.to_string(),
            name,
        };
        let mut log = self.slowlog.lock().unwrap_or_else(|p| p.into_inner());
        log.push_front(entry);
        log.truncate(max);
    }

    /// Trims the slow log after `slowlog-max-len` shrinks.
    pub fn trim_slowlog(&self) {
        let max = self.slowlog_max_len.load(Ordering::Relaxed);
        self.slowlog
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .truncate(max);
    }

    /// The `SLOWLOG` command.
    pub fn slowlog_command(&self, a: &[Vec<u8>]) -> Frame {
        let sub = a[1].to_ascii_uppercase();
        let log = || self.slowlog.lock().unwrap_or_else(|p| p.into_inner());
        match (sub.as_slice(), a.len()) {
            (b"GET", 2 | 3) => {
                let count = match a.get(2) {
                    None => 10,
                    // Like the reference, anything but an integer >= -1
                    // gets the same error.
                    Some(raw) => match crate::cmd::parse_int(raw) {
                        Some(n) if n >= -1 => n,
                        _ => {
                            return Frame::error("ERR count should be greater than or equal to -1");
                        }
                    },
                };
                let log = log();
                let n = if count < 0 {
                    log.len()
                } else {
                    (count as usize).min(log.len())
                };
                Frame::Array(
                    log.iter()
                        .take(n)
                        .map(|e| {
                            Frame::Array(vec![
                                Frame::Integer(e.id as i64),
                                Frame::Integer(e.unix_secs as i64),
                                Frame::Integer(e.micros as i64),
                                Frame::Array(
                                    e.args.iter().map(|x| Frame::Bulk(x.clone())).collect(),
                                ),
                                Frame::bulk(e.addr.as_bytes()),
                                Frame::Bulk(e.name.clone()),
                            ])
                        })
                        .collect(),
                )
            }
            (b"LEN", 2) => Frame::Integer(log().len() as i64),
            (b"RESET", 2) => {
                log().clear();
                Frame::ok()
            }
            (b"HELP", 2) => Frame::Array(
                SLOWLOG_HELP
                    .iter()
                    .map(|l| Frame::Simple((*l).into()))
                    .collect(),
            ),
            (b"GET" | b"LEN" | b"RESET" | b"HELP", _) => Frame::error(format!(
                "ERR wrong number of arguments for 'slowlog|{}' command",
                String::from_utf8_lossy(&a[1]).to_lowercase()
            )),
            _ => Frame::error(format!(
                "ERR unknown subcommand '{}'. Try SLOWLOG HELP.",
                String::from_utf8_lossy(&a[1])
            )),
        }
    }

    /// Takes a 100 ms sample for the `instantaneous_*` figures.
    pub fn sample(&self) {
        let now = Instant::now();
        let (calls, inb, outb) = (self.total_calls(), self.net_in(), self.net_out());
        let mut r = self.rates.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((at, c0, i0, o0)) = r.last {
            let ms = now.duration_since(at).as_millis().max(1) as u64;
            let per_sec = |d: u64| d.saturating_mul(1000) / ms;
            let sample = (
                per_sec(calls.saturating_sub(c0)),
                per_sec(inb.saturating_sub(i0)),
                per_sec(outb.saturating_sub(o0)),
            );
            r.samples.push_back(sample);
            if r.samples.len() > SAMPLES {
                r.samples.pop_front();
            }
        }
        r.last = Some((now, calls, inb, outb));
    }

    /// Operations per second, and input and output bytes per second,
    /// averaged over the last samples.
    pub fn rates(&self) -> (u64, u64, u64) {
        let r = self.rates.lock().unwrap_or_else(|p| p.into_inner());
        let n = r.samples.len().max(1) as u64;
        let sum = r
            .samples
            .iter()
            .fold((0, 0, 0), |(a, b, c), s| (a + s.0, b + s.1, c + s.2));
        (sum.0 / n, sum.1 / n, sum.2 / n)
    }
}

const SLOWLOG_HELP: &[&str] = &[
    "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "GET [<count>]",
    "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
    "    Entries are made of:",
    "    id, timestamp, time in microseconds, arguments array, client IP and port,",
    "    client name",
    "LEN",
    "    Return the length of the slowlog.",
    "RESET",
    "    Reset the slowlog.",
    "HELP",
    "    Print this help.",
];

/// Per-thread context for the command being executed, read deep in the
/// keyspace where passing it down would be awkward.
mod ctx {
    use std::cell::Cell;

    thread_local! {
        pub static FLAGS: Cell<u8> = const { Cell::new(0) };
    }
}

/// Count keyspace hits and misses (a read-only command is running).
pub const COUNT_READS: u8 = 1;
/// Don't update keys' LRU/LFU stamps (`CLIENT NO-TOUCH`).
pub const NO_TOUCH: u8 = 2;

thread_local! {
    static RAN: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Notes when the command running on this thread started executing with
/// the keyspace lock held (waiting for the lock doesn't count, as in the
/// reference server).
pub fn note_ran(start: u64) {
    RAN.with(|r| r.set(Some(start)));
}

/// What [`note_ran`] noted since the last call, if anything.
pub fn take_ran() -> Option<u64> {
    RAN.with(Cell::take)
}

pub fn set_flags(flags: u8) {
    ctx::FLAGS.with(|f| f.set(flags));
}

pub fn flags() -> u8 {
    ctx::FLAGS.with(|f| f.get())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Threads add to their own shards without locked adds, give them back
    /// when they exit, and the totals stay exact: more threads than shards,
    /// some at once, some one after another.
    #[test]
    fn per_thread_shards_count_exactly() {
        let s = std::sync::Arc::new(Stats::new());
        for _ in 0..4 {
            let hs: Vec<_> = (0..40)
                .map(|_| {
                    let s = std::sync::Arc::clone(&s);
                    std::thread::spawn(move || {
                        for _ in 0..1000 {
                            s.record(Some(3), Duration::from_nanos(2), Result::Ok);
                        }
                    })
                })
                .collect();
            hs.into_iter().for_each(|h| h.join().unwrap());
        }
        let c = s.command(3);
        assert_eq!((c.calls, c.nanos), (160_000, 320_000));
        assert_eq!(s.total_calls(), 160_000);
    }

    #[test]
    fn counts_and_resets() {
        let s = Stats::new();
        s.record(Some(3), Duration::from_micros(10), Result::Ok);
        s.record(Some(3), Duration::from_micros(5), Result::Failed);
        s.record(Some(3), Duration::ZERO, Result::Rejected);
        s.record(None, Duration::ZERO, Result::Ok);
        assert_eq!(
            s.command(3),
            CommandStat {
                calls: 2,
                nanos: 15_000,
                rejected: 1,
                failed: 1
            }
        );
        assert_eq!(s.total_calls(), 2);
        s.record_error("WRONGTYPE Operation against a key");
        s.record_error("ERR x");
        s.record_error("ERR y");
        assert_eq!(
            s.errors(),
            [("ERR".to_string(), 2), ("WRONGTYPE".to_string(), 1)]
        );
        s.reset();
        assert_eq!(s.total_calls(), 0);
        assert!(s.errors().is_empty());
    }

    #[test]
    fn slowlog_truncates_like_upstream() {
        let s = Stats::new();
        let mut args = vec![vec![b'x'; 200]];
        args.extend((0..40).map(|i| i.to_string().into_bytes()));
        s.log_slow(&args, Duration::from_millis(20), "1.2.3.4:5", b"n".to_vec());
        let Frame::Array(entries) = s.slowlog_command(&[b"SLOWLOG".to_vec(), b"GET".to_vec()])
        else {
            panic!()
        };
        let Frame::Array(fields) = &entries[0] else {
            panic!()
        };
        let Frame::Array(kept) = &fields[3] else {
            panic!()
        };
        assert_eq!(kept.len(), 32);
        assert_eq!(
            kept[0],
            Frame::Bulk([vec![b'x'; 128], b"... (72 more bytes)".to_vec()].concat())
        );
        assert_eq!(kept[31], Frame::bulk("... (10 more arguments)"));
        s.slowlog_max_len.store(0, Ordering::Relaxed);
        s.trim_slowlog();
        assert_eq!(
            s.slowlog_command(&[b"SLOWLOG".to_vec(), b"LEN".to_vec()]),
            Frame::Integer(0)
        );
    }
}
