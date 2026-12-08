//! `maxmemory`: access tracking (LRU clock or LFU counter per key) and the
//! eviction policies.
//!
//! Like the reference server, LRU and LFU are approximations: a few keys
//! are sampled from each database into a small pool of the best
//! candidates, and the best one is evicted. `volatile-ttl` is exact here
//! (the expiry index is ordered by deadline).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::alloc;
use crate::db::{Entry, Keyspace};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    NoEviction,
    AllKeysLru,
    VolatileLru,
    AllKeysLfu,
    VolatileLfu,
    AllKeysRandom,
    VolatileRandom,
    VolatileTtl,
}

impl Policy {
    const NAMES: [(&'static str, Policy); 8] = [
        ("noeviction", Policy::NoEviction),
        ("allkeys-lru", Policy::AllKeysLru),
        ("volatile-lru", Policy::VolatileLru),
        ("allkeys-lfu", Policy::AllKeysLfu),
        ("volatile-lfu", Policy::VolatileLfu),
        ("allkeys-random", Policy::AllKeysRandom),
        ("volatile-random", Policy::VolatileRandom),
        ("volatile-ttl", Policy::VolatileTtl),
    ];

    pub fn parse(s: &str) -> Result<Policy, String> {
        let lower = s.to_ascii_lowercase();
        Policy::NAMES
            .iter()
            .find(|(n, _)| *n == lower)
            .map(|(_, p)| *p)
            .ok_or_else(|| {
                let names: Vec<_> = Policy::NAMES.iter().map(|(n, _)| *n).collect();
                format!("invalid maxmemory-policy: {s} ({})", names.join("|"))
            })
    }

    pub fn as_str(self) -> &'static str {
        Policy::NAMES
            .iter()
            .find(|(_, p)| *p == self)
            .map(|(n, _)| *n)
            .expect("every policy has a name")
    }

    pub fn is_lfu(self) -> bool {
        matches!(self, Policy::AllKeysLfu | Policy::VolatileLfu)
    }

    fn volatile_only(self) -> bool {
        matches!(
            self,
            Policy::VolatileLru
                | Policy::VolatileLfu
                | Policy::VolatileRandom
                | Policy::VolatileTtl
        )
    }
}

/// Parses a memory size the way the reference server does: a plain number
/// of bytes, or with a unit (`k`=1000, `kb`=1024, `m`, `mb`, `g`, `gb`).
pub fn parse_memory(s: &str) -> Result<u64, String> {
    let lower = s.to_ascii_lowercase();
    let split = lower
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(lower.len());
    let (num, unit) = lower.split_at(split);
    let mul: u64 = match unit {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1024,
        "m" => 1000 * 1000,
        "mb" => 1024 * 1024,
        "g" => 1000 * 1000 * 1000,
        "gb" => 1024 * 1024 * 1024,
        _ => return Err(format!("invalid memory size: {s}")),
    };
    num.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(mul))
        .ok_or_else(|| format!("invalid memory size: {s}"))
}

// ---- access tracking --------------------------------------------------

/// Whether keys track access frequency (LFU) rather than recency (LRU).
/// Process-wide, set once at startup from the policy.
static LFU: AtomicBool = AtomicBool::new(false);

pub fn set_lfu(on: bool) {
    LFU.store(on, Ordering::Relaxed);
}

pub fn lfu() -> bool {
    LFU.load(Ordering::Relaxed)
}

/// Marks a stamp as set (a fresh `Entry` has 0, meaning "stamp me").
pub const STAMPED: u32 = 1 << 31;
/// LRU clock unit.
const TICK_MS: u128 = 100;
/// Starting LFU counter, so new keys aren't evicted right away.
const LFU_INIT: u8 = 5;
const LFU_LOG_FACTOR: f64 = 10.0;

fn start() -> Instant {
    static START: OnceLock<Instant> = OnceLock::new();
    *START.get_or_init(Instant::now)
}

/// LRU clock: 100 ms ticks since startup, 31 bits (wraps after ~6 years).
fn ticks(now: Instant) -> u32 {
    // Not `as_millis()`: its u128 division showed up in profiles.
    let d = now.saturating_duration_since(start());
    let ms = d.as_secs() * 1000 + u64::from(d.subsec_millis());
    (ms / TICK_MS as u64) as u32 & !STAMPED
}

fn minutes(now: Instant) -> u16 {
    (now.saturating_duration_since(start()).as_secs() / 60) as u16
}

/// The LFU counter after decaying by one per idle minute.
fn lfu_decayed(stamp: u32, now: Instant) -> u8 {
    let last = (stamp >> 8) as u16;
    let idle = minutes(now).wrapping_sub(last);
    ((stamp & 0xff) as u8).saturating_sub(idle.min(255) as u8)
}

fn lfu_stamp(counter: u8, now: Instant) -> u32 {
    STAMPED | (u32::from(minutes(now)) << 8) | u32::from(counter)
}

fn random_unit() -> f64 {
    (crate::scan::random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// The stamp for a key just accessed. `old` is its previous stamp (0 for
/// a new key).
pub fn on_access(old: u32, now: Instant) -> u32 {
    access(old, now, lfu())
}

fn access(old: u32, now: Instant, lfu: bool) -> u32 {
    if !lfu {
        return STAMPED | ticks(now);
    }
    let mut counter = if old & STAMPED == 0 {
        LFU_INIT
    } else {
        lfu_decayed(old, now)
    };
    if counter < 255 {
        let base = f64::from(counter.saturating_sub(LFU_INIT));
        if random_unit() < 1.0 / (base * LFU_LOG_FACTOR + 1.0) {
            counter += 1;
        }
    }
    lfu_stamp(counter, now)
}

/// The stamp for a key being created or overwritten. With LFU an
/// overwritten key keeps its frequency.
pub fn on_store(new: u32, old: Option<u32>, now: Instant) -> u32 {
    if new & STAMPED != 0 {
        return new; // moved or renamed: keeps its history
    }
    match old {
        Some(old) if lfu() && old & STAMPED != 0 => old,
        _ if lfu() => lfu_stamp(LFU_INIT, now),
        _ => STAMPED | ticks(now),
    }
}

/// The stamp for a key restored with `IDLETIME` (used under an LRU
/// policy) or `FREQ` (under LFU); 0 ("stamp it as new") otherwise.
pub fn restored(idle_secs: Option<u64>, freq: Option<u8>, now: Instant) -> u32 {
    match (lfu(), idle_secs, freq) {
        (false, Some(idle), _) => {
            let back = (idle.saturating_mul(1000) / TICK_MS as u64).min(u64::from(!STAMPED)) as u32;
            STAMPED | (ticks(now).wrapping_sub(back) & !STAMPED)
        }
        (true, _, Some(f)) => lfu_stamp(f, now),
        _ => 0,
    }
}

/// Seconds since the key was last accessed (`OBJECT IDLETIME`).
pub fn idle_seconds(stamp: u32, now: Instant) -> u64 {
    u64::from(ticks(now).wrapping_sub(stamp & !STAMPED) & !STAMPED) * TICK_MS as u64 / 1000
}

/// The decayed access frequency (`OBJECT FREQ`).
pub fn frequency(stamp: u32, now: Instant) -> u8 {
    lfu_decayed(stamp, now)
}

/// Eviction score: higher is evicted first.
fn score(entry: &Entry, now: Instant) -> u64 {
    let stamp = entry.access();
    if lfu() {
        255 - u64::from(lfu_decayed(stamp, now))
    } else {
        u64::from(ticks(now).wrapping_sub(stamp & !STAMPED) & !STAMPED)
    }
}

// ---- eviction ----------------------------------------------------------

/// Candidates kept between evictions, best last.
pub const POOL_SIZE: usize = 16;

/// Whether the server is above its memory limit.
pub fn over_limit(live: &crate::config::Live) -> bool {
    let max = live.maxmemory();
    max > 0 && alloc::used_memory() as u64 > max
}

/// Commands refused while over the limit (when eviction can't help): the
/// writes that can grow memory, as flagged by the reference server.
pub const DENY_OOM: &[&[u8]] = &[
    b"APPEND",
    b"BITFIELD",
    b"BITOP",
    b"BLMOVE",
    b"BRPOPLPUSH",
    b"COPY",
    b"DECR",
    b"DECRBY",
    b"GETSET",
    b"HINCRBY",
    b"HINCRBYFLOAT",
    b"HMSET",
    b"HSET",
    b"HSETEX",
    b"HSETNX",
    b"INCR",
    b"INCRBY",
    b"INCRBYFLOAT",
    b"LINSERT",
    b"LMOVE",
    b"LPUSH",
    b"LPUSHX",
    b"LSET",
    b"MSET",
    b"MSETNX",
    b"PFADD",
    b"PFMERGE",
    b"PSETEX",
    b"RESTORE",
    b"RPOPLPUSH",
    b"RPUSH",
    b"RPUSHX",
    b"SADD",
    b"SDIFFSTORE",
    b"SET",
    b"SETBIT",
    b"SETEX",
    b"SETNX",
    b"SETRANGE",
    b"SINTERSTORE",
    b"SUNIONSTORE",
    b"ZADD",
    b"ZDIFFSTORE",
    b"ZINCRBY",
    b"ZINTERSTORE",
    b"ZRANGESTORE",
    b"ZUNIONSTORE",
];

pub fn deny_oom(name: &[u8]) -> bool {
    DENY_OOM.contains(&name)
}

/// Picks the next key to evict under `policy`, or `None` if there is no
/// candidate (no keys, or no keys with a TTL for the volatile policies).
pub fn pick(ks: &mut Keyspace, policy: Policy, samples: usize) -> Option<(usize, Vec<u8>)> {
    let now = Instant::now();
    let volatile = policy.volatile_only();
    match policy {
        Policy::NoEviction => None,
        Policy::VolatileTtl => ks
            .iter()
            .filter_map(|(d, s)| s.soonest_expiry().map(|(at, k)| (at, d, k)))
            .min()
            .map(|(_, d, k)| (d, k)),
        Policy::AllKeysRandom | Policy::VolatileRandom => {
            let n = ks.dbs_len();
            let first = ks.next_evict_db;
            for i in 0..n {
                let d = (first + i) % n;
                let s = ks.db(d);
                let key = if volatile {
                    s.sample_volatile(crate::scan::random_u64())
                } else {
                    s.sample_key(crate::scan::random_u64())
                };
                if let Some(key) = key {
                    ks.next_evict_db = (d + 1) % n;
                    return Some((d, key));
                }
            }
            None
        }
        _ => {
            // Refill the pool with fresh samples from every database.
            let mut pool = std::mem::take(&mut ks.evict_pool);
            for (d, s) in ks.iter() {
                if s.is_empty() || (volatile && s.expiring_count() == 0) {
                    continue;
                }
                for _ in 0..samples {
                    let r = crate::scan::random_u64();
                    let key = if volatile {
                        s.sample_volatile(r)
                    } else {
                        s.sample_key(r)
                    };
                    let Some(key) = key else { break };
                    let Some(entry) = s.peek(&key) else { continue };
                    let sc = score(entry, now);
                    if pool.iter().any(|(_, pd, pk)| *pd == d && *pk == key) {
                        continue;
                    }
                    let at = pool.partition_point(|(ps, _, _)| *ps <= sc);
                    if pool.len() < POOL_SIZE {
                        pool.insert(at, (sc, d, key));
                    } else if at > 0 {
                        pool.insert(at, (sc, d, key));
                        pool.remove(0);
                    }
                }
            }
            // Best candidates are at the end; skip any deleted meanwhile.
            let picked = loop {
                let Some((_, d, key)) = pool.pop() else {
                    break None;
                };
                if ks.db(d).peek(&key).is_some() {
                    break Some((d, key));
                }
            };
            ks.evict_pool = pool;
            picked
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sizes_and_policies() {
        assert_eq!(parse_memory("0").unwrap(), 0);
        assert_eq!(parse_memory("100").unwrap(), 100);
        assert_eq!(parse_memory("1k").unwrap(), 1000);
        assert_eq!(parse_memory("1KB").unwrap(), 1024);
        assert_eq!(parse_memory("2mb").unwrap(), 2 * 1024 * 1024);
        assert_eq!(parse_memory("1g").unwrap(), 1_000_000_000);
        assert!(parse_memory("1tb").is_err());
        assert!(parse_memory("mb").is_err());
        assert_eq!(Policy::parse("AllKeys-LRU").unwrap(), Policy::AllKeysLru);
        assert!(Policy::parse("lru").is_err());
        for (name, p) in Policy::NAMES {
            assert_eq!(p.as_str(), name);
        }
    }

    #[test]
    fn lfu_counter_grows_logarithmically_and_decays() {
        let now = start() + std::time::Duration::from_secs(3600);
        let mut stamp = lfu_stamp(LFU_INIT, now);
        // A few hundred hits move the counter only a little past the start.
        for _ in 0..200 {
            stamp = access(stamp, now, true);
        }
        let hot = frequency(stamp, now);
        assert!(hot > LFU_INIT && hot < 40, "{hot}");
        // One per idle minute.
        let later = now + std::time::Duration::from_secs(5 * 60);
        assert_eq!(frequency(stamp, later), hot - 5);
    }

    #[test]
    fn idle_time_in_seconds() {
        let t0 = start() + std::time::Duration::from_secs(10);
        let stamp = STAMPED | ticks(t0);
        assert_eq!(idle_seconds(stamp, t0), 0);
        assert_eq!(
            idle_seconds(stamp, t0 + std::time::Duration::from_millis(2500)),
            2
        );
    }
}
