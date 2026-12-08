//! Cursor iteration for the SCAN family.
//!
//! Elements are visited in order of a hash seeded once per process, and a
//! cursor is the lowest hash not visited yet. Because a cursor names a point
//! in hash space rather than a slot in a table, it stays valid however the
//! collection grows, shrinks or rehashes between calls: an element that
//! exists for the whole scan keeps its hash, and the scan passes every hash
//! once. That is the guarantee clients rely on: every such element is
//! returned at least once. Elements added or removed during the scan may or
//! may not be returned.

use std::cell::Cell;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::OnceLock;

use foldhash::fast::FixedState;

/// The scan hash of `bytes`. Seeded randomly per process so clients can't
/// pile keys into one range. foldhash rather than the standard library's
/// SipHash: every key lookup hashes the key, and SipHash took about 30% of
/// the CPU under a GET/SET load (measured 2026-12-09).
#[inline]
pub fn hash(bytes: &[u8]) -> u64 {
    static STATE: OnceLock<FixedState> = OnceLock::new();
    STATE
        .get_or_init(|| FixedState::with_seed(RandomState::new().hash_one(0u8)))
        .hash_one(bytes)
}

/// A random 64-bit number (not cryptographic): wyrand, one generator per
/// thread, seeded from the OS-seeded standard hasher.
pub fn random_u64() -> u64 {
    thread_local! {
        static STATE: Cell<u64> = Cell::new(
            RandomState::new().hash_one(std::time::Instant::now()) | 1,
        );
    }
    STATE.with(|s| {
        let x = s.get().wrapping_add(0xa076_1d64_78bd_642f);
        s.set(x);
        let t = u128::from(x) * u128::from(x ^ 0xe703_7ed1_a0b4_28db);
        ((t >> 64) as u64) ^ (t as u64)
    })
}
