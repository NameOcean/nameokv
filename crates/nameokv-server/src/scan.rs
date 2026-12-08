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

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::OnceLock;

/// The scan hash of `bytes`. Seeded randomly per process so clients can't
/// pile keys into one range.
pub fn hash(bytes: &[u8]) -> u64 {
    static SEED: OnceLock<RandomState> = OnceLock::new();
    SEED.get_or_init(RandomState::new).hash_one(bytes)
}

/// A random 64-bit number (not cryptographic).
pub fn random_u64() -> u64 {
    RandomState::new().hash_one(std::time::Instant::now())
}
