//! A global allocator wrapper that counts live heap bytes, the basis for
//! `maxmemory` and `INFO memory` (like the reference server's
//! `used_memory`). The server binary installs it; embedders may too. If it
//! isn't installed, used memory reads as 0 and `maxmemory` never triggers.
//!
//! Underneath is the platform allocator, except on musl (the static Linux
//! builds), whose malloc is slow for a multithreaded server: there it is
//! mimalloc.

#[cfg(not(target_env = "musl"))]
use std::alloc::System;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

/// Install with `#[global_allocator] static A: Counting = Counting;`.
pub struct Counting;

#[cfg(target_env = "musl")]
static BACKEND: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(not(target_env = "musl"))]
static BACKEND: System = System;

/// The allocator underneath, as `INFO memory` reports it.
pub const ALLOCATOR: &str = if cfg!(target_env = "musl") {
    "mimalloc"
} else {
    "libc"
};

/// The count is split over cache-line-sized shards, one per thread (mod
/// `SHARDS`), so threads allocating at once don't fight over one counter.
/// A shard may go negative (memory freed on another thread); the sum
/// can't.
const SHARDS: usize = 32;

#[repr(align(128))]
struct Shard(AtomicIsize);

static COUNTS: [Shard; SHARDS] = [const { Shard(AtomicIsize::new(0)) }; SHARDS];
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    // Const-initialized without a destructor, so using it never allocates.
    static MY_SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn shard() -> &'static AtomicIsize {
    let i = MY_SHARD
        .try_with(|slot| {
            let mut i = slot.get();
            if i == usize::MAX {
                i = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
                slot.set(i);
            }
            i
        })
        .unwrap_or(0); // thread shutting down
    &COUNTS[i].0
}

fn add(n: usize) {
    shard().fetch_add(n as isize, Ordering::Relaxed);
}

fn sub(n: usize) {
    shard().fetch_sub(n as isize, Ordering::Relaxed);
}

// SAFETY: every call is forwarded to `BACKEND` unchanged; the counter is
// only bookkeeping.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { BACKEND.alloc(layout) };
        if !p.is_null() {
            add(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { BACKEND.alloc_zeroed(layout) };
        if !p.is_null() {
            add(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { BACKEND.dealloc(ptr, layout) };
        sub(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { BACKEND.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            if new_size >= layout.size() {
                add(new_size - layout.size());
            } else {
                sub(layout.size() - new_size);
            }
        }
        p
    }
}

/// Heap bytes currently allocated (0 if `Counting` isn't installed).
pub fn used_memory() -> usize {
    let sum: isize = COUNTS.iter().map(|s| s.0.load(Ordering::Relaxed)).sum();
    let used = sum.max(0) as usize;
    PEAK.fetch_max(used, Ordering::Relaxed);
    used
}

/// The highest `used_memory` seen so far (sampled when it is read).
pub fn peak_memory() -> usize {
    PEAK.load(Ordering::Relaxed).max(used_memory())
}

/// `1.50M`-style sizes, as `INFO memory` prints them.
pub fn human(bytes: u64) -> String {
    const UNITS: [(&str, f64); 5] = [
        ("P", 1024f64 * 1024. * 1024. * 1024. * 1024.),
        ("T", 1024f64 * 1024. * 1024. * 1024.),
        ("G", 1024f64 * 1024. * 1024.),
        ("M", 1024f64 * 1024.),
        ("K", 1024f64),
    ];
    for (unit, size) in UNITS {
        if bytes as f64 >= size {
            return format!("{:.2}{unit}", bytes as f64 / size);
        }
    }
    format!("{bytes}B")
}

#[cfg(test)]
mod tests {
    #[test]
    fn human_sizes() {
        assert_eq!(super::human(0), "0B");
        assert_eq!(super::human(1023), "1023B");
        assert_eq!(super::human(1536), "1.50K");
        assert_eq!(super::human(3 * 1024 * 1024 * 1024), "3.00G");
    }
}
