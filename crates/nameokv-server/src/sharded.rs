//! Locks and counters that every command touches, split per thread so
//! cores don't pass one cache line back and forth (at millions of
//! commands a second that line was a measurable cost).

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, TryLockError};

use crate::stats::{SHARDS, my_shard};

#[derive(Default)]
#[repr(align(128))]
struct Padded<T>(T);

/// A readers-writer lock whose readers each count on their thread's own
/// cache line. Taking it shared costs one uncontended atomic add; taking
/// it exclusively waits for every shard to drain. A waiting writer keeps
/// new readers out (as `std::sync::RwLock` does), and readers that find a
/// writer wait on the writer's mutex, so they sleep rather than spin.
pub struct ShardedRwLock {
    readers: [Padded<AtomicUsize>; SHARDS],
    writing: AtomicBool,
    /// Held by the writer for as long as it holds the lock.
    writer: Mutex<()>,
}

impl Default for ShardedRwLock {
    fn default() -> Self {
        ShardedRwLock {
            readers: std::array::from_fn(|_| Padded::default()),
            writing: AtomicBool::new(false),
            writer: Mutex::new(()),
        }
    }
}

impl ShardedRwLock {
    pub fn read(&self) -> ReadGuard<'_> {
        let shard = my_shard();
        let count = &self.readers[shard].0;
        loop {
            // With the writer's store-then-load below, at least one side
            // sees the other (both sequentially consistent).
            count.fetch_add(1, Ordering::SeqCst);
            if !self.writing.load(Ordering::SeqCst) {
                return ReadGuard { lock: self, shard };
            }
            count.fetch_sub(1, Ordering::Release);
            // Sleeps until the writer is done.
            drop(self.writer.lock().unwrap_or_else(|p| p.into_inner()));
        }
    }

    pub fn write(&self) -> WriteGuard<'_> {
        let writer = self.writer.lock().unwrap_or_else(|p| p.into_inner());
        self.writing.store(true, Ordering::SeqCst);
        let mut spins = 0u32;
        while !self.drained() {
            // Readers hold the lock for one command; a script on the
            // shared path can hold it longer, so back off to sleeping.
            spins += 1;
            if spins < 64 {
                std::hint::spin_loop();
            } else if spins < 128 {
                std::thread::yield_now();
            } else {
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
        }
        WriteGuard {
            lock: self,
            _writer: writer,
        }
    }

    /// The lock exclusively if nobody holds it at all, as
    /// `RwLock::try_write`.
    pub fn try_write(&self) -> Option<WriteGuard<'_>> {
        let writer = match self.writer.try_lock() {
            Ok(g) => g,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        self.writing.store(true, Ordering::SeqCst);
        if !self.drained() {
            self.writing.store(false, Ordering::SeqCst);
            return None;
        }
        Some(WriteGuard {
            lock: self,
            _writer: writer,
        })
    }

    /// Whether a writer is waiting for (or holds) the lock: readers that
    /// hold it across several commands let go when this is set.
    pub fn writer_waiting(&self) -> bool {
        self.writing.load(Ordering::Relaxed)
    }

    fn drained(&self) -> bool {
        self.readers.iter().all(|r| r.0.load(Ordering::SeqCst) == 0)
    }
}

pub struct ReadGuard<'a> {
    lock: &'a ShardedRwLock,
    /// The shard counted on, which the guard gives back even when dropped
    /// on another thread.
    shard: usize,
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.lock.readers[self.shard]
            .0
            .fetch_sub(1, Ordering::Release);
    }
}

pub struct WriteGuard<'a> {
    lock: &'a ShardedRwLock,
    // Dropped after `drop` below clears `writing`, so readers woken by its
    // release see the lock free.
    _writer: MutexGuard<'a, ()>,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.lock.writing.store(false, Ordering::SeqCst);
    }
}

/// A counter added to on every thread and read rarely: each thread adds
/// on its own cache line, reads sum the shards.
#[derive(Default)]
pub struct ShardedCounter {
    shards: [Padded<AtomicU64>; SHARDS],
}

impl ShardedCounter {
    pub fn add(&self, n: u64) {
        self.shards[my_shard()].0.fetch_add(n, Ordering::Relaxed);
    }

    /// Takes `n` off the total (it may go "below zero" in one shard; the
    /// sum wraps back).
    pub fn sub(&self, n: u64) {
        self.shards[0].0.fetch_sub(n, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.shards
            .iter()
            .fold(0u64, |s, c| s.wrapping_add(c.0.load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicI64;

    #[test]
    fn counter_sums_across_threads() {
        let c = Arc::new(ShardedCounter::default());
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let c = Arc::clone(&c);
                std::thread::spawn(move || (0..1000).for_each(|_| c.add(1)))
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        assert_eq!(c.get(), 8000);
        c.sub(8000);
        assert_eq!(c.get(), 0);
        c.add(3);
        assert_eq!(c.get(), 3);
    }

    #[test]
    fn writers_exclude_readers_and_each_other() {
        let lock = Arc::new(ShardedRwLock::default());
        // Readers add 1 and check no writer is in; writers set -1000
        // while inside and check nobody else is.
        let inside = Arc::new(AtomicI64::new(0));
        let hs: Vec<_> = (0..8)
            .map(|t| {
                let (lock, inside) = (Arc::clone(&lock), Arc::clone(&inside));
                std::thread::spawn(move || {
                    for i in 0..2000 {
                        if (i + t) % 50 == 0 {
                            let _w = lock.write();
                            assert_eq!(inside.swap(-1000, Ordering::SeqCst), 0);
                            std::hint::spin_loop();
                            assert_eq!(inside.swap(0, Ordering::SeqCst), -1000);
                        } else {
                            let _r = lock.read();
                            assert!(inside.fetch_add(1, Ordering::SeqCst) >= 0);
                            inside.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
    }

    #[test]
    fn try_write_fails_while_read_or_written() {
        let lock = ShardedRwLock::default();
        let r = lock.read();
        assert!(lock.try_write().is_none());
        drop(r);
        let w = lock.try_write().expect("free");
        assert!(lock.try_write().is_none());
        drop(w);
        // A failed try_write lets readers in again.
        drop(lock.read());
        assert!(lock.try_write().is_some());
    }
}
