//! Snapshot state and the SAVE / BGSAVE / auto-save machinery.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use crate::clock::unix_now;
use crate::config::Config;
use crate::db::{Db, Store};
use crate::rdb;

/// Persistence bookkeeping shared by all connections.
#[derive(Debug)]
pub struct Persistence {
    pub config: Config,
    /// Writes since the last successful snapshot.
    pub dirty: AtomicU64,
    /// Unix seconds of the last successful snapshot (or of startup).
    pub last_save: AtomicU64,
    pub bgsave_in_progress: AtomicBool,
    pub last_bgsave_ok: AtomicBool,
}

impl Persistence {
    pub fn new(config: Config) -> Self {
        Persistence {
            config,
            dirty: AtomicU64::new(0),
            last_save: AtomicU64::new(unix_now().as_secs()),
            bgsave_in_progress: AtomicBool::new(false),
            last_bgsave_ok: AtomicBool::new(true),
        }
    }

    pub fn record_write(&self) {
        self.dirty.fetch_add(1, Ordering::Relaxed);
    }

    fn mark_saved(&self, dirty_at_start: u64) {
        // Keep writes that arrived while the snapshot was being written.
        self.dirty.fetch_sub(dirty_at_start, Ordering::Relaxed);
        self.last_save
            .store(unix_now().as_secs(), Ordering::Relaxed);
    }

    /// True when a save point's time and change thresholds are both met.
    pub fn should_autosave(&self) -> bool {
        let dirty = self.dirty.load(Ordering::Relaxed);
        let elapsed = unix_now()
            .as_secs()
            .saturating_sub(self.last_save.load(Ordering::Relaxed));
        self.config
            .save_points
            .iter()
            .any(|p| dirty >= p.changes && elapsed >= p.seconds && p.changes > 0)
    }
}

/// Writes a snapshot synchronously. The caller holds the store lock, so
/// every client waits until it finishes (that is what SAVE means).
pub fn save(store: &Store, p: &Persistence) -> io::Result<()> {
    let start = Instant::now();
    let dirty = p.dirty.load(Ordering::Relaxed);
    rdb::save_to_path(store, &p.config.rdb_path())?;
    p.mark_saved(dirty);
    eprintln!(
        "DB saved on disk ({} keys, {} ms)",
        store.len(),
        start.elapsed().as_millis()
    );
    Ok(())
}

/// Starts a background snapshot. The keyspace is copied while the lock is
/// held, then written to disk on its own thread so clients keep running.
pub fn bgsave(store: &Store, p: &Arc<Persistence>) -> Result<(), &'static str> {
    if p.bgsave_in_progress.swap(true, Ordering::AcqRel) {
        return Err("Background save already in progress");
    }
    let dirty = p.dirty.load(Ordering::Relaxed);
    let snapshot = store.clone();
    let worker = Arc::clone(p);
    let spawned = std::thread::Builder::new()
        .name("nameokv-bgsave".into())
        .spawn(move || {
            let p = worker;
            let start = Instant::now();
            match rdb::save_to_path(&snapshot, &p.config.rdb_path()) {
                Ok(()) => {
                    p.mark_saved(dirty);
                    p.last_bgsave_ok.store(true, Ordering::Relaxed);
                    eprintln!(
                        "Background saving terminated with success ({} keys, {} ms)",
                        snapshot.len(),
                        start.elapsed().as_millis()
                    );
                }
                Err(err) => {
                    p.last_bgsave_ok.store(false, Ordering::Relaxed);
                    eprintln!("Background saving error: {err}");
                }
            }
            p.bgsave_in_progress.store(false, Ordering::Release);
        });
    if spawned.is_err() {
        p.bgsave_in_progress.store(false, Ordering::Release);
        return Err("could not start background save thread");
    }
    Ok(())
}

/// Loads the RDB file named by the config into `db`, if it exists.
/// Returns the number of keys loaded, or `None` when there was no file.
pub fn load_on_startup(db: &Db) -> Result<Option<rdb::LoadStats>, String> {
    let path = db.persistence().config.rdb_path();
    if !path.exists() {
        return Ok(None);
    }
    let (store, stats) =
        rdb::load_from_path(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    *db.lock() = store;
    Ok(Some(stats))
}
