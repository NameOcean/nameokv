//! Snapshot state and the SAVE / BGSAVE / auto-save machinery.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use crate::aof::{self, Aof};
use crate::clock::unix_now;
use crate::config::Config;
use crate::db::{Db, Keyspace};
use crate::rdb;

/// Persistence bookkeeping shared by all connections.
pub struct Persistence {
    pub config: Config,
    /// The settings that can change at runtime; read these, not `config`.
    pub live: crate::config::Live,
    /// Writes since the last successful snapshot.
    dirty: crate::sharded::ShardedCounter,
    /// Unix seconds of the last successful snapshot (or of startup).
    pub last_save: AtomicU64,
    pub bgsave_in_progress: AtomicBool,
    pub last_bgsave_ok: AtomicBool,
    /// Set once at startup when `appendonly` is on.
    aof: OnceLock<Arc<Aof>>,
}

impl Persistence {
    pub fn new(config: Config) -> Self {
        Persistence {
            live: crate::config::Live::new(&config),
            config,
            dirty: Default::default(),
            last_save: AtomicU64::new(unix_now().as_secs()),
            bgsave_in_progress: AtomicBool::new(false),
            last_bgsave_ok: AtomicBool::new(true),
            aof: OnceLock::new(),
        }
    }

    pub fn aof(&self) -> Option<&Arc<Aof>> {
        self.aof.get()
    }

    /// Flushes (and fsyncs) the AOF, if enabled. Used before exiting.
    pub fn sync_aof(&self) -> io::Result<()> {
        match self.aof() {
            Some(aof) => aof.flush_and_sync(),
            None => Ok(()),
        }
    }

    pub fn record_write(&self) {
        self.dirty.add(1);
    }

    pub fn record_writes(&self, n: u64) {
        self.dirty.add(n);
    }

    /// Writes since the last successful snapshot.
    pub fn dirty(&self) -> u64 {
        self.dirty.get()
    }

    pub(crate) fn mark_saved(&self, dirty_at_start: u64) {
        // Keep writes that arrived while the snapshot was being written.
        self.dirty.sub(dirty_at_start);
        self.last_save
            .store(unix_now().as_secs(), Ordering::Relaxed);
    }

    /// True when a save point's time and change thresholds are both met.
    pub fn should_autosave(&self) -> bool {
        let dirty = self.dirty();
        let elapsed = unix_now()
            .as_secs()
            .saturating_sub(self.last_save.load(Ordering::Relaxed));
        self.live
            .save_points()
            .iter()
            .any(|p| dirty >= p.changes && elapsed >= p.seconds && p.changes > 0)
    }
}

/// Writes a snapshot synchronously. The caller holds the store lock, so
/// every client waits until it finishes (that is what SAVE means).
pub fn save(ks: &Keyspace, p: &Persistence) -> io::Result<()> {
    let start = Instant::now();
    let dirty = p.dirty();
    rdb::save_to_path(ks, &p.config.rdb_path())?;
    p.mark_saved(dirty);
    eprintln!(
        "DB saved on disk ({} keys, {} ms)",
        ks.len(),
        start.elapsed().as_millis()
    );
    Ok(())
}

/// Starts a background snapshot. While the lock is held the snapshot only
/// takes a reference to each stripe (copy-on-write: a stripe is copied
/// when it's changed before being written out), then it is written to
/// disk on its own thread so clients keep running.
pub fn bgsave(ks: &Keyspace, p: &Arc<Persistence>) -> Result<(), &'static str> {
    if p.bgsave_in_progress.swap(true, Ordering::AcqRel) {
        return Err("Background save already in progress");
    }
    let dirty = p.dirty();
    let snapshot = ks.clone();
    let worker = Arc::clone(p);
    let spawned = std::thread::Builder::new()
        .name("nameokv-bgsave".into())
        .spawn(move || {
            let p = worker;
            let start = Instant::now();
            let keys = snapshot.len();
            match rdb::save_snapshot_to_path(snapshot, &p.config.rdb_path()) {
                Ok(()) => {
                    p.mark_saved(dirty);
                    p.last_bgsave_ok.store(true, Ordering::Relaxed);
                    eprintln!(
                        "Background saving terminated with success ({} keys, {} ms)",
                        keys,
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

/// What startup loaded, for the log.
#[derive(Debug, Default)]
pub struct StartupReport {
    pub lines: Vec<String>,
}

/// Loads data at startup and, with `appendonly`, opens the AOF.
///
/// With AOF on, the AOF is the source of truth (the RDB file is ignored),
/// as in the reference server. When AOF is turned on for the first time,
/// the existing RDB data is loaded and becomes the AOF's base, so enabling
/// it never starts you from an empty dataset.
pub fn load_on_startup(db: &Db) -> Result<StartupReport, String> {
    let p = db.persistence();
    let cfg = &p.config;
    let mut report = StartupReport::default();
    let mut loaded_from_aof = false;

    if cfg.appendonly {
        let dir = cfg.aof_dir();
        if aof::upgrade_legacy(&cfg.dir, &dir, &cfg.appendfilename).map_err(|e| {
            format!(
                "could not upgrade {}: {e}",
                cfg.dir.join(&cfg.appendfilename).display()
            )
        })? {
            report.lines.push(format!(
                "Moved the single-file AOF {} into {} (multi-part layout)",
                cfg.appendfilename,
                dir.display()
            ));
        }
        let start = Instant::now();
        if let Some((ks, r)) = aof::load(&dir, &cfg.appendfilename, cfg.databases)? {
            report.lines.push(format!(
                "DB loaded from append only file {}: {} keys ({} commands replayed) in {} ms",
                dir.display(),
                r.keys,
                r.commands,
                start.elapsed().as_millis()
            ));
            if let Some((file, len)) = r.truncated {
                report.lines.push(format!(
                    "  WARNING: {file} was truncated to {len} bytes (incomplete last command)"
                ));
            }
            *db.lock() = ks;
            loaded_from_aof = true;
        }
    }

    if !loaded_from_aof {
        let path = cfg.rdb_path();
        if path.exists() {
            let start = Instant::now();
            let (ks, stats) = rdb::load_from_path(&path, cfg.databases)
                .map_err(|e| format!("{}: {e}", path.display()))?;
            report.lines.push(format!(
                "DB loaded from {} (RDB v{}): {} keys in {} ms",
                path.display(),
                stats.version,
                stats.keys,
                start.elapsed().as_millis()
            ));
            if stats.expired > 0 {
                report
                    .lines
                    .push(format!("  skipped {} already-expired keys", stats.expired));
            }
            if stats.expired_fields > 0 {
                report.lines.push(format!(
                    "  skipped {} hash fields or set members whose own TTL had passed",
                    stats.expired_fields
                ));
            }
            *db.lock() = ks;
        }
    }

    open_aof(db, loaded_from_aof, &mut report)?;
    Ok(report)
}

/// Takes over `ks`, the data of the process this one replaces (see
/// `upgrade`), and with `appendonly` goes on with the AOF without
/// replaying it: it holds nothing that `ks` lacks.
pub fn adopt(db: &Db, ks: Keyspace, report: &mut StartupReport) -> Result<(), String> {
    *db.lock() = ks;
    let manifest_exists = db.persistence().config.appendonly
        && aof::manifest_exists(
            &db.persistence().config.aof_dir(),
            &db.persistence().config.appendfilename,
        );
    open_aof(db, manifest_exists, report)
}

/// With `appendonly`, opens the AOF (creating it from the data loaded
/// unless `existing`) and starts its background work.
fn open_aof(db: &Db, existing: bool, report: &mut StartupReport) -> Result<(), String> {
    let p = db.persistence();
    let cfg = &p.config;
    if cfg.appendonly {
        let dir = cfg.aof_dir();
        let ks = db.lock();
        let aof = Aof::open_or_create(&dir, &cfg.appendfilename, cfg.appendfsync, &ks)
            .map_err(|e| format!("could not open the AOF in {}: {e}", dir.display()))?;
        drop(ks);
        if !existing {
            report.lines.push(format!(
                "Created append only file in {} from the current data",
                dir.display()
            ));
        }
        aof.start_background();
        let _ = p.aof.set(aof);
    }
    Ok(())
}
