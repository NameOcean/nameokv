//! Append-only file persistence, in the multi-part layout used by Redis and
//! Valkey 7+: a directory holding a base snapshot, incremental command logs
//! and a manifest naming them. A directory written by either server loads
//! here, and ours loads there.
//!
//! Every successful write command is appended (as RESP) to an in-memory
//! buffer while the keyspace lock is held, so the log order is the execution
//! order. Connections flush that buffer to the file before sending replies,
//! so an acknowledged write has always reached the OS; `appendfsync` decides
//! when it reaches the disk.

mod load;
mod manifest;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub use load::{LoadReport, load};
pub use manifest::{FileInfo, Kind, Manifest};

use crate::config::Fsync;
use crate::db::Keyspace;
use crate::rdb;

/// Rewrite automatically once the incremental log is at least this big...
pub const AUTO_REWRITE_MIN_SIZE: u64 = 64 * 1024 * 1024;
/// ...and has grown by at least this percentage of the base size.
pub const AUTO_REWRITE_PERCENTAGE: u64 = 100;

/// Shared bookkeeping, held only briefly (commands are queued here while the
/// keyspace lock is held, so it must never wait on I/O).
struct State {
    manifest: Manifest,
    /// Encoded commands not yet written to the file.
    buf: Vec<u8>,
    base_size: u64,
    /// Total size of the incr files in the manifest.
    incr_size: u64,
    needs_fsync: bool,
    /// Database the log's current file last selected; `None` at the start
    /// of a file, so every file begins with an explicit `SELECT`.
    selected_db: Option<usize>,
}

/// The file being appended to. Its lock is held across `write()`; lock
/// order is writer, then state.
struct Writer {
    file: File,
    /// Its length, used to undo a partially failed write.
    file_len: u64,
    /// Bumped whenever logging switches to a new file.
    generation: u64,
    /// How much of the current file is known to be on disk (`always`).
    synced_len: u64,
    /// The buffer swapped out of `State` for writing, kept for its capacity.
    spare: Vec<u8>,
}

pub struct Aof {
    dir: PathBuf,
    basename: String,
    /// An `Fsync` (`as u8`); `CONFIG SET appendfsync` changes it.
    fsync: AtomicU8,
    state: Mutex<State>,
    writer: Mutex<Writer>,
    /// Serializes `always` fsyncs so one fsync covers every write before it.
    sync_lock: Mutex<()>,
    pub rewrite_in_progress: AtomicBool,
    pub last_rewrite_ok: AtomicBool,
    /// Set while writes to the log are failing; write commands are refused
    /// until it clears, so nothing is acknowledged that isn't logged.
    write_failing: AtomicBool,
}

/// Moves a single-file AOF from before the multi-part layout (`<dir>/<basename>`,
/// written by servers before 7.0) into `aof_dir` as the base of a new
/// manifest, as the reference server does on upgrade. Does nothing (and
/// returns false) if `aof_dir` already has a manifest or there is no such
/// file. The file keeps its name, so the base may be RDB-prefixed or plain
/// commands; the loader tells them apart.
pub fn upgrade_legacy(root: &Path, aof_dir: &Path, basename: &str) -> io::Result<bool> {
    let legacy = root.join(basename);
    if manifest_path(aof_dir, basename).exists() || !legacy.is_file() {
        return Ok(false);
    }
    fs::create_dir_all(aof_dir)?;
    let target = aof_dir.join(basename);
    if target.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} already exists", target.display()),
        ));
    }
    fs::rename(&legacy, &target)?;
    let manifest = Manifest {
        base: Some(FileInfo {
            name: basename.to_string(),
            seq: 1,
            kind: Kind::Base,
        }),
        ..Manifest::default()
    };
    manifest.persist(&manifest_path(aof_dir, basename))?;
    Ok(true)
}

/// True if `dir` holds an AOF manifest for `basename`.
pub fn manifest_exists(dir: &Path, basename: &str) -> bool {
    manifest_path(dir, basename).exists()
}

fn manifest_path(dir: &Path, basename: &str) -> PathBuf {
    dir.join(format!("{basename}.manifest"))
}

fn file_size(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

/// Appends `args` to `buf` as a RESP array of bulk strings.
fn encode_command(buf: &mut Vec<u8>, args: &[Vec<u8>]) {
    // Writing into a Vec can't fail.
    let _ = write!(buf, "*{}\r\n", args.len());
    for arg in args {
        let _ = write!(buf, "${}\r\n", arg.len());
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
}

impl Aof {
    /// Opens the AOF in `dir`, or creates it with `store` as the base when
    /// there is none yet.
    pub fn open_or_create(
        dir: &Path,
        basename: &str,
        fsync: Fsync,
        ks: &Keyspace,
    ) -> io::Result<Arc<Aof>> {
        fs::create_dir_all(dir)?;
        let mpath = manifest_path(dir, basename);
        let mut manifest = if mpath.exists() {
            let text = fs::read_to_string(&mpath)?;
            Manifest::parse(&text).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
        } else {
            let base = FileInfo {
                name: format!("{basename}.1.base.rdb"),
                seq: 1,
                kind: Kind::Base,
            };
            rdb::save_to_path(ks, &dir.join(&base.name))?;
            Manifest {
                base: Some(base),
                ..Manifest::default()
            }
        };
        if manifest.incrs.is_empty() {
            let seq = manifest.next_incr_seq();
            manifest.incrs.push(FileInfo {
                name: format!("{basename}.{seq}.incr.aof"),
                seq,
                kind: Kind::Incr,
            });
        }
        let current = manifest.incrs.last().expect("at least one incr");
        let current_path = dir.join(&current.name);
        let file = open_append(&current_path)?;
        manifest.persist(&mpath)?;

        let writer = Writer {
            file_len: file_size(&current_path),
            file,
            generation: 0,
            synced_len: 0,
            spare: Vec::new(),
        };
        let state = State {
            buf: Vec::new(),
            base_size: manifest
                .base
                .as_ref()
                .map_or(0, |b| file_size(&dir.join(&b.name))),
            incr_size: manifest
                .incrs
                .iter()
                .map(|f| file_size(&dir.join(&f.name)))
                .sum(),
            manifest,
            needs_fsync: false,
            selected_db: None,
        };
        Ok(Arc::new(Aof {
            dir: dir.to_path_buf(),
            basename: basename.to_string(),
            fsync: AtomicU8::new(fsync as u8),
            state: Mutex::new(state),
            writer: Mutex::new(writer),
            sync_lock: Mutex::new(()),
            rewrite_in_progress: AtomicBool::new(false),
            last_rewrite_ok: AtomicBool::new(true),
            write_failing: AtomicBool::new(false),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn writer(&self) -> MutexGuard<'_, Writer> {
        self.writer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn fsync_policy(&self) -> Fsync {
        Fsync::from_u8(self.fsync.load(Ordering::Relaxed))
    }

    pub fn set_fsync_policy(&self, policy: Fsync) {
        self.fsync.store(policy as u8, Ordering::Relaxed);
    }

    /// True while the log can't be written; write commands must be refused.
    pub fn is_write_failing(&self) -> bool {
        self.write_failing.load(Ordering::Acquire)
    }

    /// Queues a command run against database `db`. Call with the keyspace
    /// lock held, so the log order is the execution order.
    pub fn feed(&self, db: usize, args: &[Vec<u8>]) {
        let mut st = self.lock();
        if st.selected_db != Some(db) {
            encode_command(
                &mut st.buf,
                &[b"SELECT".to_vec(), db.to_string().into_bytes()],
            );
            st.selected_db = Some(db);
        }
        encode_command(&mut st.buf, args);
    }

    /// Logs several commands with nothing from other threads between them
    /// (a script's `MULTI ... EXEC`).
    pub fn feed_batch(&self, db: usize, commands: &[Vec<Vec<u8>>]) {
        let mut st = self.lock();
        if st.selected_db != Some(db) {
            encode_command(
                &mut st.buf,
                &[b"SELECT".to_vec(), db.to_string().into_bytes()],
            );
            st.selected_db = Some(db);
        }
        for args in commands {
            encode_command(&mut st.buf, args);
        }
    }

    /// Writes queued commands to the file. With `always`, also waits until
    /// they are on disk; fsyncs are shared, so one covers every write made
    /// before it started (group commit). This can block for milliseconds, so
    /// async callers should run it off the reactor in that mode.
    pub fn flush(&self) -> io::Result<()> {
        let (generation, end) = {
            let mut w = self.writer();
            self.write_pending(&mut w)?;
            (w.generation, w.file_len)
        };
        if self.fsync_policy() == Fsync::Always {
            self.sync_up_to(generation, end)?;
        }
        Ok(())
    }

    fn sync_up_to(&self, generation: u64, end: u64) -> io::Result<()> {
        let _turn = self
            .sync_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (file, target) = {
            let w = self.writer();
            // A file switch syncs the old file first, so a different
            // generation means our bytes are already on disk.
            if w.generation != generation || w.synced_len >= end {
                return Ok(());
            }
            (w.file.try_clone()?, w.file_len)
        };
        // The slow part runs without the writer lock, so other connections
        // keep writing; the next fsync picks their bytes up.
        match file.sync_data() {
            Ok(()) => {
                let mut w = self.writer();
                if w.generation == generation && w.synced_len < target {
                    w.synced_len = target;
                }
                Ok(())
            }
            Err(err) => {
                if !self.write_failing.swap(true, Ordering::AcqRel) {
                    eprintln!("AOF fsync failed, refusing writes until fixed: {err}");
                }
                Err(err)
            }
        }
    }

    /// Moves queued commands into the file (no fsync). The state lock is
    /// released during the write so commands can keep being queued.
    fn write_pending(&self, w: &mut Writer) -> io::Result<()> {
        let mut data = std::mem::take(&mut w.spare);
        data.clear();
        {
            let mut st = self.lock();
            if st.buf.is_empty() {
                w.spare = data;
                return Ok(());
            }
            std::mem::swap(&mut st.buf, &mut data);
        }
        match w.file.write_all(&data) {
            Ok(()) => {
                let n = data.len() as u64;
                w.file_len += n;
                w.spare = data;
                let mut st = self.lock();
                st.incr_size += n;
                st.needs_fsync = self.fsync_policy() != Fsync::Always;
                if self.write_failing.swap(false, Ordering::AcqRel) {
                    eprintln!("AOF writes are working again");
                }
                Ok(())
            }
            Err(err) => {
                // Drop any partial command so the file stays loadable, and
                // put the data back in front of anything queued since.
                let _ = w.file.set_len(w.file_len);
                let mut st = self.lock();
                data.extend_from_slice(&st.buf);
                st.buf = data;
                if !self.write_failing.swap(true, Ordering::AcqRel) {
                    eprintln!("error writing to the AOF, refusing writes until fixed: {err}");
                }
                Err(err)
            }
        }
    }

    /// Fsyncs the current file if anything was written since the last
    /// fsync. The (slow) fsync runs without holding the log lock.
    pub fn fsync_if_needed(&self) {
        let handle = {
            let w = self.writer();
            let mut st = self.lock();
            if !st.needs_fsync {
                return;
            }
            st.needs_fsync = false;
            w.file.try_clone()
        };
        if let Err(err) = handle.and_then(|f| f.sync_data()) {
            eprintln!("AOF fsync failed: {err}");
            self.lock().needs_fsync = true;
        }
    }

    /// Flush and fsync everything; used on shutdown.
    pub fn flush_and_sync(&self) -> io::Result<()> {
        let mut w = self.writer();
        self.write_pending(&mut w)?;
        w.file.sync_data()?;
        w.synced_len = w.file_len;
        self.lock().needs_fsync = false;
        Ok(())
    }

    /// Retries failed writes and fsyncs once per second (`everysec`).
    pub fn start_background(self: &Arc<Self>) {
        let aof = Arc::clone(self);
        let _ = std::thread::Builder::new()
            .name("nameokv-aof".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    let _ = aof.flush();
                    if aof.fsync_policy() == Fsync::EverySec {
                        aof.fsync_if_needed();
                    }
                }
            });
    }

    /// (base size, incr size) in bytes.
    pub fn sizes(&self) -> (u64, u64) {
        let st = self.lock();
        (st.base_size, st.incr_size)
    }

    pub fn should_auto_rewrite(&self) -> bool {
        let (base, incr) = self.sizes();
        incr >= AUTO_REWRITE_MIN_SIZE && incr * 100 >= base * AUTO_REWRITE_PERCENTAGE
    }

    /// Starts a background rewrite: switches logging to a new incr file,
    /// snapshots `store` (the caller holds its lock, so the snapshot and the
    /// switch happen at the same instant) and writes it as the new base on a
    /// separate thread. Until that finishes the manifest still lists the old
    /// base and every incr, so a crash at any point loses nothing.
    pub fn start_rewrite(self: &Arc<Self>, ks: &Keyspace) -> Result<(), String> {
        if self.rewrite_in_progress.swap(true, Ordering::AcqRel) {
            return Err("Background append only file rewriting already in progress".into());
        }
        let prepared = (|| -> io::Result<(FileInfo, u64)> {
            // The caller holds the keyspace lock, so nothing new is queued
            // while we drain the buffer into the old file and switch.
            let mut w = self.writer();
            self.write_pending(&mut w)?;
            // Whatever is logged in the old file must be durable before we
            // stop tracking it.
            if self.fsync_policy() != Fsync::No {
                w.file.sync_data()?;
            }
            let mut st = self.lock();
            let seq = st.manifest.next_incr_seq();
            let incr = FileInfo {
                name: format!("{}.{seq}.incr.aof", self.basename),
                seq,
                kind: Kind::Incr,
            };
            let file = open_append(&self.dir.join(&incr.name))?;
            let mut manifest = st.manifest.clone();
            manifest.incrs.push(incr.clone());
            manifest.persist(&manifest_path(&self.dir, &self.basename))?;
            st.manifest = manifest;
            st.needs_fsync = false;
            st.selected_db = None;
            w.file = file;
            w.file_len = 0;
            w.synced_len = 0;
            w.generation += 1;
            Ok((incr, st.manifest.next_base_seq()))
        })();
        let (new_incr, base_seq) = match prepared {
            Ok(v) => v,
            Err(err) => {
                self.rewrite_in_progress.store(false, Ordering::Release);
                return Err(format!("could not start AOF rewrite: {err}"));
            }
        };

        let snapshot = ks.clone();
        let aof = Arc::clone(self);
        let spawned = std::thread::Builder::new()
            .name("nameokv-aof-rewrite".into())
            .spawn(move || {
                let start = Instant::now();
                let keys = snapshot.len();
                match aof.finish_rewrite(snapshot, &new_incr, base_seq) {
                    Ok(()) => {
                        aof.last_rewrite_ok.store(true, Ordering::Relaxed);
                        eprintln!(
                            "Background AOF rewrite finished successfully ({} keys, {} ms)",
                            keys,
                            start.elapsed().as_millis()
                        );
                    }
                    Err(err) => {
                        aof.last_rewrite_ok.store(false, Ordering::Relaxed);
                        eprintln!("Background AOF rewrite failed: {err}");
                    }
                }
                aof.rewrite_in_progress.store(false, Ordering::Release);
            });
        if spawned.is_err() {
            self.rewrite_in_progress.store(false, Ordering::Release);
            return Err("could not start AOF rewrite thread".into());
        }
        Ok(())
    }

    fn finish_rewrite(
        &self,
        snapshot: Keyspace,
        new_incr: &FileInfo,
        base_seq: u64,
    ) -> io::Result<()> {
        let base = FileInfo {
            name: format!("{}.{base_seq}.base.rdb", self.basename),
            seq: base_seq,
            kind: Kind::Base,
        };
        let base_path = self.dir.join(&base.name);
        rdb::save_snapshot_to_path(snapshot, &base_path)?;

        let w = self.writer();
        let mut st = self.lock();
        let mut manifest = st.manifest.clone();
        let old_base = manifest.base.replace(base);
        let (kept, old_incrs): (Vec<_>, Vec<_>) = manifest
            .incrs
            .drain(..)
            .partition(|f| f.seq >= new_incr.seq);
        manifest.incrs = kept;
        let old_history = std::mem::take(&mut manifest.history);
        if let Err(err) = manifest.persist(&manifest_path(&self.dir, &self.basename)) {
            let _ = fs::remove_file(&base_path);
            return Err(err);
        }
        st.manifest = manifest;
        st.base_size = file_size(&base_path);
        st.incr_size = w.file_len;
        drop(st);
        drop(w);

        // The new manifest no longer references these.
        for f in old_base.into_iter().chain(old_incrs).chain(old_history) {
            let _ = fs::remove_file(self.dir.join(&f.name));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
