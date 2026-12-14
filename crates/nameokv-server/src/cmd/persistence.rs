use std::sync::Arc;
use std::sync::atomic::Ordering;

use nameokv_protocol::Frame;

use super::{Args, syntax_error};
use crate::db::Keyspace;
use crate::persist::{self, Persistence};

pub(super) fn save(s: &Keyspace, p: &Persistence) -> Frame {
    if p.bgsave_in_progress.load(Ordering::Acquire) {
        return Frame::error("ERR Background save already in progress");
    }
    match persist::save(s, p) {
        Ok(()) => Frame::ok(),
        Err(err) => {
            eprintln!("SAVE failed: {err}");
            Frame::error(format!("ERR {err}"))
        }
    }
}

pub(super) fn bgsave(s: &Keyspace, p: &Arc<Persistence>) -> Frame {
    match persist::bgsave(s, p) {
        Ok(()) => Frame::Simple("Background saving started".into()),
        Err(msg) => Frame::error(format!("ERR {msg}")),
    }
}

pub(super) fn lastsave(p: &Persistence) -> Frame {
    Frame::Integer(p.last_save.load(Ordering::Relaxed) as i64)
}

/// `SHUTDOWN [NOSAVE|SAVE]`: snapshots (if configured or asked) and exits.
pub(super) fn shutdown(s: &Keyspace, p: &Persistence, a: &Args) -> Frame {
    let save = match a.get(1).map(|o| o.to_ascii_uppercase()).as_deref() {
        None => !p.live.save_points().is_empty(),
        Some(b"SAVE") => true,
        Some(b"NOSAVE") => false,
        Some(_) => return syntax_error(),
    };
    if save {
        if let Err(err) = persist::save(s, p) {
            eprintln!("Error trying to save the DB, can't exit: {err}");
            return Frame::error("ERR Errors trying to SHUTDOWN. Check logs.");
        }
    }
    if let Err(err) = p.sync_aof() {
        eprintln!("Error flushing the AOF, can't exit: {err}");
        return Frame::error("ERR Errors trying to SHUTDOWN. Check logs.");
    }
    eprintln!("NameoKV is now ready to exit, bye bye...");
    crate::server::remove_exit_files();
    std::process::exit(0)
}

pub(super) fn bgrewriteaof(s: &Keyspace, p: &Persistence) -> Frame {
    let Some(aof) = p.aof() else {
        return Frame::error("ERR AOF is disabled; start the server with --appendonly yes");
    };
    match aof.start_rewrite(s) {
        Ok(()) => Frame::Simple("Background append only file rewriting started".into()),
        Err(msg) => Frame::error(format!("ERR {msg}")),
    }
}
