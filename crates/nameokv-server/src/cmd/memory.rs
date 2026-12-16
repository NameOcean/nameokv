//! `maxmemory` enforcement and the `MEMORY` command.

use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

use nameokv_protocol::Frame;

use super::{Args, bulk_array, parse_i64, run_locked, syntax_error};
use crate::db::{Bytes, Db, Entry, Keyspace, Value};
use crate::evict;
use crate::pubsub::Client;

pub(super) fn oom() -> Frame {
    Frame::error("OOM command not allowed when used memory > 'maxmemory'.")
}

/// Evicts keys until memory is under the limit or `over` says so. Each
/// eviction is a `DEL`, so the AOF, `WATCH` and replicas-to-be see it.
/// Returns false if the limit couldn't be met.
pub(super) fn make_room(
    ks: &mut Keyspace,
    db: &Db,
    mut over: impl FnMut(&Keyspace) -> bool,
) -> bool {
    let p = db.persistence();
    let mut helper: Option<(Client, crate::pubsub::Inbox)> = None;
    while over(ks) {
        let Some((d, key)) = evict::pick(ks, p.live.maxmemory_policy(), p.live.maxmemory_samples())
        else {
            return false;
        };
        let (client, _) = helper.get_or_insert_with(|| Client::new(db.hub().clone()));
        client.db = d;
        db.notify_scope(d).evicting(&key, || {
            run_locked(b"DEL", &[b"DEL".to_vec(), key.clone()], ks, db, client);
        });
        ks.evicted += 1;
    }
    true
}

/// Approximate heap bytes of one key: the map slot, the scan index entry,
/// the expiry index entry if any, and the value. Collections are
/// estimated from `samples` elements (0 = all), like the reference server.
pub fn usage(key: &[u8], entry: &Entry, samples: usize) -> usize {
    const ARC_HEADER: usize = 2 * size_of::<usize>();
    let mut total = size_of::<(Arc<[u8]>, Entry)>() + 1 // map slot + control byte
        + ARC_HEADER + key.len()
        + size_of::<(u64, Arc<[u8]>)>(); // scan index
    if entry.expires_at().is_some() {
        total += size_of::<(Instant, Vec<u8>)>() + key.len() + 2 * size_of::<usize>();
    }
    let sampled = |len: usize, sizes: &mut dyn Iterator<Item = usize>| -> usize {
        let take = if samples == 0 { len } else { samples.min(len) };
        if take == 0 {
            return 0;
        }
        let sum: usize = sizes.take(take).sum();
        sum * len / take
    };
    total += match &entry.value {
        Value::Str(s) => s.heap_bytes(),
        Value::List(l) => {
            l.capacity() * size_of::<Bytes>() + sampled(l.len(), &mut l.iter().map(Vec::capacity))
        }
        Value::Set(set) if set.is_compact() => set.table_bytes(),
        Value::Set(set) => set.table_bytes() + sampled(set.len(), &mut set.iter().map(|m| m.len())),
        Value::Hash(h) if h.is_packed() => h.table_bytes(),
        Value::Hash(h) => {
            h.table_bytes() + sampled(h.len(), &mut h.iter().map(|(k, v)| k.len() + v.len()))
        }
        Value::ZSet(z) if z.is_packed() => z.packed_bytes().unwrap_or(0),
        Value::ZSet(z) => {
            // A tree entry, an index entry (both pointing at one shared
            // copy of the member) and the shared copy's header.
            let per = 24 + 24 * 8 / 7 + 1 + 16;
            z.len() * per + sampled(z.len(), &mut z.iter().map(|(m, _)| m.len()))
        }
        Value::Stream(st) => st.bytes(),
    };
    total
}

const HELP: &[&str] = &[
    "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DOCTOR",
    "    Return memory problems reports.",
    "MALLOC-STATS",
    "    Return internal statistics report from the memory allocator.",
    "PURGE",
    "    Attempt to purge dirty pages for reclamation by the allocator.",
    "STATS",
    "    Return information about the memory usage of the server.",
    "USAGE <key> [SAMPLES <count>]",
    "    Return memory in bytes used by <key> and its value. Nested values are",
    "    sampled up to <count> times (default: 5, 0 means sample all).",
    "HELP",
    "    Print this help.",
];

pub(super) fn memory(ks: &mut Keyspace, current: usize, a: &Args) -> Frame {
    let sub = a[1].to_ascii_uppercase();
    match (sub.as_slice(), a.len()) {
        (b"HELP", 2) => bulk_array(
            HELP.iter()
                .map(|l| l.as_bytes().to_vec())
                .collect::<Vec<_>>(),
        ),
        (b"USAGE", 3..) => {
            let samples = match &a[3..] {
                [] => 5,
                [opt, n] if opt.eq_ignore_ascii_case(b"SAMPLES") => match parse_i64(n) {
                    Some(n) if n >= 0 => n as usize,
                    Some(_) => return syntax_error(),
                    None => return Frame::error("ERR value is not an integer or out of range"),
                },
                _ => return syntax_error(),
            };
            match ks.db(current).get_untouched(&a[2]) {
                Some(entry) => Frame::Integer(usage(&a[2], entry, samples) as i64),
                None => Frame::Null,
            }
        }
        (b"DOCTOR", 2) => Frame::Verbatim(
            b"No problems detected. (NameoKV tracks memory with a counting allocator; \
              see INFO memory.)"
                .to_vec(),
        ),
        (b"MALLOC-STATS", 2) => {
            Frame::Verbatim(b"Stats not supported for the current allocator".to_vec())
        }
        (b"PURGE", 2) => Frame::ok(),
        (b"STATS", 2) => {
            let used = crate::alloc::used_memory() as i64;
            let peak = crate::alloc::peak_memory() as i64;
            Frame::Map(vec![
                Frame::bulk("peak.allocated"),
                Frame::Integer(peak),
                Frame::bulk("total.allocated"),
                Frame::Integer(used),
                Frame::bulk("keys.count"),
                Frame::Integer(ks.len() as i64),
            ])
        }
        (b"HELP" | b"USAGE" | b"DOCTOR" | b"MALLOC-STATS" | b"PURGE" | b"STATS", _) => {
            Frame::error(format!(
                "ERR wrong number of arguments for 'memory|{}' command",
                String::from_utf8_lossy(&a[1]).to_lowercase()
            ))
        }
        _ => Frame::error(format!(
            "ERR unknown subcommand '{}'. Try MEMORY HELP.",
            String::from_utf8_lossy(&a[1])
        )),
    }
}
