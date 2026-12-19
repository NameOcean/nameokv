use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use super::*;
use crate::clock::{instant_to_unix_ms, unix_now};
use crate::db::{Entry, Keyspace, Part, Value};
use crate::stream::{Stream, StreamId};

/// Where encoded bytes go: a `Vec` for `DUMP`, [`Blocks`] for a file.
trait Sink {
    fn put(&mut self, b: &[u8]) -> io::Result<()>;
}

impl Sink for Vec<u8> {
    fn put(&mut self, b: &[u8]) -> io::Result<()> {
        self.extend_from_slice(b);
        Ok(())
    }
}

/// The RDB encoding of lengths, strings and the rest, over a [`Sink`].
struct Enc<S> {
    out: S,
}

impl<S: Sink> Enc<S> {
    fn bytes(&mut self, b: &[u8]) -> io::Result<()> {
        self.out.put(b)
    }

    fn byte(&mut self, b: u8) -> io::Result<()> {
        self.bytes(&[b])
    }

    fn len(&mut self, n: u64) -> io::Result<()> {
        if n < 1 << 6 {
            self.byte(n as u8)
        } else if n < 1 << 14 {
            self.bytes(&[0x40 | (n >> 8) as u8, n as u8])
        } else if n <= u32::MAX as u64 {
            let mut b = [0x80, 0, 0, 0, 0];
            b[1..].copy_from_slice(&(n as u32).to_be_bytes());
            self.bytes(&b)
        } else {
            let mut b = [0x81, 0, 0, 0, 0, 0, 0, 0, 0];
            b[1..].copy_from_slice(&n.to_be_bytes());
            self.bytes(&b)
        }
    }

    fn string(&mut self, s: &[u8]) -> io::Result<()> {
        // Small canonical integers get the compact integer encoding.
        if let Some(n) = canonical_int(s) {
            if let Ok(v) = i8::try_from(n) {
                return self.bytes(&[0xC0, v as u8]);
            }
            if let Ok(v) = i16::try_from(n) {
                let [a, b] = v.to_le_bytes();
                return self.bytes(&[0xC1, a, b]);
            }
            if let Ok(v) = i32::try_from(n) {
                let [a, b, c, d] = v.to_le_bytes();
                return self.bytes(&[0xC2, a, b, c, d]);
            }
        }
        self.len(s.len() as u64)?;
        self.bytes(s)
    }
}

/// `s` as an integer, only if formatting it back gives exactly `s` (no
/// sign on zero, no leading zeros, no `+`).
fn canonical_int(s: &[u8]) -> Option<i64> {
    let (neg, digits) = match s {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 10 || (digits[0] == b'0' && (neg || digits.len() > 1)) {
        return None;
    }
    let mut n: i64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        n = n * 10 + (d - b'0') as i64;
    }
    Some(if neg { -n } else { n })
}

/// Threads encoding a file at most.
const MAX_THREADS: usize = 8;

/// A piece of an RDB file: fixed bytes, or the keys of one stripe (taken
/// by the thread that encodes it, and dropped right after).
enum Piece {
    Bytes(Vec<u8>),
    Part(Mutex<Option<Arc<Part>>>),
}

/// A piece encoded, with its CRC and what its length does to the CRC
/// before it.
struct Encoded {
    bytes: Vec<u8>,
    crc: u64,
    shift: crc64::Shift,
}

/// The file cut into pieces: header and AUX fields, then per database
/// its SELECTDB/RESIZEDB and one piece per stripe, then EOF.
fn pieces(ks: Keyspace, now: Instant) -> io::Result<Vec<Piece>> {
    let dbs = ks.into_parts();
    // Field deadlines need the types of RDB 12; files without them stay
    // readable by older servers.
    let version = if dbs.iter().flatten().any(|p| p.field_expiring_count() > 0) {
        FIELD_TTL_VERSION
    } else {
        WRITE_VERSION
    };
    let mut w = Enc { out: Vec::new() };
    w.bytes(format!("REDIS{version:04}").as_bytes())?;
    let aux: [(&str, String); 5] = [
        ("redis-ver", "7.2.4".into()),
        ("redis-bits", "64".into()),
        ("ctime", unix_now().as_secs().to_string()),
        ("aof-base", "0".into()),
        ("nameokv-ver", crate::VERSION.into()),
    ];
    for (key, value) in &aux {
        w.byte(OP_AUX)?;
        w.string(key.as_bytes())?;
        w.string(value.as_bytes())?;
    }
    let mut pieces = Vec::new();
    for (index, parts) in dbs.into_iter().enumerate() {
        let (keys, expiring) = parts
            .iter()
            .map(|p| p.live_counts(now))
            .fold((0, 0), |(a, b), (k, e)| (a + k, b + e));
        if keys == 0 {
            continue;
        }
        w.byte(OP_SELECTDB)?;
        w.len(index as u64)?;
        w.byte(OP_RESIZEDB)?;
        w.len(keys as u64)?;
        w.len(expiring as u64)?;
        pieces.push(Piece::Bytes(std::mem::take(&mut w.out)));
        pieces.extend(
            parts
                .into_iter()
                .filter(|p| !p.is_empty())
                .map(|p| Piece::Part(Mutex::new(Some(p)))),
        );
    }
    w.byte(OP_EOF)?;
    pieces.push(Piece::Bytes(w.out));
    Ok(pieces)
}

/// Serializes every non-empty database of `ks` as an RDB file. Works on
/// a copy-on-write snapshot (see [`write_snapshot`]), which costs a
/// reference per stripe.
pub fn write<W: Write>(ks: &Keyspace, out: W) -> io::Result<()> {
    write_snapshot(ks.clone(), out)
}

/// [`write`] from a snapshot it owns (BGSAVE's, an AOF rewrite's). The
/// stripes are encoded and checksummed on up to [`MAX_THREADS`] threads,
/// the pieces' CRCs combined, and this thread writes them in order. Each
/// stripe is let go of once encoded, so the live keyspace stops copying
/// it on its next write.
pub fn write_snapshot<W: Write>(ks: Keyspace, mut out: W) -> io::Result<()> {
    let now = Instant::now();
    let pieces = pieces(ks, now)?;
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, MAX_THREADS);
    // Workers stay at most this many pieces ahead of the writer, which
    // bounds the memory held by encoded pieces waiting their turn.
    let window = 4 * threads;
    let next = AtomicUsize::new(0);
    let written = (Mutex::new(0usize), Condvar::new());
    let stop = AtomicBool::new(false);
    let (tx, rx) = sync_channel::<(usize, io::Result<Encoded>)>(window);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let tx = tx.clone();
            let (pieces, next, written, stop) = (&pieces, &next, &written, &stop);
            scope.spawn(move || {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(piece) = pieces.get(i) else { break };
                    {
                        let (done, turn) = written;
                        let mut done = done.lock().expect("rdb writer");
                        while i >= *done + window && !stop.load(Ordering::Relaxed) {
                            done = turn.wait(done).expect("rdb writer");
                        }
                    }
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let encoded = encode_piece(piece, now);
                    if tx.send((i, encoded)).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        let result = (|| {
            let mut crc = 0;
            let mut waiting = std::collections::BTreeMap::new();
            let mut at = 0;
            while at < pieces.len() {
                let Some(e) = waiting.remove(&at) else {
                    let (i, e) = rx
                        .recv()
                        .map_err(|_| io::Error::other("an RDB encoding thread stopped"))?;
                    waiting.insert(i, e?);
                    continue;
                };
                let Encoded {
                    bytes,
                    crc: sum,
                    shift,
                } = e;
                out.write_all(&bytes)?;
                crc = shift.apply(crc) ^ sum;
                at += 1;
                *written.0.lock().expect("rdb writer") = at;
                written.1.notify_all();
            }
            out.write_all(&crc.to_le_bytes())?;
            out.flush()
        })();
        // On an error, wake and stop the workers before the scope joins them.
        stop.store(true, Ordering::Relaxed);
        written.1.notify_all();
        drop(rx);
        result
    })
}

fn encode_piece(piece: &Piece, now: Instant) -> io::Result<Encoded> {
    let bytes = match piece {
        Piece::Bytes(b) => b.clone(),
        Piece::Part(part) => {
            let part = part
                .lock()
                .expect("rdb piece")
                .take()
                .expect("encoded once");
            let mut w = Enc { out: Vec::new() };
            let live = part
                .entries()
                .filter(|(_, e)| e.expires_at().is_none_or(|at| at > now));
            write_entries(&mut w, live)?;
            w.out
        }
    };
    Ok(Encoded {
        crc: crc64::update(0, &bytes),
        shift: crc64::Shift::new(bytes.len()),
        bytes,
    })
}

fn write_entries<'a, S: Sink>(
    w: &mut Enc<S>,
    live: impl Iterator<Item = (&'a [u8], &'a Entry)>,
) -> io::Result<()> {
    for (key, entry) in live {
        if let Some(at) = entry.expires_at() {
            w.byte(OP_EXPIRETIME_MS)?;
            w.bytes(&instant_to_unix_ms(at).to_le_bytes())?;
        }
        w.byte(value_type(&entry.value))?;
        w.string(key)?;
        write_value(w, &entry.value)?;
    }
    Ok(())
}

/// The RDB type byte NameoKV writes for a value.
fn value_type(value: &Value) -> u8 {
    match value {
        Value::Str(_) => TYPE_STRING,
        Value::List(_) => TYPE_LIST,
        Value::Set(s) => match s.rdb_blob() {
            Some((true, _)) => TYPE_SET_INTSET,
            Some((false, _)) => TYPE_SET_LISTPACK,
            None => TYPE_SET,
        },
        Value::Hash(h) if h.ttl_count() > 0 && h.is_packed() => TYPE_HASH_LISTPACK_EX,
        Value::Hash(h) if h.ttl_count() > 0 => TYPE_HASH_METADATA,
        Value::Hash(h) if h.is_packed() => TYPE_HASH_LISTPACK,
        Value::Hash(_) => TYPE_HASH,
        Value::ZSet(z) if z.is_packed() => TYPE_ZSET_LISTPACK,
        Value::ZSet(_) => TYPE_ZSET_2,
        Value::Stream(_) => TYPE_STREAM_LISTPACKS_3,
    }
}

fn write_value<S: Sink>(w: &mut Enc<S>, value: &Value) -> io::Result<()> {
    match value {
        Value::Str(v) => w.string(v)?,
        Value::List(list) => {
            w.len(list.len() as u64)?;
            for item in list.iter() {
                w.string(item)?;
            }
        }
        Value::Set(set) => match set.rdb_blob() {
            Some((_, blob)) => w.string(&blob)?,
            None => {
                w.len(set.len() as u64)?;
                for member in set.iter() {
                    w.string(&member)?;
                }
            }
        },
        Value::Hash(hash) if hash.ttl_count() > 0 => {
            let min = hash.min_ttl().expect("has deadlines");
            w.bytes(&min.to_le_bytes())?;
            if hash.is_packed() {
                // Triples: field, value, deadline or 0.
                let ttls: Vec<Vec<u8>> = hash
                    .iter_ttl()
                    .map(|(_, _, at)| at.unwrap_or(0).to_string().into_bytes())
                    .collect();
                let items = hash
                    .iter()
                    .zip(&ttls)
                    .flat_map(|((f, v), t)| [f, v, t.as_slice()]);
                w.string(&packed::encode_listpack(items))?;
            } else {
                // Per field 0, or 1 + its distance from the soonest.
                w.len(hash.len() as u64)?;
                for (field, value, at) in hash.iter_ttl() {
                    w.len(at.map_or(0, |at| at - min + 1))?;
                    w.string(field)?;
                    w.string(value)?;
                }
            }
        }
        Value::Hash(hash) if hash.is_packed() => {
            let items = hash.iter().flat_map(|(f, v)| [f, v]);
            w.string(&packed::encode_listpack(items))?;
        }
        Value::Hash(hash) => {
            w.len(hash.len() as u64)?;
            for (field, value) in hash.iter() {
                w.string(field)?;
                w.string(value)?;
            }
        }
        Value::ZSet(z) if z.is_packed() => {
            let items: Vec<(&[u8], Vec<u8>)> = z
                .iter()
                .map(|(m, score)| (m, listpack_score(score)))
                .collect();
            let flat = items.iter().flat_map(|(m, s)| [*m, s.as_slice()]);
            w.string(&packed::encode_listpack(flat))?;
        }
        Value::ZSet(z) => {
            w.len(z.len() as u64)?;
            for (member, score) in z.iter() {
                w.string(member)?;
                w.bytes(&score.to_le_bytes())?;
            }
        }
        Value::Stream(st) => write_stream(w, st)?,
    }
    Ok(())
}

/// A stream ID as the 16 big-endian bytes the reference server uses for
/// radix tree keys and PEL records.
fn stream_id_bytes(id: StreamId) -> [u8; 16] {
    let mut b = [0; 16];
    b[..8].copy_from_slice(&id.ms.to_be_bytes());
    b[8..].copy_from_slice(&id.seq.to_be_bytes());
    b
}

/// Entry flags in a stream listpack.
const STREAM_ITEM_FLAG_SAME_FIELDS: i64 = 2;

/// One listpack node: the master entry (the first entry's fields), then each
/// entry as flags, ID offsets from the master ID, its fields (or only the
/// values when the fields are the master's), and its element count.
fn stream_node(
    master_id: StreamId,
    master_fields: &[Vec<u8>],
    entries: &[(StreamId, &[Vec<u8>])],
) -> Vec<u8> {
    let master_fields: Vec<&[u8]> = master_fields.iter().map(Vec::as_slice).collect();
    let mut items: Vec<Vec<u8>> = vec![
        entries.len().to_string().into_bytes(),
        b"0".to_vec(),
        master_fields.len().to_string().into_bytes(),
    ];
    items.extend(master_fields.iter().map(|f| f.to_vec()));
    items.push(b"0".to_vec());
    for (id, fields) in entries {
        let names: Vec<&[u8]> = fields.iter().step_by(2).map(Vec::as_slice).collect();
        let same = names == master_fields;
        let n = names.len() as i64;
        items.push(
            (if same {
                STREAM_ITEM_FLAG_SAME_FIELDS
            } else {
                0
            })
            .to_string()
            .into_bytes(),
        );
        items.push(
            (id.ms.wrapping_sub(master_id.ms) as i64)
                .to_string()
                .into_bytes(),
        );
        items.push(
            (id.seq.wrapping_sub(master_id.seq) as i64)
                .to_string()
                .into_bytes(),
        );
        if same {
            items.extend(fields.iter().skip(1).step_by(2).cloned());
        } else {
            items.push(n.to_string().into_bytes());
            items.extend(fields.iter().cloned());
        }
        let lp_count = if same { n + 3 } else { 2 * n + 1 + 3 };
        items.push(lp_count.to_string().into_bytes());
    }
    packed::encode_listpack(items.iter().map(Vec::as_slice))
}

fn write_stream<S: Sink>(w: &mut Enc<S>, st: &Stream) -> io::Result<()> {
    // The nodes as they are in memory, without the entries marked deleted.
    w.len(st.nodes.len() as u64)?;
    for (i, node) in st.nodes.iter().enumerate() {
        let entries: Vec<(StreamId, &[Vec<u8>])> = st.node_entries(i).collect();
        w.string(&stream_id_bytes(node.master))?;
        w.string(&stream_node(node.master, &node.fields, &entries))?;
    }
    w.len(st.len() as u64)?;
    w.len(st.last_id.ms)?;
    w.len(st.last_id.seq)?;
    let first = st.first_or_zero();
    w.len(first.ms)?;
    w.len(first.seq)?;
    w.len(st.max_deleted.ms)?;
    w.len(st.max_deleted.seq)?;
    w.len(st.entries_added)?;
    w.len(st.groups.len() as u64)?;
    for (name, g) in &st.groups {
        w.string(name)?;
        w.len(g.last_id.ms)?;
        w.len(g.last_id.seq)?;
        // -1 (unknown) as the reference server writes it: cast to unsigned.
        w.len(g.entries_read.unwrap_or(u64::MAX))?;
        w.len(g.pending.len() as u64)?;
        for (id, p) in &g.pending {
            w.bytes(&stream_id_bytes(*id))?;
            w.bytes(&(p.delivered_ms as i64).to_le_bytes())?;
            w.len(p.deliveries)?;
        }
        w.len(g.consumers.len() as u64)?;
        for (name, c) in &g.consumers {
            w.string(name)?;
            w.bytes(&(c.seen_ms as i64).to_le_bytes())?;
            w.bytes(&c.active_ms.map_or(-1, |t| t as i64).to_le_bytes())?;
            w.len(c.pending.len() as u64)?;
            for id in &c.pending {
                w.bytes(&stream_id_bytes(*id))?;
            }
        }
    }
    Ok(())
}

/// A score as text in a listpack, as the reference server writes it
/// (whole numbers as integers; strtod reads back the rest exactly).
fn listpack_score(score: f64) -> Vec<u8> {
    if score.is_infinite() {
        return if score > 0.0 {
            b"inf".to_vec()
        } else {
            b"-inf".to_vec()
        };
    }
    if score.fract() == 0.0 && score.abs() < (1u64 << 53) as f64 {
        return (score as i64).to_string().into_bytes();
    }
    format!("{score:e}").into_bytes()
}

/// A `DUMP` payload: the value's RDB type and encoding, then the RDB
/// version (2 bytes) and a CRC64 of everything before it (8 bytes), both
/// little-endian.
pub fn dump(value: &Value) -> Vec<u8> {
    let mut w = Enc { out: Vec::new() };
    // Writing to a Vec can't fail.
    let _ = w.byte(value_type(value));
    let _ = write_value(&mut w, value);
    let version = if value.has_field_ttls() {
        FIELD_TTL_VERSION
    } else {
        WRITE_VERSION
    };
    let _ = w.bytes(&(version as u16).to_le_bytes());
    let crc = crc64::update(0, &w.out);
    w.out.extend_from_slice(&crc.to_le_bytes());
    w.out
}
