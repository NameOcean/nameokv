use std::io::{self, Write};
use std::time::Instant;

use super::*;
use crate::clock::{instant_to_unix_ms, unix_now};
use crate::db::{Entry, Keyspace, Value};

/// Wraps a writer and keeps a running CRC64 of everything written.
struct Crc<W> {
    inner: W,
    crc: u64,
}

impl<W: Write> Crc<W> {
    fn bytes(&mut self, b: &[u8]) -> io::Result<()> {
        self.crc = crc64::update(self.crc, b);
        self.inner.write_all(b)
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
            self.byte(0x80)?;
            self.bytes(&(n as u32).to_be_bytes())
        } else {
            self.byte(0x81)?;
            self.bytes(&n.to_be_bytes())
        }
    }

    fn string(&mut self, s: &[u8]) -> io::Result<()> {
        // Small canonical integers get the compact integer encoding.
        if let Some(n) = canonical_int(s) {
            if let Ok(v) = i8::try_from(n) {
                return self.bytes(&[0xC0, v as u8]);
            }
            if let Ok(v) = i16::try_from(n) {
                self.byte(0xC1)?;
                return self.bytes(&v.to_le_bytes());
            }
            if let Ok(v) = i32::try_from(n) {
                self.byte(0xC2)?;
                return self.bytes(&v.to_le_bytes());
            }
        }
        self.len(s.len() as u64)?;
        self.bytes(s)
    }
}

/// `s` as an integer, only if formatting it back gives exactly `s`.
fn canonical_int(s: &[u8]) -> Option<i64> {
    if s.is_empty() || s.len() > 11 {
        return None;
    }
    let n: i64 = std::str::from_utf8(s).ok()?.parse().ok()?;
    (n.to_string().as_bytes() == s).then_some(n)
}

/// Serializes every non-empty database of `ks` as an RDB file.
pub fn write<W: Write>(ks: &Keyspace, out: W) -> io::Result<()> {
    let mut w = Crc { inner: out, crc: 0 };
    w.bytes(format!("REDIS{WRITE_VERSION:04}").as_bytes())?;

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

    let now = Instant::now();
    for (index, store) in ks.iter() {
        let live: Vec<_> = store
            .entries()
            .filter(|(_, e)| e.expires_at().is_none_or(|at| at > now))
            .collect();
        if live.is_empty() {
            continue;
        }
        let expiring = live
            .iter()
            .filter(|(_, e)| e.expires_at().is_some())
            .count();
        w.byte(OP_SELECTDB)?;
        w.len(index as u64)?;
        w.byte(OP_RESIZEDB)?;
        w.len(live.len() as u64)?;
        w.len(expiring as u64)?;
        write_entries(&mut w, live)?;
    }

    w.byte(OP_EOF)?;
    let crc = w.crc;
    w.inner.write_all(&crc.to_le_bytes())
}

fn write_entries<W: Write>(w: &mut Crc<W>, live: Vec<(&[u8], &Entry)>) -> io::Result<()> {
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
        Value::Hash(h) if h.is_packed() => TYPE_HASH_LISTPACK,
        Value::Hash(_) => TYPE_HASH,
        Value::ZSet(z) if z.is_packed() => TYPE_ZSET_LISTPACK,
        Value::ZSet(_) => TYPE_ZSET_2,
    }
}

fn write_value<W: Write>(w: &mut Crc<W>, value: &Value) -> io::Result<()> {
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
    let mut w = Crc {
        inner: Vec::new(),
        crc: 0,
    };
    // Writing to a Vec can't fail.
    let _ = w.byte(value_type(value));
    let _ = write_value(&mut w, value);
    let _ = w.bytes(&(WRITE_VERSION as u16).to_le_bytes());
    let crc = w.crc;
    w.inner.extend_from_slice(&crc.to_le_bytes());
    w.inner
}
