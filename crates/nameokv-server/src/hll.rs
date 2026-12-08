//! HyperLogLog, stored in a string in the reference server's format so
//! values can be copied between servers (`GET`/`SET`, `DUMP`/`RESTORE`).
//!
//! Layout: a 16-byte header (`HYLL`, encoding byte, 3 unused bytes, the
//! cached cardinality as 8 little-endian bytes whose top bit marks it
//! stale), then the 16384 six-bit registers, either dense (packed,
//! least-significant bit first) or sparse (run-length opcodes):
//!
//! - `00xxxxxx`: 1-64 zero registers
//! - `01xxxxxx yyyyyyyy`: 1-16384 zero registers
//! - `1vvvvvxx`: 1-4 registers of value 1-32
//!
//! A register holds the longest run of trailing zeros (plus one) seen among
//! the hashes routed to it; the cardinality comes from Ertl's improved
//! estimator over the register histogram.

pub const REGISTERS: usize = 1 << P;
const P: u32 = 14;
/// Hash bits left after the register index.
const Q: u32 = 64 - P;
const HEADER: usize = 16;
const DENSE_LEN: usize = HEADER + REGISTERS * 6 / 8;
const SPARSE: u8 = 1;
const DENSE: u8 = 0;
/// Largest value a sparse VAL opcode can hold.
const SPARSE_MAX_VALUE: u8 = 32;
/// Largest sparse value (header included) before switching to dense.
pub const SPARSE_MAX_BYTES: usize = 3000;

pub const NOT_HLL: &str = "WRONGTYPE Key is not a valid HyperLogLog string value.";
pub const CORRUPT: &str = "INVALIDOBJ Corrupted HLL object detected";

/// MurmurHash64A (Austin Appleby, public domain), as the format requires.
pub fn murmur64a(data: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h = seed ^ (data.len() as u64).wrapping_mul(M);
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut k = u64::from_le_bytes(chunk.try_into().expect("8 bytes"));
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    let tail = chunks.remainder();
    if !tail.is_empty() {
        for (i, b) in tail.iter().enumerate() {
            h ^= (*b as u64) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// The register an element goes to, and the value it offers.
fn position(element: &[u8]) -> (usize, u8) {
    let hash = murmur64a(element, 0xadc8_3b19);
    let index = (hash & (REGISTERS as u64 - 1)) as usize;
    // A sentinel bit caps the run so the value stays within Q + 1.
    let rest = (hash >> P) | (1 << Q);
    (index, rest.trailing_zeros() as u8 + 1)
}

/// A fresh, empty HyperLogLog (sparse, cache stale).
pub fn new() -> Vec<u8> {
    let mut v = header(SPARSE);
    push_zeros(&mut v, REGISTERS);
    v
}

fn header(encoding: u8) -> Vec<u8> {
    let mut v = Vec::with_capacity(HEADER + 2);
    v.extend_from_slice(b"HYLL");
    v.extend_from_slice(&[encoding, 0, 0, 0]);
    v.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0x80]);
    v
}

/// Whether `v` has the shape of a HyperLogLog (its sparse body is only
/// checked when read).
pub fn is_valid(v: &[u8]) -> bool {
    v.len() >= HEADER
        && &v[..4] == b"HYLL"
        && match v[4] {
            SPARSE => true,
            DENSE => v.len() == DENSE_LEN,
            _ => false,
        }
}

fn invalidate_cache(v: &mut [u8]) {
    v[15] |= 0x80;
}

fn cached(v: &[u8]) -> Option<u64> {
    (v[15] & 0x80 == 0).then(|| u64::from_le_bytes(v[8..16].try_into().expect("8 bytes")))
}

fn set_cache(v: &mut [u8], card: u64) {
    v[8..16].copy_from_slice(&card.to_le_bytes());
}

// ---- dense ------------------------------------------------------------------

fn dense_get(regs: &[u8], i: usize) -> u8 {
    let bit = i * 6;
    let (byte, shift) = (bit / 8, bit % 8);
    let lo = regs[byte] as u16 >> shift;
    let hi = regs.get(byte + 1).map_or(0, |b| (*b as u16) << (8 - shift));
    ((lo | hi) & 63) as u8
}

fn dense_set(regs: &mut [u8], i: usize, value: u8) {
    let bit = i * 6;
    let (byte, shift) = (bit / 8, bit % 8);
    let wide = (value as u16) << shift;
    let mask = 63u16 << shift;
    regs[byte] = (regs[byte] & !(mask as u8)) | wide as u8;
    if shift > 2 {
        let next = &mut regs[byte + 1];
        *next = (*next & !((mask >> 8) as u8)) | (wide >> 8) as u8;
    }
}

// ---- sparse -----------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum Op {
    /// A run of zero registers (encoded as ZERO or XZERO by length).
    Zeros(usize),
    /// `len` (1-4) registers holding `value` (1-32).
    Val { value: u8, len: usize },
}

impl Op {
    fn len(self) -> usize {
        match self {
            Op::Zeros(n) | Op::Val { len: n, .. } => n,
        }
    }

    fn encoded_len(self) -> usize {
        match self {
            Op::Zeros(n) if n > 64 => 2,
            _ => 1,
        }
    }

    fn encode(self, out: &mut Vec<u8>) {
        match self {
            Op::Zeros(n) if n > 64 => {
                let n = n - 1;
                out.push(0x40 | (n >> 8) as u8);
                out.push(n as u8);
            }
            Op::Zeros(n) => out.push((n - 1) as u8),
            Op::Val { value, len } => out.push(0x80 | ((value - 1) << 2) | (len - 1) as u8),
        }
    }
}

/// Appends zero runs covering `n` registers.
fn push_zeros(out: &mut Vec<u8>, mut n: usize) {
    while n > 0 {
        let run = n.min(REGISTERS);
        Op::Zeros(run).encode(out);
        n -= run;
    }
}

fn decode(body: &[u8]) -> Result<Vec<Op>, &'static str> {
    let mut ops = Vec::new();
    let mut covered = 0usize;
    let mut i = 0;
    while i < body.len() {
        let b = body[i];
        let op = if b & 0x80 != 0 {
            Op::Val {
                value: ((b >> 2) & 0x1f) + 1,
                len: (b & 3) as usize + 1,
            }
        } else if b & 0x40 != 0 {
            let lo = *body.get(i + 1).ok_or(CORRUPT)?;
            i += 1;
            Op::Zeros((((b & 0x3f) as usize) << 8 | lo as usize) + 1)
        } else {
            Op::Zeros((b & 0x3f) as usize + 1)
        };
        i += 1;
        covered += op.len();
        ops.push(op);
    }
    if covered != REGISTERS {
        return Err(CORRUPT);
    }
    Ok(ops)
}

fn encode(ops: &[Op]) -> Vec<u8> {
    let mut out = Vec::with_capacity(ops.iter().map(|o| o.encoded_len()).sum());
    for op in ops {
        op.encode(&mut out);
    }
    out
}

fn zeros_then(n: usize, seq: &mut Vec<Op>) {
    if n > 0 {
        seq.push(Op::Zeros(n));
    }
}

/// The opcode starting at `body[at]` and its encoded length.
fn op_at(body: &[u8], at: usize) -> Option<(Op, usize)> {
    let b = *body.get(at)?;
    Some(if b & 0x80 != 0 {
        let op = Op::Val {
            value: ((b >> 2) & 0x1f) + 1,
            len: (b & 3) as usize + 1,
        };
        (op, 1)
    } else if b & 0x40 != 0 {
        let lo = *body.get(at + 1)?;
        (Op::Zeros((((b & 0x3f) as usize) << 8 | lo as usize) + 1), 2)
    } else {
        (Op::Zeros((b & 0x3f) as usize + 1), 1)
    })
}

/// Merges neighbouring VAL opcodes with the same value (up to 4 registers
/// each), looking at a few opcodes from byte `from` on: an update only
/// changes the sequence locally.
fn merge_values(body: &mut Vec<u8>, mut at: usize) {
    for _ in 0..5 {
        let Some((op, len)) = op_at(body, at) else {
            return;
        };
        if let (Op::Val { value, len: l1 }, Some((Op::Val { value: v2, len: l2 }, _))) =
            (op, op_at(body, at + 1))
        {
            if value == v2 && l1 + l2 <= 4 {
                let mut merged = Vec::with_capacity(1);
                Op::Val {
                    value,
                    len: l1 + l2,
                }
                .encode(&mut merged);
                body.splice(at..at + 2, merged);
                continue;
            }
        }
        at += len;
    }
}

// ---- the value as a whole ----------------------------------------------------

/// Every register's value.
fn registers(v: &[u8]) -> Result<Vec<u8>, &'static str> {
    let body = &v[HEADER..];
    if v[4] == DENSE {
        return Ok((0..REGISTERS).map(|i| dense_get(body, i)).collect());
    }
    let mut regs = Vec::with_capacity(REGISTERS);
    for op in decode(body)? {
        match op {
            Op::Zeros(n) => regs.resize(regs.len() + n, 0),
            Op::Val { value, len } => regs.resize(regs.len() + len, value),
        }
    }
    Ok(regs)
}

fn to_dense(v: &mut Vec<u8>) -> Result<(), &'static str> {
    let regs = registers(v)?;
    let mut body = vec![0u8; DENSE_LEN - HEADER];
    for (i, r) in regs.into_iter().enumerate() {
        if r > 0 {
            dense_set(&mut body, i, r);
        }
    }
    v.truncate(HEADER);
    v[4] = DENSE;
    v.extend_from_slice(&body);
    Ok(())
}

/// Raises register `index` to `value` if it is lower. Returns whether it
/// changed. A sparse value that can't stay sparse is converted to dense.
fn raise(v: &mut Vec<u8>, index: usize, value: u8) -> Result<bool, &'static str> {
    if v[4] == DENSE {
        let regs = &mut v[HEADER..];
        if dense_get(regs, index) >= value {
            return Ok(false);
        }
        dense_set(regs, index, value);
        return Ok(true);
    }
    // Find the opcode covering `index` (and the one before it, where the
    // merge pass starts).
    let (mut at, mut prev, mut first) = (HEADER, None, 0usize);
    let (op, op_len) = loop {
        let (op, len) = op_at(v, at).ok_or(CORRUPT)?;
        if first + op.len() > index {
            break (op, len);
        }
        first += op.len();
        prev = Some(at);
        at += len;
    };
    if let Op::Val { value: old, .. } = op {
        if old >= value {
            return Ok(false);
        }
    }
    if value > SPARSE_MAX_VALUE {
        to_dense(v)?;
        return raise(v, index, value);
    }
    let before = index - first;
    let after = op.len() - before - 1;
    let new = Op::Val { value, len: 1 };
    let mut seq = Vec::with_capacity(3);
    match op {
        Op::Val { len: 1, .. } => seq.push(new),
        Op::Zeros(_) => {
            zeros_then(before, &mut seq);
            seq.push(new);
            zeros_then(after, &mut seq);
        }
        Op::Val { value: old, .. } => {
            if before > 0 {
                seq.push(Op::Val {
                    value: old,
                    len: before,
                });
            }
            seq.push(new);
            if after > 0 {
                seq.push(Op::Val {
                    value: old,
                    len: after,
                });
            }
        }
    }
    let bytes = encode(&seq);
    if bytes.len() > op_len && v.len() - op_len + bytes.len() > SPARSE_MAX_BYTES {
        to_dense(v)?;
        return raise(v, index, value);
    }
    v.splice(at..at + op_len, bytes);
    merge_values(v, prev.unwrap_or(at));
    Ok(true)
}

/// Adds elements. Returns whether any register changed.
pub fn add(v: &mut Vec<u8>, elements: &[Vec<u8>]) -> Result<bool, &'static str> {
    let mut changed = false;
    for e in elements {
        let (index, value) = position(e);
        changed |= raise(v, index, value)?;
    }
    if changed {
        invalidate_cache(v);
    }
    Ok(changed)
}

/// Raises every register of `acc` to at least the value in `v`.
pub fn merge_into(acc: &mut [u8], v: &[u8]) -> Result<(), &'static str> {
    for (a, r) in acc.iter_mut().zip(registers(v)?) {
        *a = (*a).max(r);
    }
    Ok(())
}

/// Writes `regs` into `v` (each register raised to at least that value),
/// keeping the sparse form while it fits.
pub fn store_registers(v: &mut Vec<u8>, regs: &[u8], dense: bool) -> Result<(), &'static str> {
    if dense && v[4] == SPARSE {
        to_dense(v)?;
    }
    for (i, r) in regs.iter().enumerate() {
        if *r > 0 {
            raise(v, i, *r)?;
        }
    }
    invalidate_cache(v);
    Ok(())
}

pub fn is_dense(v: &[u8]) -> bool {
    v[4] == DENSE
}

/// The cardinality estimate, from the cache if fresh; refreshes the cache.
pub fn count(v: &mut [u8]) -> Result<u64, &'static str> {
    if let Some(card) = cached(v) {
        return Ok(card);
    }
    let card = estimate(&registers(v)?);
    set_cache(v, card);
    Ok(card)
}

/// Ertl's improved raw estimator ("New cardinality estimation algorithms
/// for HyperLogLog sketches", 2017) over the register histogram.
pub fn estimate(regs: &[u8]) -> u64 {
    let mut hist = [0u32; 64];
    for r in regs {
        hist[*r as usize] += 1;
    }
    let m = REGISTERS as f64;
    let q = Q as usize;
    let mut z = m * tau((m - hist[q + 1] as f64) / m);
    for j in (1..=q).rev() {
        z += hist[j] as f64;
        z *= 0.5;
    }
    z += m * sigma(hist[0] as f64 / m);
    let alpha_inf = 0.5 / std::f64::consts::LN_2;
    (alpha_inf * m * m / z).round() as u64
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut y = 1.0;
    let mut z = x;
    loop {
        x *= x;
        let prev = z;
        z += x * y;
        y += y;
        if prev == z {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut y = 1.0;
    let mut z = 1.0 - x;
    loop {
        x = x.sqrt();
        let prev = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if prev == z {
            return z / 3.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_round_trip_and_promotion() {
        let mut v = new();
        assert_eq!(v.len(), HEADER + 2);
        let elems: Vec<Vec<u8>> = (0..5000).map(|i| format!("e{i}").into_bytes()).collect();
        assert!(add(&mut v, &elems[..10]).unwrap());
        assert!(!is_dense(&v));
        assert!(!add(&mut v, &elems[..10]).unwrap());
        assert_eq!(count(&mut v).unwrap(), 10);
        add(&mut v, &elems).unwrap();
        assert!(is_dense(&v));
        let n = count(&mut v).unwrap() as f64;
        assert!((n - 5000.0).abs() / 5000.0 < 0.02, "{n}");
    }

    #[test]
    fn dense_registers_pack_six_bits() {
        let mut body = vec![0u8; DENSE_LEN - HEADER];
        for i in 0..REGISTERS {
            dense_set(&mut body, i, (i % 64) as u8);
        }
        for i in 0..REGISTERS {
            assert_eq!(dense_get(&body, i), (i % 64) as u8);
        }
    }
}
