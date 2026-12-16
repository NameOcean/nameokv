//! Bit operations on strings: `SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`,
//! `BITOP`, `BITFIELD` and `BITFIELD_RO`. Bit 0 is the most significant bit
//! of the first byte; bits past the end of the string read as 0.

use nameokv_protocol::Frame;

use super::{
    Args, delete, lookup, lookup_or_create, not_integer, note_if_missing, parse_i64, replace,
    syntax_error,
};
use crate::db::{Entry, Keys, Value};
use crate::notify::{self, STRING};

/// Highest bit offset: strings stop at 512 MB.
const MAX_BIT_OFFSET: i64 = (1 << 32) - 1;

fn bad_offset() -> Frame {
    Frame::error("ERR bit offset is not an integer or out of range")
}

fn new_str() -> Value {
    Value::Str(Default::default())
}

/// A bit offset, or with `#` (`BITFIELD` only) an index in units of `bits`.
fn parse_offset(raw: &[u8], hash_bits: Option<u32>) -> Result<u64, Frame> {
    let (index, digits) = match (hash_bits, raw.split_first()) {
        (Some(bits), Some((b'#', rest))) => (Some(bits), rest),
        _ => (None, raw),
    };
    let n = parse_i64(digits).ok_or_else(bad_offset)?;
    let n = match index {
        Some(bits) => n.checked_mul(bits as i64).ok_or_else(bad_offset)?,
        None => n,
    };
    if !(0..=MAX_BIT_OFFSET).contains(&n) {
        return Err(bad_offset());
    }
    Ok(n as u64)
}

fn get_bit(bytes: &[u8], bit: u64) -> u8 {
    let byte = (bit >> 3) as usize;
    bytes.get(byte).map_or(0, |b| (b >> (7 - (bit & 7))) & 1)
}

fn set_bit(bytes: &mut [u8], bit: u64, on: bool) {
    let byte = (bit >> 3) as usize;
    let mask = 1 << (7 - (bit & 7));
    if on {
        bytes[byte] |= mask;
    } else {
        bytes[byte] &= !mask;
    }
}

/// The string at `key` for reading: `None` if missing.
fn read<'a>(s: &'a mut dyn Keys, key: &[u8]) -> Result<Option<&'a mut Vec<u8>>, Frame> {
    lookup(s, key, Value::as_vec_mut)
}

/// `SETBIT key offset value`
pub(super) fn setbit(s: &mut dyn Keys, a: &Args) -> Frame {
    let bit = tri!(parse_offset(&a[2], None));
    let on = match a[3].as_slice() {
        b"0" => false,
        b"1" => true,
        _ => return Frame::error("ERR bit is not an integer or out of range"),
    };
    let bytes = tri!(lookup_or_create(s, &a[1], Value::as_vec_mut, new_str));
    let need = (bit >> 3) as usize + 1;
    let grows = bytes.len() < need;
    if grows {
        bytes.resize(need, 0);
    }
    let old = get_bit(bytes, bit);
    set_bit(bytes, bit, on);
    if grows || old != on as u8 {
        notify::event(STRING, "setbit", &a[1]);
    }
    Frame::Integer(old as i64)
}

/// `GETBIT key offset`
pub(super) fn getbit(s: &mut dyn Keys, a: &Args) -> Frame {
    let bit = tri!(parse_offset(&a[2], None));
    let bytes = tri!(read(s, &a[1]));
    Frame::Integer(bytes.map_or(0, |b| get_bit(b, bit)) as i64)
}

/// Turns `start`/`end` (negative counts from the end) into an inclusive
/// range of units within `total`, or `None` if it is empty.
fn clamp_range(start: i64, end: i64, total: i64) -> Option<(i64, i64)> {
    let fix = |n: i64| if n < 0 { (total + n).max(0) } else { n };
    let (start, end) = (fix(start), fix(end).min(total - 1));
    (total > 0 && start <= end).then_some((start, end))
}

/// Parses the optional `start end [BYTE|BIT]` of `BITCOUNT`/`BITPOS`,
/// returning the range and whether it counts bits.
fn parse_unit(raw: Option<&Vec<u8>>) -> Result<bool, Frame> {
    match raw.map(|u| u.to_ascii_uppercase()) {
        None => Ok(false),
        Some(u) if u == b"BYTE" => Ok(false),
        Some(u) if u == b"BIT" => Ok(true),
        Some(_) => Err(syntax_error()),
    }
}

/// The inclusive bit range `start..=end` of the request, as bit offsets.
fn bit_range(len: usize, start: i64, end: i64, bits: bool) -> Option<(u64, u64)> {
    let total = if bits { len as i64 * 8 } else { len as i64 };
    let (s, e) = clamp_range(start, end, total)?;
    Some(if bits {
        (s as u64, e as u64)
    } else {
        (s as u64 * 8, e as u64 * 8 + 7)
    })
}

fn count_bits(bytes: &[u8], from: u64, to: u64) -> u64 {
    let (first, last) = ((from >> 3) as usize, (to >> 3) as usize);
    if first == last {
        return (from..=to).map(|b| get_bit(bytes, b) as u64).sum();
    }
    let head: u64 = (from..(first as u64 + 1) * 8)
        .map(|b| get_bit(bytes, b) as u64)
        .sum();
    let tail: u64 = (last as u64 * 8..=to)
        .map(|b| get_bit(bytes, b) as u64)
        .sum();
    let middle: u64 = bytes[first + 1..last]
        .iter()
        .map(|b| b.count_ones() as u64)
        .sum();
    head + middle + tail
}

/// `BITCOUNT key [start end [BYTE|BIT]]`
pub(super) fn bitcount(s: &mut dyn Keys, a: &Args) -> Frame {
    let range = match a.len() {
        2 => None,
        4 | 5 => {
            let (Some(start), Some(end)) = (parse_i64(&a[2]), parse_i64(&a[3])) else {
                return not_integer();
            };
            Some((start, end, tri!(parse_unit(a.get(4)))))
        }
        _ => return syntax_error(),
    };
    let Some(bytes) = tri!(read(s, &a[1])) else {
        return Frame::Integer(0);
    };
    let (start, end, bits) = range.unwrap_or((0, -1, false));
    let n = bit_range(bytes.len(), start, end, bits).map_or(0, |(f, t)| count_bits(bytes, f, t));
    Frame::Integer(n as i64)
}

/// `BITPOS key bit [start [end [BYTE|BIT]]]`
pub(super) fn bitpos(s: &mut dyn Keys, a: &Args) -> Frame {
    let want = match a[2].as_slice() {
        b"0" => 0u8,
        b"1" => 1,
        _ => return Frame::error("ERR The bit argument must be 1 or 0."),
    };
    if a.len() > 6 {
        return syntax_error();
    }
    let start = match a.get(3) {
        None => 0,
        Some(raw) => tri!(parse_i64(raw).ok_or_else(not_integer)),
    };
    let end_given = a.len() >= 5;
    let end = match a.get(4) {
        None => -1,
        Some(raw) => tri!(parse_i64(raw).ok_or_else(not_integer)),
    };
    let bits = tri!(parse_unit(a.get(5)));
    let Some(bytes) = tri!(read(s, &a[1])) else {
        // A missing key is all zeros.
        return Frame::Integer(if want == 1 { -1 } else { 0 });
    };
    let Some((from, to)) = bit_range(bytes.len(), start, end, bits) else {
        return Frame::Integer(-1);
    };
    let skip = if want == 1 { 0x00 } else { 0xff };
    let mut bit = from;
    while bit <= to {
        if bit & 7 == 0 && bit + 7 <= to && bytes[(bit >> 3) as usize] == skip {
            bit += 8;
            continue;
        }
        if get_bit(bytes, bit) == want {
            return Frame::Integer(bit as i64);
        }
        bit += 1;
    }
    // Looking for a 0 with no explicit end: the string continues with
    // zeros past its end.
    if want == 0 && !end_given {
        return Frame::Integer(bytes.len() as i64 * 8);
    }
    Frame::Integer(-1)
}

/// `BITOP AND|OR|XOR|NOT|DIFF|DIFF1|ANDOR|ONE destkey key [key ...]`
pub(super) fn bitop(s: &mut dyn Keys, a: &Args) -> Frame {
    let op = a[1].to_ascii_uppercase();
    let sources = &a[3..];
    match op.as_slice() {
        b"AND" | b"OR" | b"XOR" | b"ONE" => {}
        b"NOT" if sources.len() != 1 => {
            return Frame::error("ERR BITOP NOT must be called with a single source key.");
        }
        b"NOT" => {}
        b"DIFF" | b"DIFF1" | b"ANDOR" if sources.len() < 2 => {
            return Frame::error(format!(
                "ERR BITOP {} must be called with at least two source keys.",
                String::from_utf8_lossy(&op)
            ));
        }
        b"DIFF" | b"DIFF1" | b"ANDOR" => {}
        _ => return syntax_error(),
    }
    let mut inputs: Vec<Vec<u8>> = Vec::with_capacity(sources.len());
    for key in sources {
        inputs.push(tri!(read(s, key)).cloned().unwrap_or_default());
        note_if_missing(s, key);
    }
    let len = inputs.iter().map(Vec::len).max().unwrap_or(0);
    let byte = |i: usize, k: usize| inputs[k].get(i).copied().unwrap_or(0);
    let others_or = |i: usize| (1..inputs.len()).fold(0u8, |acc, k| acc | byte(i, k));
    let result: Vec<u8> = (0..len)
        .map(|i| match op.as_slice() {
            b"AND" => (1..inputs.len()).fold(byte(i, 0), |acc, k| acc & byte(i, k)),
            b"OR" => others_or(i) | byte(i, 0),
            b"XOR" => (1..inputs.len()).fold(byte(i, 0), |acc, k| acc ^ byte(i, k)),
            b"NOT" => !byte(i, 0),
            b"DIFF" => byte(i, 0) & !others_or(i),
            b"DIFF1" => !byte(i, 0) & others_or(i),
            b"ANDOR" => byte(i, 0) & others_or(i),
            _ => {
                // ONE: bits set in exactly one source.
                let (mut once, mut more) = (0u8, 0u8);
                for k in 0..inputs.len() {
                    more |= once & byte(i, k);
                    once |= byte(i, k);
                }
                once & !more
            }
        })
        .collect();
    if result.is_empty() {
        delete(s, &a[2]);
    } else {
        let entry = Entry::new(Value::Str(result.into()));
        replace(s, &a[2], entry, STRING, "set");
    }
    Frame::Integer(len as i64)
}

// ---- BITFIELD ---------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Overflow {
    Wrap,
    Sat,
    Fail,
}

#[derive(Clone, Copy)]
struct Field {
    signed: bool,
    bits: u32,
    offset: u64,
}

enum Op {
    Get(Field),
    Set(Field, i64, Overflow),
    Incr(Field, i64, Overflow),
}

fn parse_type(raw: &[u8]) -> Result<(bool, u32), Frame> {
    let bad = || {
        Frame::error(
            "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not \
             supported but i64 is.",
        )
    };
    let (signed, digits) = match raw.split_first() {
        Some((b'i', rest)) => (true, rest),
        Some((b'u', rest)) => (false, rest),
        _ => return Err(bad()),
    };
    let bits = parse_i64(digits).ok_or_else(bad)?;
    let max = if signed { 64 } else { 63 };
    if !(1..=max).contains(&bits) {
        return Err(bad());
    }
    Ok((signed, bits as u32))
}

fn read_field(bytes: &[u8], f: Field) -> u64 {
    (0..f.bits as u64).fold(0u64, |acc, i| {
        (acc << 1) | get_bit(bytes, f.offset + i) as u64
    })
}

fn write_field(bytes: &mut [u8], f: Field, value: u64) {
    for i in 0..f.bits as u64 {
        let on = (value >> (f.bits as u64 - 1 - i)) & 1 == 1;
        set_bit(bytes, f.offset + i, on);
    }
}

fn sign_extend(raw: u64, bits: u32) -> i64 {
    let shift = 64 - bits;
    ((raw << shift) as i64) >> shift
}

/// `value + incr` for an unsigned field: `(overflowed, result)`. As
/// upstream, a `value` above the field's maximum (e.g. a negative `SET`
/// value) counts as an overflow.
fn add_unsigned(value: u64, incr: i64, bits: u32, ow: Overflow) -> (bool, u64) {
    let max = (1u64 << bits) - 1;
    let wrapped = value.wrapping_add(incr as u64) & max;
    let sum = value as i128 + incr as i128;
    if value > max || sum > max as i128 {
        (true, if ow == Overflow::Sat { max } else { wrapped })
    } else if sum < 0 {
        (true, if ow == Overflow::Sat { 0 } else { wrapped })
    } else {
        (false, sum as u64)
    }
}

/// `value + incr` for a signed field: `(overflowed, result)`.
fn add_signed(value: i64, incr: i64, bits: u32, ow: Overflow) -> (bool, i64) {
    let max = (1i128 << (bits - 1)) - 1;
    let min = -max - 1;
    let sum = value as i128 + incr as i128;
    let mask = if bits == 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    };
    let wrapped = sign_extend((value as u64).wrapping_add(incr as u64) & mask, bits);
    if sum > max {
        (
            true,
            if ow == Overflow::Sat {
                max as i64
            } else {
                wrapped
            },
        )
    } else if sum < min {
        (
            true,
            if ow == Overflow::Sat {
                min as i64
            } else {
                wrapped
            },
        )
    } else {
        (false, sum as i64)
    }
}

/// `BITFIELD key [GET type offset] [SET type offset value]
/// [INCRBY type offset increment] [OVERFLOW WRAP|SAT|FAIL] ...` and
/// `BITFIELD_RO key [GET type offset] ...`.
pub(super) fn bitfield(s: &mut dyn Keys, a: &Args, read_only: bool) -> Frame {
    let mut ops = Vec::new();
    let mut ow = Overflow::Wrap;
    let mut i = 2;
    while i < a.len() {
        let sub = a[i].to_ascii_uppercase();
        let left = a.len() - i - 1;
        match sub.as_slice() {
            b"OVERFLOW" if left >= 1 => {
                ow = match a[i + 1].to_ascii_uppercase().as_slice() {
                    b"WRAP" => Overflow::Wrap,
                    b"SAT" => Overflow::Sat,
                    b"FAIL" => Overflow::Fail,
                    _ => return Frame::error("ERR Invalid OVERFLOW type specified"),
                };
                i += 2;
                continue;
            }
            b"GET" if left >= 2 => {}
            b"SET" | b"INCRBY" if left >= 3 => {}
            _ => return syntax_error(),
        }
        let (signed, bits) = tri!(parse_type(&a[i + 1]));
        let offset = tri!(parse_offset(&a[i + 2], Some(bits)));
        let field = Field {
            signed,
            bits,
            offset,
        };
        if sub == b"GET" {
            ops.push(Op::Get(field));
            i += 3;
            continue;
        }
        let Some(value) = parse_i64(&a[i + 3]) else {
            return not_integer();
        };
        ops.push(if sub == b"SET" {
            Op::Set(field, value, ow)
        } else {
            Op::Incr(field, value, ow)
        });
        i += 4;
    }
    let highest_write = ops
        .iter()
        .filter_map(|op| match op {
            Op::Get(_) => None,
            Op::Set(f, ..) | Op::Incr(f, ..) => Some(f.offset + f.bits as u64 - 1),
        })
        .max();
    if read_only && highest_write.is_some() {
        return Frame::error("ERR BITFIELD_RO only supports the GET subcommand");
    }
    let mut changed = false;
    let mut empty = Vec::new();
    let bytes: &mut Vec<u8> = match highest_write {
        // Writes create the key and grow it to the furthest field, even if
        // they then fail on overflow (as upstream).
        Some(last) => {
            let bytes = tri!(lookup_or_create(s, &a[1], Value::as_vec_mut, new_str));
            let need = (last >> 3) as usize + 1;
            if bytes.len() < need {
                bytes.resize(need, 0);
                changed = true;
            }
            bytes
        }
        None => match tri!(read(s, &a[1])) {
            Some(bytes) => bytes,
            None => &mut empty,
        },
    };
    let mut out = Vec::with_capacity(ops.len());
    for op in ops {
        let reply = match op {
            Op::Get(f) => {
                let raw = read_field(bytes, f);
                Frame::Integer(if f.signed {
                    sign_extend(raw, f.bits)
                } else {
                    raw as i64
                })
            }
            Op::Set(f, value, ow) | Op::Incr(f, value, ow) => {
                let is_set = matches!(op, Op::Set(..));
                let raw = read_field(bytes, f);
                let (overflow, old, new) = if f.signed {
                    let old = sign_extend(raw, f.bits);
                    let (o, n) = if is_set {
                        add_signed(value, 0, f.bits, ow)
                    } else {
                        add_signed(old, value, f.bits, ow)
                    };
                    (o, old, n as u64)
                } else {
                    let (o, n) = if is_set {
                        add_unsigned(value as u64, 0, f.bits, ow)
                    } else {
                        add_unsigned(raw, value, f.bits, ow)
                    };
                    (o, raw as i64, n)
                };
                if overflow && ow == Overflow::Fail {
                    Frame::Null
                } else {
                    let mask = if f.bits == 64 {
                        u64::MAX
                    } else {
                        (1u64 << f.bits) - 1
                    };
                    write_field(bytes, f, new & mask);
                    changed |= new & mask != raw;
                    // SET replies with the old value, INCRBY with the new.
                    Frame::Integer(if is_set { old } else { new as i64 })
                }
            }
        };
        out.push(reply);
    }
    if changed {
        notify::event(STRING, "setbit", &a[1]);
    }
    Frame::Array(out)
}
