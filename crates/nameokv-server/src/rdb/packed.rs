//! Decoders for the compact encodings the reference server embeds in RDB
//! files as opaque strings: listpack, ziplist and intset.

/// One element of a listpack or ziplist.
#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Bytes(Vec<u8>),
    Int(i64),
}

impl Item {
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            Item::Bytes(b) => b,
            Item::Int(n) => n.to_string().into_bytes(),
        }
    }
}

fn le(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .rev()
        .fold(0u64, |acc, &b| (acc << 8) | b as u64)
}

/// Sign-extends the low `bits` bits of `v`.
fn signed(v: u64, bits: u32) -> i64 {
    let shift = 64 - bits;
    ((v << shift) as i64) >> shift
}

/// Size of a listpack entry's back-length field for an entry of `len`
/// bytes (the reference server's boundaries, `lpEncodeBacklen`).
fn backlen_size(len: usize) -> usize {
    match len {
        0..=127 => 1,
        128..16383 => 2,
        16383..2097151 => 3,
        2097151..268435455 => 4,
        _ => 5,
    }
}

/// `s` as an integer, only if formatting it back gives exactly `s` (the
/// strings the reference server stores as listpack integers).
fn canonical_i64(s: &[u8]) -> Option<i64> {
    if s.is_empty() || s.len() > 20 {
        return None;
    }
    let n: i64 = std::str::from_utf8(s).ok()?.parse().ok()?;
    (n.to_string().as_bytes() == s).then_some(n)
}

/// Encodes items as a listpack, integers in the integer encodings as the
/// reference server writes them.
pub fn encode_listpack<'a>(items: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = vec![0; 6];
    let mut count = 0usize;
    for item in items {
        let start = out.len();
        match canonical_i64(item) {
            Some(n @ 0..=127) => out.push(n as u8),
            Some(n @ -4096..=4095) => {
                let v = (n as u16) & 0x1fff;
                out.extend([0xC0 | (v >> 8) as u8, v as u8]);
            }
            Some(n) => {
                let (tag, width) = if i16::try_from(n).is_ok() {
                    (0xF1, 2)
                } else if (-(1 << 23)..1 << 23).contains(&n) {
                    (0xF2, 3)
                } else if i32::try_from(n).is_ok() {
                    (0xF3, 4)
                } else {
                    (0xF4, 8)
                };
                out.push(tag);
                out.extend_from_slice(&n.to_le_bytes()[..width]);
            }
            None => {
                let len = item.len();
                if len < 64 {
                    out.push(0x80 | len as u8);
                } else if len < 4096 {
                    out.extend([0xE0 | (len >> 8) as u8, len as u8]);
                } else {
                    out.push(0xF0);
                    out.extend_from_slice(&(len as u32).to_le_bytes());
                }
                out.extend_from_slice(item);
            }
        }
        // The back-length: the entry's size, 7 bits per byte, most
        // significant first, every byte but the first marked.
        let l = out.len() - start;
        let n = backlen_size(l);
        for i in (0..n).rev() {
            let bits = ((l >> (7 * i)) & 0x7f) as u8;
            out.push(if i == n - 1 { bits } else { bits | 0x80 });
        }
        count += 1;
    }
    out.push(0xFF);
    let total = out.len() as u32;
    out[..4].copy_from_slice(&total.to_le_bytes());
    out[4..6].copy_from_slice(&(count.min(u16::MAX as usize) as u16).to_le_bytes());
    out
}

/// Decodes a listpack: `<total u32><count u16><entries...><0xFF>`.
#[cfg(test)]
pub fn listpack(buf: &[u8]) -> Option<Vec<Item>> {
    listpack_with(buf, false)
}

/// Lengths whose back-length Redis 8.8 - 8.10 (RDB 14 and 15) wrote one
/// byte shorter than every other version, as `7f ff..`
/// (`lpUpgradeCompactBacklen` in the reference server).
fn is_backlen_boundary(len: usize) -> bool {
    matches!(len, 16383 | 2097151 | 268435455)
}

/// [`listpack`], also accepting the short back-lengths of RDB 14 and 15
/// when `compact_backlen` is set.
pub fn listpack_with(buf: &[u8], compact_backlen: bool) -> Option<Vec<Item>> {
    const COMPACT: [u8; 4] = [0x7f, 0xff, 0xff, 0xff];
    if buf.len() < 7 {
        return None;
    }
    let mut pos = 6;
    let mut items = Vec::new();
    loop {
        let b = *buf.get(pos)?;
        if b == 0xFF {
            return Some(items);
        }
        let (item, header, data) = if b & 0x80 == 0 {
            (Item::Int((b & 0x7f) as i64), 1, 0)
        } else if b & 0xC0 == 0x80 {
            let len = (b & 0x3f) as usize;
            (
                Item::Bytes(buf.get(pos + 1..pos + 1 + len)?.to_vec()),
                1,
                len,
            )
        } else if b & 0xE0 == 0xC0 {
            let v = (((b & 0x1f) as u64) << 8) | *buf.get(pos + 1)? as u64;
            (Item::Int(signed(v, 13)), 2, 0)
        } else if b & 0xF0 == 0xE0 {
            let len = (((b & 0x0f) as usize) << 8) | *buf.get(pos + 1)? as usize;
            (
                Item::Bytes(buf.get(pos + 2..pos + 2 + len)?.to_vec()),
                2,
                len,
            )
        } else {
            match b {
                0xF0 => {
                    let len = le(buf.get(pos + 1..pos + 5)?) as usize;
                    (
                        Item::Bytes(buf.get(pos + 5..pos + 5 + len)?.to_vec()),
                        5,
                        len,
                    )
                }
                0xF1..=0xF4 => {
                    let width = match b {
                        0xF1 => 2,
                        0xF2 => 3,
                        0xF3 => 4,
                        _ => 8,
                    };
                    let v = le(buf.get(pos + 1..pos + 1 + width)?);
                    (Item::Int(signed(v, width as u32 * 8)), 1 + width, 0)
                }
                _ => return None,
            }
        };
        let entry_len = header + data;
        let mut backlen = backlen_size(entry_len);
        if compact_backlen
            && is_backlen_boundary(entry_len)
            && buf
                .get(pos + entry_len..pos + entry_len + backlen - 1)
                .is_some_and(|b| b == &COMPACT[..backlen - 1])
        {
            backlen -= 1;
        }
        pos += entry_len + backlen;
        items.push(item);
    }
}

/// Decodes a ziplist (RDB files from older servers):
/// `<zlbytes u32><zltail u32><zllen u16><entries...><0xFF>`.
pub fn ziplist(buf: &[u8]) -> Option<Vec<Item>> {
    if buf.len() < 11 {
        return None;
    }
    let mut pos = 10;
    let mut items = Vec::new();
    loop {
        // prevlen: 1 byte, or 0xFE followed by 4 bytes.
        match *buf.get(pos)? {
            0xFF => return Some(items),
            0xFE => pos += 5,
            _ => pos += 1,
        }
        let b = *buf.get(pos)?;
        let item = match b >> 6 {
            0 => {
                let len = (b & 0x3f) as usize;
                pos += 1;
                Item::Bytes(take(buf, &mut pos, len)?)
            }
            1 => {
                let len = (((b & 0x3f) as usize) << 8) | *buf.get(pos + 1)? as usize;
                pos += 2;
                Item::Bytes(take(buf, &mut pos, len)?)
            }
            2 => {
                let s = buf.get(pos + 1..pos + 5)?;
                let len = u32::from_be_bytes([s[0], s[1], s[2], s[3]]) as usize;
                pos += 5;
                Item::Bytes(take(buf, &mut pos, len)?)
            }
            _ => {
                pos += 1;
                let (width, bits) = match b {
                    0xC0 => (2, 16),
                    0xD0 => (4, 32),
                    0xE0 => (8, 64),
                    0xF0 => (3, 24),
                    0xFE => (1, 8),
                    0xF1..=0xFD => {
                        items.push(Item::Int((b & 0x0f) as i64 - 1));
                        continue;
                    }
                    _ => return None,
                };
                let v = le(buf.get(pos..pos + width)?);
                pos += width;
                Item::Int(signed(v, bits))
            }
        };
        items.push(item);
    }
}

fn take(buf: &[u8], pos: &mut usize, len: usize) -> Option<Vec<u8>> {
    let out = buf.get(*pos..*pos + len)?.to_vec();
    *pos += len;
    Some(out)
}

/// Decodes an intset: `<encoding u32 (2|4|8)><length u32><ints...>`.
pub fn intset(buf: &[u8]) -> Option<Vec<i64>> {
    let width = le(buf.get(0..4)?) as usize;
    let count = le(buf.get(4..8)?) as usize;
    if !matches!(width, 2 | 4 | 8) {
        return None;
    }
    let body = buf.get(8..8 + width * count)?;
    Some(
        body.chunks_exact(width)
            .map(|c| signed(le(c), width as u32 * 8))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_listpack() {
        // "a", 5, 1000, -1 (13-bit), 70000 (int24)
        let mut lp = vec![0, 0, 0, 0, 5, 0];
        lp.extend([0x81, b'a', 2]);
        lp.extend([0x05, 1]);
        lp.extend([0xC3, 0xE8, 2]);
        lp.extend([0xDF, 0xFF, 2]);
        lp.extend([0xF2, 0x70, 0x11, 0x01, 4]);
        lp.push(0xFF);
        let total = lp.len() as u32;
        lp[..4].copy_from_slice(&total.to_le_bytes());
        assert_eq!(
            listpack(&lp).unwrap(),
            vec![
                Item::Bytes(b"a".to_vec()),
                Item::Int(5),
                Item::Int(1000),
                Item::Int(-1),
                Item::Int(70000),
            ]
        );
    }

    #[test]
    fn decodes_compact_backlen_of_rdb_14_and_15() {
        // A 16378-byte string: a 5-byte header, so the entry is 16383 bytes,
        // whose back-length is `00 ff ff`, or `7f ff` from Redis 8.8 - 8.10.
        let big = vec![b'x'; 16378];
        let lp = encode_listpack([&big[..], b"next"].into_iter());
        let at = 6 + 16383;
        assert_eq!(lp[at..at + 3], [0x00, 0xff, 0xff]);
        let mut compact = lp[..at].to_vec();
        compact.extend([0x7f, 0xff]);
        compact.extend(&lp[at + 3..]);
        let total = compact.len() as u32;
        compact[..4].copy_from_slice(&total.to_le_bytes());

        let want = vec![Item::Bytes(big), Item::Bytes(b"next".to_vec())];
        assert_eq!(listpack_with(&compact, true).unwrap(), want);
        assert_ne!(listpack(&compact), Some(want.clone()));
        // The usual width still reads with the compat flag on.
        assert_eq!(listpack_with(&lp, true).unwrap(), want);
    }

    #[test]
    fn encodes_listpack() {
        let long = vec![b'x'; 5000];
        let items: Vec<&[u8]> = vec![
            b"a",
            b"",
            b"5",
            b"127",
            b"128",
            b"-1",
            b"-4096",
            b"4095",
            b"-4097",
            b"40000",
            b"-40000",
            b"8388607",
            b"8388608",
            b"2147483648",
            b"-9223372036854775808",
            b"007",
            b"1.5",
            &long[..100],
            &long,
        ];
        let lp = encode_listpack(items.iter().copied());
        assert_eq!(
            u32::from_le_bytes(lp[..4].try_into().unwrap()) as usize,
            lp.len()
        );
        assert_eq!(u16::from_le_bytes([lp[4], lp[5]]) as usize, items.len());
        let back: Vec<Vec<u8>> = listpack(&lp)
            .unwrap()
            .into_iter()
            .map(Item::into_bytes)
            .collect();
        assert_eq!(back, items.iter().map(|i| i.to_vec()).collect::<Vec<_>>());
        // Small integers take one byte, as upstream writes them.
        assert_eq!(
            encode_listpack([&b"5"[..]].into_iter()),
            [9, 0, 0, 0, 1, 0, 5, 1, 0xFF]
        );
    }

    #[test]
    fn decodes_ziplist() {
        let mut zl = vec![0; 10];
        zl.extend([0, 0x02, b'h', b'i']); // "hi"
        zl.extend([4, 0xF4]); // immediate 3
        zl.extend([2, 0xFE, 0x80]); // int8 -128
        zl.extend([3, 0xC0, 0x39, 0x30]); // int16 12345
        zl.push(0xFF);
        assert_eq!(
            ziplist(&zl).unwrap(),
            vec![
                Item::Bytes(b"hi".to_vec()),
                Item::Int(3),
                Item::Int(-128),
                Item::Int(12345),
            ]
        );
    }

    #[test]
    fn decodes_intset() {
        let mut is = vec![2, 0, 0, 0, 3, 0, 0, 0];
        is.extend((-2i16).to_le_bytes());
        is.extend(7i16.to_le_bytes());
        is.extend(300i16.to_le_bytes());
        assert_eq!(intset(&is).unwrap(), vec![-2, 7, 300]);
        assert!(intset(&[3, 0, 0, 0, 0, 0, 0, 0]).is_none());
    }
}
