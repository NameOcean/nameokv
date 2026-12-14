//! CRC-64/Jones (reflected, poly 0xad93d23594c935a9, init 0, no final xor),
//! the checksum at the end of every RDB file.

const POLY_REFLECTED: u64 = 0x95ac_9329_ac4b_c9b5;

const TABLE: [u64; 256] = {
    let mut table = [0u64; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLY_REFLECTED
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// `TABLES[k][b]`: the CRC of byte `b` followed by `k` zero bytes, for
/// eight bytes per step (slice-by-8; byte by byte did ~1 GB/s, a large
/// share of loading a multi-GB RDB).
const TABLES: [[u64; 256]; 8] = {
    let mut t = [[0u64; 256]; 8];
    t[0] = TABLE;
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = t[k - 1][i];
            t[k][i] = (prev >> 8) ^ TABLE[(prev & 0xff) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

pub fn update(mut crc: u64, data: &[u8]) -> u64 {
    let mut chunks = data.chunks_exact(8);
    for c in &mut chunks {
        let v = crc ^ u64::from_le_bytes(c.try_into().expect("eight bytes"));
        crc = TABLES[7][(v & 0xff) as usize]
            ^ TABLES[6][((v >> 8) & 0xff) as usize]
            ^ TABLES[5][((v >> 16) & 0xff) as usize]
            ^ TABLES[4][((v >> 24) & 0xff) as usize]
            ^ TABLES[3][((v >> 32) & 0xff) as usize]
            ^ TABLES[2][((v >> 40) & 0xff) as usize]
            ^ TABLES[1][((v >> 48) & 0xff) as usize]
            ^ TABLES[0][(v >> 56) as usize];
    }
    for &byte in chunks.remainder() {
        crc = TABLE[((crc ^ byte as u64) & 0xff) as usize] ^ (crc >> 8);
    }
    crc
}

/// The CRC of `data` (from 0), split over `threads` threads.
pub fn update_parallel(data: &[u8], threads: usize) -> u64 {
    let piece = data.len().div_ceil(threads.max(1)).max(1 << 20);
    std::thread::scope(|s| {
        let sums: Vec<_> = data
            .chunks(piece)
            .map(|c| (c.len(), s.spawn(move || update(0, c))))
            .collect();
        sums.into_iter().fold(0, |crc, (len, h)| {
            Shift::new(len).apply(crc) ^ h.join().expect("checksum thread")
        })
    })
}

/// A 64x64 matrix over GF(2): column `i` is the image of bit `i`.
type Matrix = [u64; 64];

fn times(m: &Matrix, mut v: u64) -> u64 {
    let mut r = 0;
    let mut i = 0;
    while v != 0 {
        if v & 1 == 1 {
            r ^= m[i];
        }
        v >>= 1;
        i += 1;
    }
    r
}

fn compose(a: &Matrix, b: &Matrix) -> Matrix {
    std::array::from_fn(|i| times(a, b[i]))
}

/// What `n` zero bytes do to a CRC. The CRC (init 0, no final xor) is
/// linear, so `crc(A ++ B) = Shift::new(B.len()).apply(crc(A)) ^ crc(B)`:
/// pieces of a file can be checksummed in parallel and combined.
pub struct Shift(Matrix);

impl Shift {
    pub fn new(mut n: usize) -> Shift {
        let mut result: Matrix = std::array::from_fn(|i| 1u64 << i);
        // One zero byte, then squared for 2, 4, 8, ... bytes.
        let mut power: Matrix = std::array::from_fn(|i| {
            let c = 1u64 << i;
            TABLE[(c & 0xff) as usize] ^ (c >> 8)
        });
        while n > 0 {
            if n & 1 == 1 {
                result = compose(&power, &result);
            }
            n >>= 1;
            if n > 0 {
                power = compose(&power, &power);
            }
        }
        Shift(result)
    }

    pub fn apply(&self, crc: u64) -> u64 {
        times(&self.0, crc)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn matches_reference_check_value() {
        assert_eq!(super::update(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
    }

    #[test]
    fn slice_by_8_matches_byte_by_byte() {
        let bytewise = |mut crc: u64, data: &[u8]| {
            for &b in data {
                crc = super::TABLE[((crc ^ b as u64) & 0xff) as usize] ^ (crc >> 8);
            }
            crc
        };
        let data: Vec<u8> = (0..4099u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for len in [0, 1, 7, 8, 9, 63, 64, 1000, 4099] {
            for start in [0, 1, 5] {
                let d = &data[start.min(len)..len];
                assert_eq!(
                    super::update(42, d),
                    bytewise(42, d),
                    "len {len} start {start}"
                );
            }
        }
        // Split anywhere: same result as one call.
        let whole = super::update(0, &data);
        let (a, b) = data.split_at(1237);
        assert_eq!(super::update(super::update(0, a), b), whole);
    }

    #[test]
    fn pieces_combine_into_the_whole() {
        let data: Vec<u8> = (0..70_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 11) as u8)
            .collect();
        let whole = super::update(0, &data);
        for cut in [0, 1, 8, 1000, 65_536, 69_999, 70_000] {
            let (a, b) = data.split_at(cut);
            let combined =
                super::Shift::new(b.len()).apply(super::update(0, a)) ^ super::update(0, b);
            assert_eq!(combined, whole, "cut at {cut}");
        }
        let big: Vec<u8> = (0..5_000_001u32).map(|i| (i % 251) as u8).collect();
        assert_eq!(super::update_parallel(&big, 4), super::update(0, &big));
        assert_eq!(super::update_parallel(&data, 4), whole);
    }
}
