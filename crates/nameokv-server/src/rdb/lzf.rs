//! LZF decompression, used for compressed strings in RDB files.

/// The most output one input byte can produce: a long back reference is 3
/// bytes and copies at most 7 + 255 + 2 = 264 bytes.
const MAX_RATIO: usize = 88;

/// Decompresses `input` into exactly `out_len` bytes.
pub fn decompress(input: &[u8], out_len: usize) -> Option<Vec<u8>> {
    // The length comes from the file: refuse one the input can't produce
    // before reserving memory for it.
    if out_len > input.len().saturating_mul(MAX_RATIO) {
        return None;
    }
    let mut out = Vec::with_capacity(out_len);
    let mut ip = 0;
    while ip < input.len() {
        let ctrl = input[ip] as usize;
        ip += 1;
        if ctrl < 32 {
            // Literal run of ctrl + 1 bytes.
            let run = ctrl + 1;
            let literal = input.get(ip..ip + run)?;
            out.extend_from_slice(literal);
            ip += run;
        } else {
            // Back reference.
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(ip)? as usize;
                ip += 1;
            }
            len += 2;
            let distance = ((ctrl & 0x1f) << 8) + *input.get(ip)? as usize + 1;
            ip += 1;
            let start = out.len().checked_sub(distance)?;
            // Byte by byte: the source may overlap what we are writing.
            for i in 0..len {
                out.push(out[start + i]);
            }
        }
        if out.len() > out_len {
            return None;
        }
    }
    (out.len() == out_len).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::decompress;

    #[test]
    fn literals_and_overlapping_back_references() {
        assert_eq!(decompress(&[2, b'a', b'b', b'c'], 3).unwrap(), b"abc");
        // 'a' then "copy 5 bytes from 1 back".
        assert_eq!(decompress(&[0, b'a', 0x60, 0], 6).unwrap(), b"aaaaaa");
        // Long back reference (length byte follows).
        assert_eq!(
            decompress(&[1, b'x', b'y', 0xE0, 3, 1], 14).unwrap(),
            b"xyxyxyxyxyxyxy"
        );
    }

    #[test]
    fn rejects_corrupt_input() {
        assert!(decompress(&[5, b'a'], 6).is_none());
        assert!(decompress(&[0x60, 0], 5).is_none());
        assert!(decompress(&[2, b'a', b'b', b'c'], 2).is_none());
    }

    #[test]
    fn refuses_impossible_lengths_without_allocating() {
        // Found by fuzzing: a declared length of exabytes used to be
        // reserved up front.
        assert!(decompress(&[0, b'a'], usize::MAX).is_none());
        assert!(decompress(&[0, b'a', 0xE0, 255, 0], 4 * 88).is_none());
        // The densest real input still decodes: 'a' + one 264-byte copy.
        let want = vec![b'a'; 265];
        assert_eq!(decompress(&[0, b'a', 0xE0, 255, 0], 265).unwrap(), want);
    }
}
