//! [`Key`]: a keyspace key in 16 bytes, the size of a `Box<[u8]>`, with
//! keys of up to 15 bytes stored inline. Most keys are that short
//! (`user:12345`, `memtier-1234567`), and each one saves an allocation:
//! 16 bytes a key with mimalloc's smallest size class.

use std::fmt;

/// Longest key stored inline.
const INLINE: usize = 15;
/// Byte 15 for a boxed key; an inline key keeps its length there (0-15).
const BOXED: u8 = 0xFF;

/// A key: inline (bytes 0-14, the length in byte 15) or boxed (pointer in
/// bytes 0-7, length in bytes 8-14, `BOXED` in byte 15).
pub struct Key([u8; 16]);

// SAFETY: a boxed key owns its allocation like a `Box<[u8]>`.
unsafe impl Send for Key {}
unsafe impl Sync for Key {}

impl Key {
    fn boxed(&self) -> Option<(*mut u8, usize)> {
        if self.0[15] != BOXED {
            return None;
        }
        let ptr = usize::from_ne_bytes(self.0[..8].try_into().expect("8 bytes")) as *mut u8;
        let mut len = [0u8; 8];
        len[..7].copy_from_slice(&self.0[8..15]);
        Some((ptr, u64::from_le_bytes(len) as usize))
    }

    pub fn as_bytes(&self) -> &[u8] {
        match self.boxed() {
            // SAFETY: the pointer and length of the boxed slice this key owns.
            Some((ptr, len)) => unsafe { std::slice::from_raw_parts(ptr, len) },
            None => &self.0[..self.0[15] as usize],
        }
    }
}

impl From<&[u8]> for Key {
    fn from(b: &[u8]) -> Key {
        if b.len() <= INLINE {
            let mut k = [0u8; 16];
            k[..b.len()].copy_from_slice(b);
            k[15] = b.len() as u8;
            return Key(k);
        }
        Key::from(b.to_vec())
    }
}

impl From<Vec<u8>> for Key {
    fn from(v: Vec<u8>) -> Key {
        if v.len() <= INLINE {
            return Key::from(v.as_slice());
        }
        let len = v.len();
        assert!(len < 1 << 56, "key too long");
        let ptr = Box::into_raw(v.into_boxed_slice()) as *mut u8;
        let mut k = [0u8; 16];
        k[..8].copy_from_slice(&(ptr as usize).to_ne_bytes());
        k[8..15].copy_from_slice(&(len as u64).to_le_bytes()[..7]);
        k[15] = BOXED;
        Key(k)
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        if let Some((ptr, len)) = self.boxed() {
            // SAFETY: made by `Box::into_raw` in `From<Vec<u8>>`.
            drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
        }
    }
}

impl Clone for Key {
    fn clone(&self) -> Key {
        match self.boxed() {
            Some(_) => Key::from(self.as_bytes().to_vec()),
            None => Key(self.0),
        }
    }
}

impl std::ops::Deref for Key {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Key) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Key {}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", String::from_utf8_lossy(self.as_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::Key;

    #[test]
    fn inline_and_boxed_keys_hold_their_bytes() {
        assert_eq!(size_of::<Key>(), 16);
        for len in [0, 1, 14, 15, 16, 17, 100, 70_000] {
            let bytes: Vec<u8> = (0..len).map(|i| (i * 7 + 255) as u8).collect();
            let k = Key::from(bytes.clone());
            assert_eq!(&*k, bytes.as_slice(), "len {len}");
            let c = k.clone();
            drop(k);
            assert_eq!(&*c, bytes.as_slice(), "clone, len {len}");
            assert_eq!(Key::from(bytes.as_slice()), c);
        }
        // A 15-byte key whose last byte is 0xFF is still inline and intact.
        let k = Key::from(&[0xFF; 15][..]);
        assert_eq!(&*k, &[0xFF; 15]);
    }
}

/// A string value: up to [`STR_INLINE`] bytes inline, longer ones in a
/// `Vec`. 24 bytes either way, like the `Vec` it replaces, and `Value`
/// stays 24 (the inline form sits beside the `Vec`'s capacity, whose
/// spare values tag the variants). Counters, flags and short tokens then
/// take no allocation. A string that's changed in place ([`Str::vec_mut`])
/// moves to a `Vec` and stays there.
#[derive(Clone)]
pub enum Str {
    Inline { len: u8, bytes: [u8; STR_INLINE] },
    Heap(Vec<u8>),
}

/// Longest string value stored inline.
pub const STR_INLINE: usize = 15;

impl Str {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Str::Inline { len, bytes } => &bytes[..*len as usize],
            Str::Heap(v) => v,
        }
    }

    /// The bytes as a `Vec` to change in place (APPEND, SETRANGE, SETBIT,
    /// PFADD, ...); an inline string moves to one first.
    pub fn vec_mut(&mut self) -> &mut Vec<u8> {
        if let Str::Inline { .. } = self {
            *self = Str::Heap(self.as_bytes().to_vec());
        }
        match self {
            Str::Heap(v) => v,
            Str::Inline { .. } => unreachable!("moved to a Vec above"),
        }
    }

    pub fn into_vec(self) -> Vec<u8> {
        match self {
            Str::Inline { .. } => self.as_bytes().to_vec(),
            Str::Heap(v) => v,
        }
    }

    /// Bytes allocated outside the value itself (`MEMORY USAGE`).
    pub fn heap_bytes(&self) -> usize {
        match self {
            Str::Inline { .. } => 0,
            Str::Heap(v) => v.capacity(),
        }
    }
}

impl Default for Str {
    fn default() -> Str {
        Str::Inline {
            len: 0,
            bytes: [0; STR_INLINE],
        }
    }
}

impl From<&[u8]> for Str {
    fn from(b: &[u8]) -> Str {
        if b.len() <= STR_INLINE {
            let mut bytes = [0; STR_INLINE];
            bytes[..b.len()].copy_from_slice(b);
            return Str::Inline {
                len: b.len() as u8,
                bytes,
            };
        }
        Str::Heap(b.to_vec())
    }
}

impl From<Vec<u8>> for Str {
    fn from(v: Vec<u8>) -> Str {
        if v.len() <= STR_INLINE {
            return Str::from(v.as_slice());
        }
        Str::Heap(v)
    }
}

impl std::ops::Deref for Str {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl PartialEq for Str {
    fn eq(&self, other: &Str) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for Str {}

impl fmt::Debug for Str {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", String::from_utf8_lossy(self.as_bytes()))
    }
}

#[cfg(test)]
mod str_tests {
    use super::{STR_INLINE, Str};

    #[test]
    fn short_strings_are_inline_and_move_to_a_vec_when_changed() {
        assert_eq!(size_of::<Str>(), 24);
        assert_eq!(size_of::<crate::db::Value>(), 24);
        for len in [0, 1, STR_INLINE, STR_INLINE + 1, 1000] {
            let bytes: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let s = Str::from(bytes.clone());
            assert_eq!(matches!(s, Str::Inline { .. }), len <= STR_INLINE);
            assert_eq!(&*s, bytes.as_slice());
            assert_eq!(s.clone().into_vec(), bytes);
        }
        let mut s = Str::from(&b"12"[..]);
        s.vec_mut().extend_from_slice(b"345");
        assert!(matches!(s, Str::Heap(_)));
        assert_eq!(&*s, b"12345");
    }
}
