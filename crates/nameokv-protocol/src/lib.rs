//! RESP2 parser and encoder for NameoKV.
//!
//! [`parse`] is incremental: it returns `Ok(None)` when the buffer does not yet
//! hold a complete frame, so callers can read more bytes and try again.

use std::fmt;

/// Largest bulk string accepted (512 MiB, same limit clients expect).
pub const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// Largest number of elements accepted in a single array.
pub const MAX_ARRAY_LEN: i64 = 1024 * 1024;
/// Longest inline command line accepted.
pub const MAX_INLINE_LEN: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    /// `$-1\r\n`
    Null,
    Array(Vec<Frame>),
    /// `*-1\r\n`
    NullArray,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    InvalidLength,
    InvalidInteger,
    MissingCrlf,
    TooLarge,
    InvalidUtf8,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            ProtocolError::InvalidLength => "invalid length",
            ProtocolError::InvalidInteger => "invalid integer",
            ProtocolError::MissingCrlf => "expected CRLF",
            ProtocolError::TooLarge => "frame too large",
            ProtocolError::InvalidUtf8 => "invalid UTF-8 in simple string",
        };
        f.write_str(msg)
    }
}

impl std::error::Error for ProtocolError {}

type ParseResult = Result<Option<(Frame, usize)>, ProtocolError>;

/// Parses one frame from the start of `buf`.
///
/// Returns the frame and the number of bytes it used, `Ok(None)` if more
/// bytes are needed, or an error if the input is malformed. Input that does
/// not start with a RESP type byte is treated as an inline command
/// (`PING\r\n`, `SET a b\n`) and returned as an array of bulk strings.
pub fn parse(buf: &[u8]) -> ParseResult {
    match buf.first() {
        None => Ok(None),
        Some(b'+' | b'-' | b':' | b'$' | b'*') => parse_at(buf, 0, 0),
        Some(_) => parse_inline(buf),
    }
}

fn parse_at(buf: &[u8], pos: usize, depth: usize) -> ParseResult {
    if depth > 32 {
        return Err(ProtocolError::TooLarge);
    }
    let Some(&kind) = buf.get(pos) else {
        return Ok(None);
    };
    let Some(line_end) = find_crlf(buf, pos + 1) else {
        return Ok(None);
    };
    let line = &buf[pos + 1..line_end];
    let after_line = line_end + 2;

    match kind {
        b'+' => Ok(Some((Frame::Simple(utf8(line)?), after_line))),
        b'-' => Ok(Some((Frame::Error(utf8(line)?), after_line))),
        b':' => Ok(Some((Frame::Integer(parse_int(line)?), after_line))),
        b'$' => {
            let len = parse_int(line)?;
            if len == -1 {
                return Ok(Some((Frame::Null, after_line)));
            }
            if len < 0 {
                return Err(ProtocolError::InvalidLength);
            }
            if len > MAX_BULK_LEN {
                return Err(ProtocolError::TooLarge);
            }
            let len = len as usize;
            let end = after_line + len;
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return Err(ProtocolError::MissingCrlf);
            }
            Ok(Some((Frame::Bulk(buf[after_line..end].to_vec()), end + 2)))
        }
        b'*' => {
            let count = parse_int(line)?;
            if count == -1 {
                return Ok(Some((Frame::NullArray, after_line)));
            }
            if count < 0 {
                return Err(ProtocolError::InvalidLength);
            }
            if count > MAX_ARRAY_LEN {
                return Err(ProtocolError::TooLarge);
            }
            let mut items = Vec::with_capacity((count as usize).min(1024));
            let mut cursor = after_line;
            for _ in 0..count {
                match parse_at(buf, cursor, depth + 1)? {
                    Some((frame, next)) => {
                        items.push(frame);
                        cursor = next;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Frame::Array(items), cursor)))
        }
        _ => Err(ProtocolError::InvalidLength),
    }
}

fn parse_inline(buf: &[u8]) -> ParseResult {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_INLINE_LEN {
            return Err(ProtocolError::TooLarge);
        }
        return Ok(None);
    };
    let line = &buf[..nl];
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let args = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|part| !part.is_empty())
        .map(|part| Frame::Bulk(part.to_vec()))
        .collect();
    Ok(Some((Frame::Array(args), nl + 1)))
}

fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    if from >= buf.len() {
        return None;
    }
    buf[from..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|i| from + i)
}

fn parse_int(bytes: &[u8]) -> Result<i64, ProtocolError> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(ProtocolError::InvalidInteger)
}

fn utf8(bytes: &[u8]) -> Result<String, ProtocolError> {
    String::from_utf8(bytes.to_vec()).map_err(|_| ProtocolError::InvalidUtf8)
}

impl Frame {
    pub fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(msg.into())
    }

    pub fn bulk(bytes: impl Into<Vec<u8>>) -> Frame {
        Frame::Bulk(bytes.into())
    }

    /// Appends the RESP encoding of this frame to `out`.
    pub fn write_to(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => line(out, b'+', s.as_bytes()),
            Frame::Error(s) => line(out, b'-', s.as_bytes()),
            Frame::Integer(n) => line(out, b':', n.to_string().as_bytes()),
            Frame::Bulk(b) => {
                line(out, b'$', b.len().to_string().as_bytes());
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => {
                line(out, b'*', items.len().to_string().as_bytes());
                for item in items {
                    item.write_to(out);
                }
            }
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out);
        out
    }
}

fn line(out: &mut Vec<u8>, kind: u8, body: &[u8]) {
    out.push(kind);
    out.extend_from_slice(body);
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn parses_scalars() {
        assert_eq!(parse(b"+OK\r\n").unwrap(), Some((Frame::ok(), 5)));
        assert_eq!(
            parse(b"-ERR bad\r\n").unwrap(),
            Some((Frame::error("ERR bad"), 10))
        );
        assert_eq!(parse(b":-42\r\n").unwrap(), Some((Frame::Integer(-42), 6)));
        assert_eq!(parse(b"$-1\r\n").unwrap(), Some((Frame::Null, 5)));
        assert_eq!(parse(b"*-1\r\n").unwrap(), Some((Frame::NullArray, 5)));
    }

    #[test]
    fn parses_bulk_with_binary_content() {
        let input = b"$5\r\na\r\nbc\r\n";
        assert_eq!(parse(input).unwrap(), Some((bulk("a\r\nbc"), input.len())));
        assert_eq!(parse(b"$0\r\n\r\n").unwrap(), Some((bulk(""), 6)));
    }

    #[test]
    fn parses_command_array() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let expected = Frame::Array(vec![bulk("SET"), bulk("k"), bulk("v")]);
        assert_eq!(parse(input).unwrap(), Some((expected, input.len())));
    }

    #[test]
    fn returns_none_on_every_incomplete_prefix() {
        let input = b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n";
        for end in 0..input.len() {
            assert_eq!(parse(&input[..end]).unwrap(), None, "prefix {end}");
        }
        assert!(parse(input).unwrap().is_some());
    }

    #[test]
    fn reports_consumed_bytes_for_pipelines() {
        let input = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (_, used) = parse(input).unwrap().unwrap();
        assert_eq!(used, input.len() / 2);
        assert!(parse(&input[used..]).unwrap().is_some());
    }

    #[test]
    fn parses_inline_commands() {
        assert_eq!(
            parse(b"SET  key value\r\n").unwrap(),
            Some((
                Frame::Array(vec![bulk("SET"), bulk("key"), bulk("value")]),
                16
            ))
        );
        assert_eq!(
            parse(b"PING\n").unwrap(),
            Some((Frame::Array(vec![bulk("PING")]), 5))
        );
        assert_eq!(parse(b"\r\n").unwrap(), Some((Frame::Array(vec![]), 2)));
        assert_eq!(parse(b"PIN").unwrap(), None);
    }

    #[test]
    fn rejects_malformed_input() {
        assert_eq!(parse(b"$abc\r\n"), Err(ProtocolError::InvalidInteger));
        assert_eq!(parse(b"$-2\r\n"), Err(ProtocolError::InvalidLength));
        assert_eq!(parse(b"$1\r\nab\r\n"), Err(ProtocolError::MissingCrlf));
        assert_eq!(parse(b"*99999999\r\n"), Err(ProtocolError::TooLarge));
    }

    #[test]
    fn encodes_and_roundtrips() {
        let frame = Frame::Array(vec![
            Frame::ok(),
            Frame::error("ERR x"),
            Frame::Integer(7),
            bulk("hi"),
            Frame::Null,
            Frame::NullArray,
            Frame::Array(vec![]),
        ]);
        let bytes = frame.to_bytes();
        assert_eq!(
            bytes,
            b"*7\r\n+OK\r\n-ERR x\r\n:7\r\n$2\r\nhi\r\n$-1\r\n*-1\r\n*0\r\n"
        );
        assert_eq!(parse(&bytes).unwrap(), Some((frame, bytes.len())));
    }
}
