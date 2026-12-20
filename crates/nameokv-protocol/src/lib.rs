//! RESP parser and encoder for NameoKV.
//!
//! [`parse`] is incremental: it returns `Ok(None)` when the buffer does not yet
//! hold a complete frame, so callers can read more bytes and try again.
//!
//! Replies are built with the richer RESP3 types (maps, sets, doubles, ...)
//! and [`Frame::encode`] writes them in either protocol: RESP3 as is, RESP2
//! downgraded the way the reference server does (a map becomes a flat
//! array, a double a bulk string, and so on). Clients only ever send arrays
//! of bulk strings, so the parser reads RESP2.

use std::fmt;

mod fpconv;

/// Largest bulk string accepted (512 MiB, same limit clients expect).
pub const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// Largest number of elements accepted in a single array.
pub const MAX_ARRAY_LEN: i64 = 1024 * 1024;
/// Longest inline command line accepted.
pub const MAX_INLINE_LEN: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(std::borrow::Cow<'static, str>),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    /// `$-1\r\n` (RESP3: `_\r\n`)
    Null,
    Array(Vec<Frame>),
    /// `*-1\r\n` (RESP3: `_\r\n`)
    NullArray,
    /// Keys and values, alternating. RESP3 map; RESP2 flat array.
    Map(Vec<Frame>),
    /// RESP3 set; RESP2 array.
    Set(Vec<Frame>),
    /// Keys and values, alternating, sent as RESP3 two-element arrays
    /// (`[[member, score], ...]`) or a RESP2 flat array.
    Pairs(Vec<Frame>),
    /// Keys and values, alternating: RESP3 map; RESP2 array of
    /// `[key, value]` arrays (`XREAD`, `XINFO STREAM`'s nested replies).
    PairMap(Vec<Frame>),
    /// RESP3 double; RESP2 bulk string of the same text.
    Double(f64),
    /// RESP3 boolean; RESP2 integer 1 or 0.
    Boolean(bool),
    /// RESP3 verbatim string of format `txt`; RESP2 bulk string.
    Verbatim(Vec<u8>),
    /// RESP3 big number (decimal digits); RESP2 bulk string.
    BigNumber(String),
    /// RESP3 out-of-band push (pub/sub); RESP2 array.
    Push(Vec<Frame>),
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

/// A command read by [`parse_command`].
#[derive(Debug, PartialEq)]
pub enum Request {
    /// An array of bulk strings (what clients send): the arguments.
    Args(Vec<Vec<u8>>),
    /// Anything else (inline commands, other frame types), as [`parse`]
    /// returns it.
    Other(Frame),
}

/// Parses one command from the start of `buf`, like [`parse`], but reads
/// the usual array of bulk strings straight into its arguments, without
/// building a [`Frame`] per argument first. Everything else, including
/// every malformed input, goes through [`parse`], so the results and
/// errors are the same.
pub fn parse_command(buf: &[u8]) -> Result<Option<(Request, usize)>, ProtocolError> {
    let mut args = Vec::new();
    Ok(
        parse_command_into(buf, &mut args)?.map(|(other, used)| match other {
            None => (Request::Args(args), used),
            Some(frame) => (Request::Other(frame), used),
        }),
    )
}

/// [`parse_command`] that reads the arguments into `args`, reusing its
/// buffers (a connection keeps one `args` across commands, so the usual
/// command allocates nothing). `Some((None, used))`: the command is in
/// `args`; `Some((Some(frame), used))`: it is something else, as
/// [`parse_command`]'s `Request::Other`, and `args` holds nothing useful.
pub fn parse_command_into(
    buf: &[u8],
    args: &mut Vec<Vec<u8>>,
) -> Result<Option<(Option<Frame>, usize)>, ProtocolError> {
    if buf.first() == Some(&b'*') {
        if let Some(found) = parse_bulk_array(buf, args) {
            return Ok(found.map(|used| (None, used)));
        }
    }
    Ok(parse(buf)?.map(|(frame, used)| (Some(frame), used)))
}

/// The fast path of [`parse_command`]: `Some(None)` if more bytes are
/// needed, `None` if the input isn't a well-formed array of bulk strings
/// within the limits (the caller then parses it the general way).
/// The arguments go into `args`, reusing the `Vec`s already there.
fn parse_bulk_array(buf: &[u8], args: &mut Vec<Vec<u8>>) -> Option<Option<usize>> {
    let Some(line_end) = find_crlf(buf, 1) else {
        return Some(None);
    };
    let count = parse_len(&buf[1..line_end])?;
    if count > MAX_ARRAY_LEN as usize {
        return None;
    }
    args.truncate(count);
    let mut pos = line_end + 2;
    for i in 0..count {
        match buf.get(pos) {
            None => return Some(None),
            Some(b'$') => {}
            Some(_) => return None,
        }
        let Some(line_end) = find_crlf(buf, pos + 1) else {
            return Some(None);
        };
        let len = parse_len(&buf[pos + 1..line_end])?;
        if len > MAX_BULK_LEN as usize {
            return None;
        }
        let start = line_end + 2;
        let end = start + len;
        if buf.len() < end + 2 {
            return Some(None);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return None;
        }
        match args.get_mut(i) {
            Some(arg) => {
                arg.clear();
                arg.extend_from_slice(&buf[start..end]);
            }
            None => args.push(buf[start..end].to_vec()),
        }
        pos = end + 2;
    }
    Some(Some(pos))
}

/// A non-negative length in plain decimal digits (`None` for anything
/// else, including signs and overflow).
#[inline]
fn parse_len(digits: &[u8]) -> Option<usize> {
    if digits.is_empty() || digits.len() > 18 {
        return None;
    }
    let mut n = 0usize;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        n = n * 10 + (d - b'0') as usize;
    }
    Some(n)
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
        b'+' => Ok(Some((Frame::Simple(utf8(line)?.into()), after_line))),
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
    let mut at = from;
    while let Some(i) = buf[at..].iter().position(|&b| b == b'\r') {
        let cr = at + i;
        match buf.get(cr + 1) {
            Some(b'\n') => return Some(cr),
            Some(_) => at = cr + 1,
            None => return None,
        }
    }
    None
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

    /// Appends the RESP2 encoding of this frame to `out`.
    pub fn write_to(&self, out: &mut Vec<u8>) {
        self.encode(out, false);
    }

    /// Appends this frame to `out` in RESP3 if `resp3`, else in RESP2.
    pub fn encode(&self, out: &mut Vec<u8>, resp3: bool) {
        match self {
            Frame::Simple(s) => text_line(out, b'+', s),
            Frame::Error(s) => text_line(out, b'-', s.trim_end_matches(['\r', '\n'])),
            Frame::Integer(n) => line(out, b':', n.to_string().as_bytes()),
            Frame::Bulk(b) => blob(out, b'$', b),
            Frame::Null if resp3 => out.extend_from_slice(b"_\r\n"),
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
            Frame::NullArray if resp3 => out.extend_from_slice(b"_\r\n"),
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Frame::Array(items) => aggregate(out, b'*', items, resp3),
            Frame::Map(items) if resp3 => {
                line(out, b'%', (items.len() / 2).to_string().as_bytes());
                for item in items {
                    item.encode(out, resp3);
                }
            }
            Frame::Map(items) => aggregate(out, b'*', items, resp3),
            Frame::Set(items) => aggregate(out, if resp3 { b'~' } else { b'*' }, items, resp3),
            Frame::Pairs(items) if resp3 => {
                line(out, b'*', (items.len() / 2).to_string().as_bytes());
                for pair in items.chunks(2) {
                    aggregate(out, b'*', pair, resp3);
                }
            }
            Frame::Pairs(items) => aggregate(out, b'*', items, resp3),
            Frame::PairMap(items) if resp3 => Frame::Map(items.clone()).encode(out, resp3),
            Frame::PairMap(items) => {
                line(out, b'*', (items.len() / 2).to_string().as_bytes());
                for pair in items.chunks(2) {
                    aggregate(out, b'*', pair, resp3);
                }
            }
            Frame::Double(v) if resp3 => line(out, b',', format_double(*v).as_bytes()),
            Frame::Double(v) => blob(out, b'$', format_double(*v).as_bytes()),
            Frame::Boolean(b) if resp3 => {
                out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" })
            }
            Frame::Boolean(b) => out.extend_from_slice(if *b { b":1\r\n" } else { b":0\r\n" }),
            Frame::Verbatim(text) if resp3 => {
                line(out, b'=', (text.len() + 4).to_string().as_bytes());
                out.extend_from_slice(b"txt:");
                out.extend_from_slice(text);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Verbatim(text) => blob(out, b'$', text),
            Frame::BigNumber(n) if resp3 => text_line(out, b'(', n),
            Frame::BigNumber(n) => blob(out, b'$', n.as_bytes()),
            Frame::Push(items) => aggregate(out, if resp3 { b'>' } else { b'*' }, items, resp3),
        }
    }

    /// RESP2 encoding.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out);
        out
    }

    /// The frame a RESP2 client sees: the RESP3-only types replaced by
    /// their RESP2 forms, recursively. Encoding the result in RESP2 gives
    /// the same bytes as encoding `self`.
    pub fn into_resp2(self) -> Frame {
        let all = |items: Vec<Frame>| items.into_iter().map(Frame::into_resp2).collect();
        match self {
            Frame::Array(items)
            | Frame::Map(items)
            | Frame::Set(items)
            | Frame::Pairs(items)
            | Frame::Push(items) => Frame::Array(all(items)),
            Frame::PairMap(items) => Frame::Array(
                items
                    .chunks(2)
                    .map(|pair| Frame::Array(pair.iter().cloned().map(Frame::into_resp2).collect()))
                    .collect(),
            ),
            Frame::Double(v) => Frame::Bulk(format_double(v).into_bytes()),
            Frame::Boolean(b) => Frame::Integer(b as i64),
            Frame::Verbatim(text) => Frame::Bulk(text),
            Frame::BigNumber(n) => Frame::Bulk(n.into_bytes()),
            other => other,
        }
    }
}

/// How doubles are written, in both protocols: as the reference server's
/// `d2string` does (whole numbers as integers, the rest through fpconv's
/// Grisu2), and `inf`, `-inf`, `nan`.
pub fn format_double(v: f64) -> String {
    fpconv::d2string(v)
}

fn blob(out: &mut Vec<u8>, kind: u8, body: &[u8]) {
    line(out, kind, body.len().to_string().as_bytes());
    out.extend_from_slice(body);
    out.extend_from_slice(b"\r\n");
}

fn aggregate(out: &mut Vec<u8>, kind: u8, items: &[Frame], resp3: bool) {
    line(out, kind, items.len().to_string().as_bytes());
    for item in items {
        item.encode(out, resp3);
    }
}

/// A line of text that may hold what a client or a script sent: a line
/// break in it would end the reply early, so each `\r` and `\n` becomes a
/// space, as in the reference server.
fn text_line(out: &mut Vec<u8>, kind: u8, text: &str) {
    out.push(kind);
    let start = out.len();
    out.extend_from_slice(text.as_bytes());
    for b in &mut out[start..] {
        if matches!(b, b'\r' | b'\n') {
            *b = b' ';
        }
    }
    out.extend_from_slice(b"\r\n");
}

/// `body` must not hold a line break (see [`text_line`]).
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
    fn line_breaks_cannot_end_a_reply_early() {
        let error = Frame::error("ERR no 'a\r\n+OK' here\r\n");
        assert_eq!(error.to_bytes(), b"-ERR no 'a  +OK' here\r\n");
        let simple = Frame::Simple("a\nb".into());
        assert_eq!(simple.to_bytes(), b"+a b\r\n");
        let mut out = Vec::new();
        Frame::Array(vec![Frame::BigNumber("1\r2".into()), bulk("a\r\nb")]).encode(&mut out, true);
        assert_eq!(out, b"*2\r\n(1 2\r\n$4\r\na\r\nb\r\n");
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

    fn enc(f: &Frame, resp3: bool) -> String {
        let mut out = Vec::new();
        f.encode(&mut out, resp3);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn resp3_types_and_their_resp2_forms() {
        let map = Frame::Map(vec![bulk("a"), Frame::Integer(1)]);
        assert_eq!(enc(&map, true), "%1\r\n$1\r\na\r\n:1\r\n");
        assert_eq!(enc(&map, false), "*2\r\n$1\r\na\r\n:1\r\n");
        let set = Frame::Set(vec![bulk("x")]);
        assert_eq!(enc(&set, true), "~1\r\n$1\r\nx\r\n");
        assert_eq!(enc(&set, false), "*1\r\n$1\r\nx\r\n");
        let pairs = Frame::Pairs(vec![bulk("m"), Frame::Double(1.5)]);
        assert_eq!(enc(&pairs, true), "*1\r\n*2\r\n$1\r\nm\r\n,1.5\r\n");
        assert_eq!(enc(&pairs, false), "*2\r\n$1\r\nm\r\n$3\r\n1.5\r\n");
        assert_eq!(enc(&Frame::Double(f64::INFINITY), true), ",inf\r\n");
        assert_eq!(enc(&Frame::Double(-2.0), false), "$2\r\n-2\r\n");
        assert_eq!(enc(&Frame::Boolean(true), true), "#t\r\n");
        assert_eq!(enc(&Frame::Boolean(false), false), ":0\r\n");
        assert_eq!(enc(&Frame::Null, true), "_\r\n");
        assert_eq!(enc(&Frame::NullArray, true), "_\r\n");
        assert_eq!(enc(&Frame::NullArray, false), "*-1\r\n");
        let v = Frame::Verbatim(b"hi".to_vec());
        assert_eq!(enc(&v, true), "=6\r\ntxt:hi\r\n");
        assert_eq!(enc(&v, false), "$2\r\nhi\r\n");
        assert_eq!(enc(&Frame::BigNumber("12".into()), true), "(12\r\n");
        let pm = Frame::PairMap(vec![bulk("k"), Frame::Integer(1)]);
        assert_eq!(enc(&pm, true), "%1\r\n$1\r\nk\r\n:1\r\n");
        assert_eq!(enc(&pm, false), "*1\r\n*2\r\n$1\r\nk\r\n:1\r\n");
        let push = Frame::Push(vec![bulk("message")]);
        assert_eq!(enc(&push, true), ">1\r\n$7\r\nmessage\r\n");
        assert_eq!(enc(&push, false), "*1\r\n$7\r\nmessage\r\n");
    }

    #[test]
    fn into_resp2_matches_resp2_encoding() {
        let f = Frame::Array(vec![
            Frame::Map(vec![bulk("k"), Frame::Set(vec![Frame::Double(0.5)])]),
            Frame::Pairs(vec![bulk("a"), Frame::Double(2.0)]),
            Frame::PairMap(vec![
                bulk("s"),
                Frame::Pairs(vec![bulk("b"), Frame::Double(1.0)]),
            ]),
            Frame::Boolean(true),
            Frame::Verbatim(b"t".to_vec()),
            Frame::Push(vec![Frame::BigNumber("9".into())]),
        ]);
        assert_eq!(f.clone().into_resp2().to_bytes(), f.to_bytes());
    }

    /// What `parse` gives, in `parse_command`'s terms: arrays of bulk
    /// strings become arguments.
    fn via_parse(buf: &[u8]) -> Result<Option<(Request, usize)>, ProtocolError> {
        normalized(parse(buf)?.map(|(frame, used)| (Request::Other(frame), used)))
    }

    /// `Other` arrays of bulk strings as `Args` (the server treats both
    /// the same).
    fn normalized(
        found: Option<(Request, usize)>,
    ) -> Result<Option<(Request, usize)>, ProtocolError> {
        Ok(found.map(|(req, used)| {
            let Request::Other(frame) = req else {
                return (req, used);
            };
            let req = match frame {
                Frame::Array(items) if items.iter().all(|i| matches!(i, Frame::Bulk(_))) => {
                    Request::Args(
                        items
                            .into_iter()
                            .map(|i| match i {
                                Frame::Bulk(b) => b,
                                _ => unreachable!(),
                            })
                            .collect(),
                    )
                }
                other => Request::Other(other),
            };
            (req, used)
        }))
    }

    #[test]
    fn parse_command_agrees_with_parse() {
        let cases: &[&[u8]] = &[
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nv\r\nlu\r\n",
            b"*2\r\n$3\r\nGET\r\n$0\r\n\r\n*1\r\n$4\r\nPING\r\n",
            b"*0\r\n",
            b"*-1\r\n",
            b"*2\r\n$3\r\nGET\r\n$-1\r\n",
            b"*2\r\n$3\r\nGET\r\n:5\r\n",
            b"*2\r\n$3\r\nGET\r\n+ab\r\n",
            b"*1\r\n$3\r\nGETx\r\n",
            b"*1\r\n$+3\r\nGET\r\n",
            b"*1\r\n$-3\r\nGET\r\n",
            b"*+1\r\n$3\r\nGET\r\n",
            b"*1\r\n$003\r\nGET\r\n",
            b"*1\r\n$x\r\nGET\r\n",
            b"*1\r\n$99999999999999999999\r\nGET\r\n",
            b"*99999999999\r\n",
            b"*1\r\n$536870913\r\n",
            b"*1\r\n*1\r\n$1\r\na\r\n",
            b"*1\r\n$2\r\na\rb\r\n",
            b"*1\r\n$3\r\na\r\n\r\n",
            b"*1\r\r\n",
            b"PING\r\n",
            b"SET a b\n",
            b"$3\r\nabc\r\n",
            b"",
        ];
        for case in cases {
            for cut in 0..=case.len() {
                let buf = &case[..cut];
                assert_eq!(
                    parse_command(buf).and_then(normalized),
                    via_parse(buf),
                    "input {:?}",
                    String::from_utf8_lossy(buf)
                );
            }
        }
    }

    #[test]
    fn parse_command_into_reuses_buffers() {
        // One buffer across commands of more, fewer, longer and shorter
        // arguments, an inline command and incomplete input: each result
        // is what a fresh parse gives.
        let inputs: [&[u8]; 7] = [
            b"*3\r\n$3\r\nSET\r\n$5\r\nkey:1\r\n$10\r\n0123456789\r\n",
            b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
            b"*1\r\n$4\r\nPING\r\n",
            b"*4\r\n$4\r\nMSET\r\n$1\r\na\r\n$0\r\n\r\n$2\r\nbb\r\n",
            b"PING hello\r\n",
            b"*2\r\n$3\r\nGET\r\n$5\r\nab",
            b"*0\r\n",
        ];
        let mut args = vec![b"leftover".to_vec(); 5];
        for input in inputs {
            let fresh = parse_command(input).unwrap();
            let reused = parse_command_into(input, &mut args).unwrap();
            let reused = reused.map(|(other, used)| match other {
                None => (Request::Args(args.clone()), used),
                Some(frame) => (Request::Other(frame), used),
            });
            assert_eq!(reused, fresh, "{}", String::from_utf8_lossy(input));
        }
    }
}
