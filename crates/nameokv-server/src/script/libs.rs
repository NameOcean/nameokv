//! Native halves of the libraries scripts get: `cjson`, `cmsgpack`, `bit`
//! and `redis.sha1hex`. Fallible functions return `(true, value)` or
//! `(false, message)`; the Lua prelude raises the message.

use mlua::{LightUserData, Lua, MultiValue, Result, Table, Value, Variadic};

/// An error raised by a native function, and how the script error
/// handler should report it.
#[derive(Debug)]
pub enum Raise {
    /// An error reply, as is.
    Reply(String),
    /// The same of a command `redis.call` ran: the statistics have it.
    Counted(String),
    /// A library error: `ERR user_script:<line>: <msg>`.
    Positioned(String),
    /// `ERR <msg>`.
    Plain(String),
}

impl std::fmt::Display for Raise {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Raise::Reply(m) | Raise::Counted(m) | Raise::Positioned(m) | Raise::Plain(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for Raise {}

pub fn raise(r: Raise) -> mlua::Error {
    mlua::Error::external(r)
}

fn positioned(msg: impl Into<String>) -> mlua::Error {
    raise(Raise::Positioned(msg.into()))
}

/// For the error handler: `(kind, message)` of an error raised from Rust,
/// or nothing for errors raised by Lua code.
fn unwrap(_: &Lua, v: Value) -> Result<(Option<&'static str>, Option<String>)> {
    let Value::Error(err) = v else {
        return Ok((None, None));
    };
    let mut cur: &mlua::Error = &err;
    loop {
        match cur {
            mlua::Error::CallbackError { cause, .. } => cur = cause,
            mlua::Error::ExternalError(ext) => {
                return Ok(match ext.downcast_ref::<Raise>() {
                    Some(Raise::Reply(m)) => (Some("table"), Some(m.clone())),
                    Some(Raise::Counted(m)) => (Some("counted"), Some(m.clone())),
                    Some(Raise::Positioned(m)) => (Some("pos"), Some(m.clone())),
                    Some(Raise::Plain(m)) => (Some("plain"), Some(m.clone())),
                    None => (Some("plain"), Some(ext.to_string())),
                });
            }
            mlua::Error::RuntimeError(m) => return Ok((Some("plain"), Some(m.clone()))),
            other => return Ok((Some("plain"), Some(other.to_string()))),
        }
    }
}

pub fn sha1_hex(data: &[u8]) -> String {
    sha1_smol::Sha1::from(data).digest().to_string()
}

/// The `cjson.null` sentinel: a NULL light userdata, as in lua-cjson.
pub fn null() -> Value {
    Value::LightUserData(LightUserData(std::ptr::null_mut()))
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::LightUserData(p) if p.0.is_null())
}

/// Formats a number like C's `%.14g`, as Lua and lua-cjson print them.
pub fn fmt_g14(n: f64) -> String {
    if n == 0.0 {
        return if n.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    if n.is_nan() {
        return "nan".into();
    }
    if n.is_infinite() {
        return if n > 0.0 { "inf".into() } else { "-inf".into() };
    }
    const P: i32 = 14;
    // Round to 14 significant digits first, then pick the notation.
    let sci = format!("{:.*e}", (P - 1) as usize, n);
    let (mantissa, exp) = sci.split_once('e').expect("exponent");
    let exp: i32 = exp.parse().expect("exponent");
    if !(-4..P).contains(&exp) {
        let mantissa = trim_zeros(mantissa);
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exp.abs())
    } else {
        let decimals = (P - 1 - exp).max(0) as usize;
        trim_zeros(&format!("{n:.decimals$}")).to_string()
    }
}

fn trim_zeros(s: &str) -> &str {
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.')
    } else {
        s
    }
}

// ---- cjson -------------------------------------------------------------

const MAX_DEPTH: usize = 1000;

fn json_string(out: &mut Vec<u8>, s: &[u8]) {
    out.push(b'"');
    for &b in s {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'/' => out.extend_from_slice(b"\\/"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            0..=0x1f | 0x7f => out.extend_from_slice(format!("\\u{b:04x}").as_bytes()),
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

fn json_encode(v: &Value, out: &mut Vec<u8>, depth: usize) -> std::result::Result<(), String> {
    match v {
        Value::Nil => out.extend_from_slice(b"null"),
        _ if is_null(v) => out.extend_from_slice(b"null"),
        Value::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Integer(i) => out.extend_from_slice(i.to_string().as_bytes()),
        Value::Number(n) => {
            if !n.is_finite() {
                return Err("Cannot serialise number: must not be NaN or Inf".into());
            }
            out.extend_from_slice(fmt_g14(*n).as_bytes());
        }
        Value::String(s) => json_string(out, &s.as_bytes()),
        Value::Table(t) => {
            if depth >= MAX_DEPTH {
                return Err(format!(
                    "Cannot serialise, excessive nesting ({})",
                    depth + 1
                ));
            }
            // An array if every key is a positive integer (holes become
            // null), unless it is far too sparse.
            let mut max = 0usize;
            let mut count = 0usize;
            let mut array = true;
            for pair in t.pairs::<Value, Value>() {
                let (k, _) = pair.map_err(|e| e.to_string())?;
                count += 1;
                let idx = match k {
                    Value::Integer(i) if i >= 1 => Some(i as usize),
                    Value::Number(n) if n >= 1.0 && n.fract() == 0.0 => Some(n as usize),
                    _ => None,
                };
                match idx {
                    Some(i) => max = max.max(i),
                    None => array = false,
                }
            }
            if count == 0 {
                out.extend_from_slice(b"{}");
            } else if array {
                if max > 10 && max > count * 2 {
                    return Err("Cannot serialise table: excessively sparse array".into());
                }
                out.push(b'[');
                for i in 1..=max {
                    if i > 1 {
                        out.push(b',');
                    }
                    let item: Value = t.raw_get(i).map_err(|e| e.to_string())?;
                    json_encode(&item, out, depth + 1)?;
                }
                out.push(b']');
            } else {
                out.push(b'{');
                let mut first = true;
                for pair in t.pairs::<Value, Value>() {
                    let (k, item) = pair.map_err(|e| e.to_string())?;
                    if !first {
                        out.push(b',');
                    }
                    first = false;
                    match &k {
                        Value::String(s) => json_string(out, &s.as_bytes()),
                        Value::Integer(i) => json_string(out, i.to_string().as_bytes()),
                        Value::Number(n) => json_string(out, fmt_g14(*n).as_bytes()),
                        _ => {
                            return Err(
                                "Cannot serialise table: table key must be a number or string"
                                    .into(),
                            );
                        }
                    }
                    out.push(b':');
                    json_encode(&item, out, depth + 1)?;
                }
                out.push(b'}');
            }
        }
        other => {
            return Err(format!(
                "Cannot serialise {}: type not supported",
                other.type_name()
            ));
        }
    }
    Ok(())
}

fn json_to_lua(lua: &Lua, v: serde_json::Value) -> Result<Value> {
    use serde_json::Value as J;
    Ok(match v {
        J::Null => null(),
        J::Bool(b) => Value::Boolean(b),
        J::Number(n) => Value::Number(n.as_f64().unwrap_or(0.0)),
        J::String(s) => Value::String(lua.create_string(&s)?),
        J::Array(items) => {
            let t = lua.create_table_with_capacity(items.len(), 0)?;
            for (i, item) in items.into_iter().enumerate() {
                t.raw_set(i + 1, json_to_lua(lua, item)?)?;
            }
            Value::Table(t)
        }
        J::Object(map) => {
            let t = lua.create_table_with_capacity(0, map.len())?;
            for (k, item) in map {
                t.raw_set(k, json_to_lua(lua, item)?)?;
            }
            Value::Table(t)
        }
    })
}

// ---- cmsgpack ----------------------------------------------------------

const MSGPACK_MAX_NESTING: usize = 16;

fn mp_int(out: &mut Vec<u8>, n: i64) {
    if n >= 0 {
        let u = n as u64;
        if u < 128 {
            out.push(u as u8);
        } else if u <= 0xff {
            out.extend_from_slice(&[0xcc, u as u8]);
        } else if u <= 0xffff {
            out.push(0xcd);
            out.extend_from_slice(&(u as u16).to_be_bytes());
        } else if u <= 0xffff_ffff {
            out.push(0xce);
            out.extend_from_slice(&(u as u32).to_be_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&u.to_be_bytes());
        }
    } else if n >= -32 {
        out.push(n as i8 as u8);
    } else if n >= -128 {
        out.extend_from_slice(&[0xd0, n as i8 as u8]);
    } else if n >= -32768 {
        out.push(0xd1);
        out.extend_from_slice(&(n as i16).to_be_bytes());
    } else if n >= -(1 << 31) {
        out.push(0xd2);
        out.extend_from_slice(&(n as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&n.to_be_bytes());
    }
}

fn mp_len(out: &mut Vec<u8>, len: usize, fix: u8, fix_max: usize, codes: [u8; 3]) {
    if len < fix_max {
        out.push(fix | len as u8);
    } else if len <= 0xff && codes[0] != 0 {
        out.extend_from_slice(&[codes[0], len as u8]);
    } else if len <= 0xffff {
        out.push(codes[1]);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(codes[2]);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

fn mp_encode(v: &Value, out: &mut Vec<u8>, depth: usize) -> Result<()> {
    match v {
        Value::Nil => out.push(0xc0),
        Value::Boolean(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        Value::Integer(i) => mp_int(out, *i),
        Value::Number(n) => {
            if n.fract() == 0.0 && n.abs() < 9.2e18 {
                mp_int(out, *n as i64);
            } else if (*n as f32) as f64 == *n {
                out.push(0xca);
                out.extend_from_slice(&(*n as f32).to_be_bytes());
            } else {
                out.push(0xcb);
                out.extend_from_slice(&n.to_be_bytes());
            }
        }
        Value::String(s) => {
            let b = s.as_bytes();
            mp_len(out, b.len(), 0xa0, 32, [0xd9, 0xda, 0xdb]);
            out.extend_from_slice(&b);
        }
        Value::Table(t) if depth < MSGPACK_MAX_NESTING => {
            let mut count = 0usize;
            let mut max = 0usize;
            let mut array = true;
            for pair in t.pairs::<Value, Value>() {
                let (k, _) = pair?;
                count += 1;
                match k {
                    Value::Integer(i) if i >= 1 => max = max.max(i as usize),
                    Value::Number(n) if n >= 1.0 && n.fract() == 0.0 => max = max.max(n as usize),
                    _ => array = false,
                }
            }
            if array && max == count {
                mp_len(out, count, 0x90, 16, [0, 0xdc, 0xdd]);
                for i in 1..=count {
                    mp_encode(&t.raw_get::<Value>(i)?, out, depth + 1)?;
                }
            } else {
                mp_len(out, count, 0x80, 16, [0, 0xde, 0xdf]);
                for pair in t.pairs::<Value, Value>() {
                    let (k, item) = pair?;
                    mp_encode(&k, out, depth + 1)?;
                    mp_encode(&item, out, depth + 1)?;
                }
            }
        }
        _ => out.push(0xc0),
    }
    Ok(())
}

struct MpReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

const MISSING: &str = "Missing bytes in input.";

impl MpReader<'_> {
    fn take(&mut self, n: usize) -> std::result::Result<&[u8], String> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.buf.len());
        let end = end.ok_or(MISSING)?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn uint(&mut self, n: usize) -> std::result::Result<u64, String> {
        Ok(self
            .take(n)?
            .iter()
            .fold(0u64, |acc, &b| (acc << 8) | u64::from(b)))
    }

    fn value(&mut self, lua: &Lua) -> std::result::Result<Value, String> {
        let lerr = |e: mlua::Error| e.to_string();
        let tag = self.take(1)?[0];
        let num = |n: f64| Ok(Value::Number(n));
        match tag {
            0x00..=0x7f => num(f64::from(tag)),
            0xe0..=0xff => num(f64::from(tag as i8)),
            0xc0 => Ok(Value::Nil),
            0xc2 => Ok(Value::Boolean(false)),
            0xc3 => Ok(Value::Boolean(true)),
            0xcc => num(self.uint(1)? as f64),
            0xcd => num(self.uint(2)? as f64),
            0xce => num(self.uint(4)? as f64),
            0xcf => num(self.uint(8)? as f64),
            0xd0 => num(f64::from(self.uint(1)? as u8 as i8)),
            0xd1 => num(f64::from(self.uint(2)? as u16 as i16)),
            0xd2 => num(f64::from(self.uint(4)? as u32 as i32)),
            0xd3 => num(self.uint(8)? as i64 as f64),
            0xca => num(f64::from(f32::from_bits(self.uint(4)? as u32))),
            0xcb => num(f64::from_bits(self.uint(8)?)),
            0xa0..=0xbf | 0xd9 | 0xda | 0xdb | 0xc4 | 0xc5 | 0xc6 => {
                let len = match tag {
                    0xa0..=0xbf => usize::from(tag & 0x1f),
                    0xd9 | 0xc4 => self.uint(1)? as usize,
                    0xda | 0xc5 => self.uint(2)? as usize,
                    _ => self.uint(4)? as usize,
                };
                let s = self.take(len)?;
                Ok(Value::String(lua.create_string(s).map_err(lerr)?))
            }
            0x90..=0x9f | 0xdc | 0xdd => {
                let len = match tag {
                    0x90..=0x9f => usize::from(tag & 0x0f),
                    0xdc => self.uint(2)? as usize,
                    _ => self.uint(4)? as usize,
                };
                let t = lua.create_table().map_err(lerr)?;
                for i in 1..=len {
                    let v = self.value(lua)?;
                    t.raw_set(i, v).map_err(lerr)?;
                }
                Ok(Value::Table(t))
            }
            0x80..=0x8f | 0xde | 0xdf => {
                let len = match tag {
                    0x80..=0x8f => usize::from(tag & 0x0f),
                    0xde => self.uint(2)? as usize,
                    _ => self.uint(4)? as usize,
                };
                let t = lua.create_table().map_err(lerr)?;
                for _ in 0..len {
                    let k = self.value(lua)?;
                    let v = self.value(lua)?;
                    if !matches!(k, Value::Nil) {
                        t.raw_set(k, v).map_err(lerr)?;
                    }
                }
                Ok(Value::Table(t))
            }
            _ => Err("Bad data format in input.".into()),
        }
    }
}

// ---- bit (LuaBitOp) ------------------------------------------------------

fn tobit(v: &Value) -> i32 {
    let n = match v {
        Value::Integer(i) => *i as f64,
        Value::Number(n) => *n,
        Value::String(s) => s
            .to_str()
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0.0),
        _ => 0.0,
    };
    n.round().rem_euclid(4_294_967_296.0) as u64 as u32 as i32
}

fn bit_table(lua: &Lua) -> Result<Table> {
    let t = lua.create_table()?;
    let arg = |a: &Variadic<Value>, i: usize| a.get(i).map(tobit).unwrap_or(0);
    t.set(
        "tobit",
        lua.create_function(move |_, a: Variadic<Value>| Ok(arg(&a, 0)))?,
    )?;
    t.set(
        "bnot",
        lua.create_function(move |_, a: Variadic<Value>| Ok(!arg(&a, 0)))?,
    )?;
    t.set(
        "band",
        lua.create_function(|_, a: Variadic<Value>| Ok(a.iter().fold(-1i32, |x, v| x & tobit(v))))?,
    )?;
    t.set(
        "bor",
        lua.create_function(|_, a: Variadic<Value>| Ok(a.iter().fold(0i32, |x, v| x | tobit(v))))?,
    )?;
    t.set(
        "bxor",
        lua.create_function(|_, a: Variadic<Value>| Ok(a.iter().fold(0i32, |x, v| x ^ tobit(v))))?,
    )?;
    let shift = |f: fn(i32, u32) -> i32| {
        move |_: &Lua, a: Variadic<Value>| Ok(f(arg(&a, 0), (arg(&a, 1) & 31) as u32))
    };
    t.set(
        "lshift",
        lua.create_function(shift(|x, n| ((x as u32) << n) as i32))?,
    )?;
    t.set(
        "rshift",
        lua.create_function(shift(|x, n| ((x as u32) >> n) as i32))?,
    )?;
    t.set("arshift", lua.create_function(shift(|x, n| x >> n))?)?;
    t.set(
        "rol",
        lua.create_function(shift(|x, n| (x as u32).rotate_left(n) as i32))?,
    )?;
    t.set(
        "ror",
        lua.create_function(shift(|x, n| (x as u32).rotate_right(n) as i32))?,
    )?;
    t.set(
        "bswap",
        lua.create_function(move |_, a: Variadic<Value>| Ok(arg(&a, 0).swap_bytes()))?,
    )?;
    t.set(
        "tohex",
        lua.create_function(move |_, a: Variadic<Value>| {
            let x = arg(&a, 0) as u32;
            let n = if a.len() > 1 { arg(&a, 1) } else { 8 };
            let digits = n.unsigned_abs().min(8) as usize;
            let hex = if n < 0 {
                format!("{x:08X}")
            } else {
                format!("{x:08x}")
            };
            Ok(hex[8 - digits..].to_string())
        })?,
    )?;
    Ok(t)
}

/// The table of native functions handed to the prelude.
pub fn natives(lua: &Lua) -> Result<Table> {
    let n = lua.create_table()?;
    n.set("unwrap", lua.create_function(unwrap)?)?;
    n.set(
        "sha1hex",
        lua.create_function(|lua, args: Variadic<Value>| {
            if args.len() != 1 {
                return Err(raise(Raise::Plain("wrong number of arguments".into())));
            }
            let s = lua.coerce_string(args[0].clone())?;
            Ok(sha1_hex(
                &s.map(|s| s.as_bytes().to_vec()).unwrap_or_default(),
            ))
        })?,
    )?;
    n.set(
        "log",
        lua.create_function(|_, (level, msg): (i64, String)| {
            // Notice and warning, the reference server's default verbosity.
            if level >= 2 {
                eprintln!("script: {msg}");
            }
            Ok(())
        })?,
    )?;
    n.set(
        "setresp",
        lua.create_function(|_, v: i64| {
            super::set_resp(v as u8);
            Ok(())
        })?,
    )?;
    n.set("version", super::REFERENCE_VERSION)?;
    n.set("version_num", super::REFERENCE_VERSION_NUM)?;
    n.set("null", null())?;
    n.set(
        "cjson_encode",
        lua.create_function(|lua, v: Value| {
            let mut out = Vec::new();
            json_encode(&v, &mut out, 0).map_err(positioned)?;
            lua.create_string(&out)
        })?,
    )?;
    n.set(
        "cjson_decode",
        lua.create_function(|lua, s: Value| {
            let Value::String(s) = s else {
                return Err(positioned("bad argument #1 to 'decode' (string expected)"));
            };
            match serde_json::from_slice::<serde_json::Value>(&s.as_bytes()) {
                Ok(v) => json_to_lua(lua, v),
                Err(e) => Err(positioned(format!(
                    "Expected value but found invalid token at character {}",
                    e.column().max(1)
                ))),
            }
        })?,
    )?;
    n.set(
        "msgpack_pack",
        lua.create_function(|lua, args: Variadic<Value>| {
            if args.is_empty() {
                return Err(positioned("MessagePack pack needs input."));
            }
            let mut out = Vec::new();
            for v in args.iter() {
                mp_encode(v, &mut out, 0)?;
            }
            lua.create_string(&out)
        })?,
    )?;
    n.set(
        "msgpack_unpack",
        lua.create_function(|lua, s: Value| {
            let Value::String(s) = s else {
                return Err(positioned("MessagePack unpack needs a string."));
            };
            let bytes = s.as_bytes();
            let mut r = MpReader {
                buf: &bytes,
                pos: 0,
            };
            let mut out = Vec::new();
            while r.pos < bytes.len() {
                out.push(r.value(lua).map_err(positioned)?);
            }
            Ok(MultiValue::from_vec(out))
        })?,
    )?;
    n.set("bit", bit_table(lua)?)?;
    n.set("struct", super::structlib::table(lua)?)?;
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn g14_matches_c() {
        for (n, s) in [
            (3.0, "3"),
            (1.5, "1.5"),
            (0.1, "0.1"),
            (1e20, "1e+20"),
            (1e14, "1e+14"),
            (12345678901234.0, "12345678901234"),
            (-2.5, "-2.5"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1.0 / 3.0, "0.33333333333333"),
        ] {
            assert_eq!(fmt_g14(n), s);
        }
    }

    #[test]
    fn sha1() {
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(
            sha1_hex(b"hello"),
            "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d"
        );
    }
}
