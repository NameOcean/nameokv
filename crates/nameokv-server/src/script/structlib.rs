//! The `struct` library scripts can use: `struct.pack`, `struct.unpack` and
//! `struct.size`, with the classic format letters.
//!
//! Format: `>` big endian, `<` and `=` little endian, `!n` aligns fields to
//! at most `n` bytes (`!` alone: 8), `x` a zero byte, `b`/`B` 8-bit,
//! `h`/`H` 16-bit, `l`/`L` and `T` 64-bit, `i`/`I` with an optional byte
//! count (default 4), `f` float, `d` double, `s` a zero-terminated string,
//! `cn` an n-byte string (`c0` in `pack` takes the string's length, in
//! `unpack` the preceding number). Spaces are ignored.

use mlua::{Lua, MultiValue, Result, Table, Value, Variadic};

use super::libs::{Raise, raise};

fn fail(msg: impl Into<String>) -> mlua::Error {
    raise(Raise::Positioned(msg.into()))
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Item {
    Pad,
    Int { size: usize, signed: bool },
    Float,
    Double,
    ZString,
    Chars(usize),
}

impl Item {
    fn size(self) -> usize {
        match self {
            Item::Pad => 1,
            Item::Int { size, .. } => size,
            Item::Float => 4,
            Item::Double => 8,
            Item::ZString => 0,
            Item::Chars(n) => n,
        }
    }
}

struct Format<'a> {
    fmt: &'a [u8],
    pos: usize,
    little: bool,
    align: usize,
}

impl<'a> Format<'a> {
    fn new(fmt: &'a [u8]) -> Self {
        Format {
            fmt,
            pos: 0,
            little: true,
            align: 1,
        }
    }

    fn number(&mut self) -> Option<usize> {
        let start = self.pos;
        while self.pos < self.fmt.len() && self.fmt[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        std::str::from_utf8(&self.fmt[start..self.pos])
            .ok()?
            .parse()
            .ok()
    }

    /// The next item, after applying any option letters.
    fn next(&mut self) -> Result<Option<Item>> {
        while self.pos < self.fmt.len() {
            let c = self.fmt[self.pos];
            self.pos += 1;
            let item = match c {
                b' ' => continue,
                b'>' => {
                    self.little = false;
                    continue;
                }
                b'<' | b'=' => {
                    self.little = true;
                    continue;
                }
                b'!' => {
                    let n = self.number().unwrap_or(8);
                    if !n.is_power_of_two() {
                        return Err(fail(format!("alignment {n} is not a power of 2")));
                    }
                    self.align = n;
                    continue;
                }
                b'x' => Item::Pad,
                b'b' | b'B' => Item::Int {
                    size: 1,
                    signed: c == b'b',
                },
                b'h' | b'H' => Item::Int {
                    size: 2,
                    signed: c == b'h',
                },
                b'l' | b'L' => Item::Int {
                    size: 8,
                    signed: c == b'l',
                },
                b'T' => Item::Int {
                    size: 8,
                    signed: false,
                },
                b'i' | b'I' => {
                    let size = self.number().unwrap_or(4);
                    if size == 0 || size > 8 {
                        return Err(fail(format!(
                            "integral size {size} is larger than limit of 8"
                        )));
                    }
                    Item::Int {
                        size,
                        signed: c == b'i',
                    }
                }
                b'f' => Item::Float,
                b'd' => Item::Double,
                b's' => Item::ZString,
                b'c' => Item::Chars(self.number().unwrap_or(1)),
                other => {
                    return Err(fail(format!("invalid format option '{}'", other as char)));
                }
            };
            return Ok(Some(item));
        }
        Ok(None)
    }

    /// Padding needed before `item` at offset `at`.
    fn padding(&self, item: Item, at: usize) -> usize {
        let size = match item {
            Item::Int { size, .. } => size,
            Item::Float => 4,
            Item::Double => 8,
            _ => return 0,
        };
        let a = size.min(self.align);
        if a <= 1 || !a.is_power_of_two() {
            0
        } else {
            (a - at % a) % a
        }
    }
}

fn put_int(out: &mut Vec<u8>, n: u64, size: usize, little: bool) {
    let bytes = n.to_le_bytes();
    if little {
        out.extend_from_slice(&bytes[..size]);
    } else {
        out.extend(bytes[..size].iter().rev());
    }
}

fn get_int(buf: &[u8], size: usize, little: bool, signed: bool) -> i64 {
    let mut n: u64 = 0;
    for i in 0..size {
        let b = if little { buf[size - 1 - i] } else { buf[i] };
        n = (n << 8) | b as u64;
    }
    if signed && size < 8 && n >> (size * 8 - 1) & 1 == 1 {
        n |= u64::MAX << (size * 8);
    }
    n as i64
}

fn as_number(v: Option<&Value>, arg: usize) -> Result<f64> {
    match v {
        Some(Value::Integer(i)) => Ok(*i as f64),
        Some(Value::Number(n)) => Ok(*n),
        Some(Value::String(s)) => s
            .to_str()
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .ok_or_else(|| {
                fail(format!(
                    "bad argument #{arg} to 'pack' (number expected, got string)"
                ))
            }),
        other => Err(fail(format!(
            "bad argument #{arg} to 'pack' (number expected, got {})",
            other.map_or("no value", Value::type_name)
        ))),
    }
}

fn as_bytes(v: Option<&Value>, arg: usize) -> Result<Vec<u8>> {
    match v {
        Some(Value::String(s)) => Ok(s.as_bytes().to_vec()),
        Some(Value::Integer(i)) => Ok(i.to_string().into_bytes()),
        Some(Value::Number(n)) => Ok(super::libs::fmt_g14(*n).into_bytes()),
        other => Err(fail(format!(
            "bad argument #{arg} to 'pack' (string expected, got {})",
            other.map_or("no value", Value::type_name)
        ))),
    }
}

fn pack(lua: &Lua, args: Variadic<Value>) -> Result<mlua::String> {
    let fmt = as_bytes(args.first(), 1)?;
    let mut f = Format::new(&fmt);
    let mut out = Vec::new();
    let mut arg = 1;
    while let Some(item) = f.next()? {
        let pad = f.padding(item, out.len());
        out.resize(out.len() + pad, 0);
        match item {
            Item::Pad => out.push(0),
            Item::Int { size, .. } => {
                let n = as_number(args.get(arg), arg + 1)?;
                arg += 1;
                let n = if n < 0.0 { n as i64 as u64 } else { n as u64 };
                put_int(&mut out, n, size, f.little);
            }
            Item::Float => {
                let n = as_number(args.get(arg), arg + 1)? as f32;
                arg += 1;
                put_int(&mut out, n.to_bits() as u64, 4, f.little);
            }
            Item::Double => {
                let n = as_number(args.get(arg), arg + 1)?;
                arg += 1;
                put_int(&mut out, n.to_bits(), 8, f.little);
            }
            Item::ZString => {
                let s = as_bytes(args.get(arg), arg + 1)?;
                arg += 1;
                if s.contains(&0) {
                    return Err(fail(format!(
                        "bad argument #{} to 'pack' (string contains zeros)",
                        arg
                    )));
                }
                out.extend_from_slice(&s);
                out.push(0);
            }
            Item::Chars(n) => {
                let s = as_bytes(args.get(arg), arg + 1)?;
                arg += 1;
                let n = if n == 0 { s.len() } else { n };
                if s.len() < n {
                    return Err(fail(format!(
                        "bad argument #{arg} to 'pack' (string too short)"
                    )));
                }
                out.extend_from_slice(&s[..n]);
            }
        }
    }
    lua.create_string(&out)
}

fn unpack(
    lua: &Lua,
    (fmt, data, init): (mlua::String, mlua::String, Option<i64>),
) -> Result<MultiValue> {
    let fmt = fmt.as_bytes().to_vec();
    let data = data.as_bytes().to_vec();
    let mut f = Format::new(&fmt);
    let mut pos = match init.unwrap_or(1) {
        i if i >= 1 => (i - 1) as usize,
        _ => return Err(fail("offset must be 1 or greater")),
    };
    let mut out: Vec<Value> = Vec::new();
    let too_short = || fail("data string too short");
    while let Some(item) = f.next()? {
        pos += f.padding(item, pos);
        let size = match item {
            Item::Chars(0) => match out.pop() {
                Some(Value::Integer(n)) if n >= 0 => n as usize,
                Some(Value::Number(n)) if n >= 0.0 => n as usize,
                _ => return Err(fail("format 'c0' needs a previous size")),
            },
            other => other.size(),
        };
        if pos + size > data.len() {
            return Err(too_short());
        }
        let field = &data[pos..pos + size];
        match item {
            Item::Pad => {}
            Item::Int { size, signed } => {
                let n = get_int(field, size, f.little, signed);
                out.push(if !signed && n < 0 {
                    Value::Number(n as u64 as f64)
                } else {
                    Value::Integer(n)
                });
            }
            Item::Float => {
                let bits = get_int(field, 4, f.little, false) as u32;
                out.push(Value::Number(f32::from_bits(bits) as f64));
            }
            Item::Double => {
                let bits = get_int(field, 8, f.little, false) as u64;
                out.push(Value::Number(f64::from_bits(bits)));
            }
            Item::ZString => {
                let Some(end) = data[pos..].iter().position(|&b| b == 0) else {
                    return Err(fail("unfinished string in data"));
                };
                out.push(Value::String(lua.create_string(&data[pos..pos + end])?));
                pos += end + 1;
                continue;
            }
            Item::Chars(_) => out.push(Value::String(lua.create_string(field)?)),
        }
        pos += size;
    }
    out.push(Value::Integer(pos as i64 + 1));
    Ok(MultiValue::from_vec(out))
}

fn size(_: &Lua, fmt: mlua::String) -> Result<i64> {
    let fmt = fmt.as_bytes().to_vec();
    let mut f = Format::new(&fmt);
    let mut total = 0;
    while let Some(item) = f.next()? {
        match item {
            Item::ZString | Item::Chars(0) => {
                return Err(fail("options 'c0' - 's' have undefined sizes"));
            }
            other => {
                total += f.padding(other, total) + other.size();
            }
        }
    }
    Ok(total as i64)
}

pub fn table(lua: &Lua) -> Result<Table> {
    let t = lua.create_table()?;
    t.set("pack", lua.create_function(pack)?)?;
    t.set("unpack", lua.create_function(unpack)?)?;
    t.set("size", lua.create_function(size)?)?;
    Ok(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let lua = Lua::new();
        lua.globals().set("struct", table(&lua).unwrap()).unwrap();
        let ok: bool = lua
            .load(
                r#"
                local s = struct.pack('>i2Bc3sd', -2, 200, 'abc', 'zz', 1.5)
                local a, b, c, d, e, nxt = struct.unpack('>i2Bc3sd', s)
                assert(a == -2 and b == 200 and c == 'abc' and d == 'zz' and e == 1.5, 'values')
                assert(nxt == #s + 1, 'next')
                assert(struct.size('>!4bi') == 8, 'aligned size')
                assert(struct.pack('<H', 1) == '\1\0' and struct.pack('>H', 1) == '\0\1', 'endian')
                local n, str = struct.unpack('Bc0', struct.pack('Bc0', 3, 'xyz'))
                assert(n == 'xyz', 'c0: ' .. tostring(n))
                return true
                "#,
            )
            .eval()
            .unwrap();
        assert!(ok);
    }
}
