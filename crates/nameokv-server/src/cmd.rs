//! Command parsing and execution.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nameokv_protocol::Frame;

use crate::VERSION;
use crate::db::{Db, Entry, Store, Value};

/// What the connection should do after a command.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Reply(Frame),
    /// Nothing to send (e.g. an empty inline line).
    Silent,
    /// Send the reply, then close the connection.
    Close(Frame),
}

type Args = [Vec<u8>];

pub fn execute(frame: Frame, db: &Db) -> Outcome {
    let args = match into_args(frame) {
        Ok(args) => args,
        Err(reply) => return Outcome::Reply(reply),
    };
    let Some(name) = args.first() else {
        return Outcome::Silent;
    };
    let name = name.to_ascii_uppercase();

    if name == b"QUIT" {
        return Outcome::Close(Frame::ok());
    }

    let mut store = db.lock();
    let s = &mut *store;
    let reply = match name.as_slice() {
        // connection
        b"PING" => ping(&args),
        b"ECHO" => arity(&args, 2, 2, |a| Frame::bulk(a[1].clone())),
        b"SELECT" => arity(&args, 2, 2, select),
        b"HELLO" => hello(&args),
        b"CLIENT" => client(&args),
        // server
        b"COMMAND" => command(&args),
        b"CONFIG" => config(&args),
        b"INFO" => info(s),
        b"DBSIZE" => arity(&args, 1, 1, |_| Frame::Integer(s.len() as i64)),
        b"FLUSHDB" | b"FLUSHALL" => {
            s.clear();
            Frame::ok()
        }
        // strings
        b"GET" => arity(&args, 2, 2, |a| get(s, &a[1])),
        b"SET" => set(s, &args),
        b"MGET" => arity(&args, 2, usize::MAX, |a| mget(s, &a[1..])),
        b"MSET" => mset(s, &args),
        b"APPEND" => arity(&args, 3, 3, |a| append(s, a)),
        b"STRLEN" => arity(&args, 2, 2, |a| strlen(s, &a[1])),
        b"INCR" => arity(&args, 2, 2, |a| incr_by(s, &a[1], 1)),
        b"DECR" => arity(&args, 2, 2, |a| incr_by(s, &a[1], -1)),
        b"INCRBY" => arity(&args, 3, 3, |a| match parse_i64(&a[2]) {
            Some(n) => incr_by(s, &a[1], n),
            None => not_integer(),
        }),
        b"DECRBY" => arity(&args, 3, 3, |a| {
            match parse_i64(&a[2]).and_then(i64::checked_neg) {
                Some(n) => incr_by(s, &a[1], n),
                None => not_integer(),
            }
        }),
        // keys
        b"DEL" | b"UNLINK" => arity(&args, 2, usize::MAX, |a| {
            Frame::Integer(a[1..].iter().filter(|k| s.remove(k)).count() as i64)
        }),
        b"EXISTS" => arity(&args, 2, usize::MAX, |a| {
            Frame::Integer(a[1..].iter().filter(|k| s.contains(k)).count() as i64)
        }),
        b"TYPE" => arity(&args, 2, 2, |a| {
            let name = s.get(&a[1]).map_or("none", |e| e.value.type_name());
            Frame::Simple(name.into())
        }),
        b"KEYS" => arity(&args, 2, 2, |a| {
            Frame::Array(s.keys(&a[1]).into_iter().map(Frame::Bulk).collect())
        }),
        b"EXPIRE" => arity(&args, 3, 3, |a| expire(s, a, 1000)),
        b"PEXPIRE" => arity(&args, 3, 3, |a| expire(s, a, 1)),
        b"TTL" => arity(&args, 2, 2, |a| ttl(s, &a[1], 1000)),
        b"PTTL" => arity(&args, 2, 2, |a| ttl(s, &a[1], 1)),
        b"PERSIST" => arity(&args, 2, 2, |a| persist(s, &a[1])),
        _ => Frame::error(format!(
            "ERR unknown command '{}', with args beginning with: {}",
            String::from_utf8_lossy(&args[0]),
            args[1..]
                .iter()
                .map(|a| format!("'{}' ", String::from_utf8_lossy(a)))
                .collect::<String>()
        )),
    };
    Outcome::Reply(reply)
}

fn into_args(frame: Frame) -> Result<Vec<Vec<u8>>, Frame> {
    let Frame::Array(items) = frame else {
        return Err(Frame::error(
            "ERR Protocol error: expected an array of bulk strings",
        ));
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::Bulk(b) => Ok(b),
            Frame::Simple(s) => Ok(s.into_bytes()),
            Frame::Integer(n) => Ok(n.to_string().into_bytes()),
            _ => Err(Frame::error(
                "ERR Protocol error: expected an array of bulk strings",
            )),
        })
        .collect()
}

/// Checks the argument count (including the command name) before running `f`.
fn arity(args: &Args, min: usize, max: usize, f: impl FnOnce(&Args) -> Frame) -> Frame {
    if args.len() < min || args.len() > max {
        wrong_args(&args[0])
    } else {
        f(args)
    }
}

fn wrong_args(name: &[u8]) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for '{}' command",
        String::from_utf8_lossy(name).to_lowercase()
    ))
}

fn syntax_error() -> Frame {
    Frame::error("ERR syntax error")
}

fn not_integer() -> Frame {
    Frame::error("ERR value is not an integer or out of range")
}

fn parse_i64(bytes: &[u8]) -> Option<i64> {
    // Reject forms like "+1", " 1" or "01" that Rust's parser would accept
    // but RESP servers treat as non-integers.
    let s = std::str::from_utf8(bytes).ok()?;
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
        || s == "-0"
    {
        return None;
    }
    s.parse().ok()
}

fn str_value(entry: &Entry) -> &[u8] {
    match &entry.value {
        Value::Str(b) => b,
    }
}

// ---- connection / server -------------------------------------------------

fn ping(args: &Args) -> Frame {
    match args.len() {
        1 => Frame::Simple("PONG".into()),
        2 => Frame::bulk(args[1].clone()),
        _ => wrong_args(&args[0]),
    }
}

fn select(args: &Args) -> Frame {
    match parse_i64(&args[1]) {
        Some(0) => Frame::ok(),
        Some(_) => Frame::error("ERR DB index is out of range"),
        None => not_integer(),
    }
}

fn hello(args: &Args) -> Frame {
    if let Some(proto) = args.get(1) {
        if proto.as_slice() != b"2" {
            return Frame::error("NOPROTO unsupported protocol version");
        }
    }
    let field = |k: &str, v: Frame| [Frame::bulk(k.as_bytes()), v];
    Frame::Array(
        [
            field("server", Frame::bulk("nameokv")),
            field("version", Frame::bulk(VERSION)),
            field("proto", Frame::Integer(2)),
            field("id", Frame::Integer(0)),
            field("mode", Frame::bulk("standalone")),
            field("role", Frame::bulk("master")),
            field("modules", Frame::Array(vec![])),
        ]
        .into_iter()
        .flatten()
        .collect(),
    )
}

fn client(args: &Args) -> Frame {
    let sub = args.get(1).map(|s| s.to_ascii_uppercase());
    match sub.as_deref() {
        Some(b"GETNAME") => Frame::Null,
        Some(b"ID") => Frame::Integer(0),
        Some(_) => Frame::ok(),
        None => wrong_args(&args[0]),
    }
}

fn command(args: &Args) -> Frame {
    let sub = args.get(1).map(|s| s.to_ascii_uppercase());
    match sub.as_deref() {
        Some(b"COUNT") => Frame::Integer(0),
        _ => Frame::Array(vec![]),
    }
}

fn config(args: &Args) -> Frame {
    let sub = args.get(1).map(|s| s.to_ascii_uppercase());
    match sub.as_deref() {
        Some(b"GET") => Frame::Array(vec![]),
        Some(_) => Frame::ok(),
        None => wrong_args(&args[0]),
    }
}

fn info(s: &Store) -> Frame {
    let text = format!(
        "# Server\r\n\
         nameokv_version:{VERSION}\r\n\
         redis_version:7.2.4\r\n\
         redis_mode:standalone\r\n\
         \r\n\
         # Keyspace\r\n\
         db0:keys={},expires={},avg_ttl=0\r\n",
        s.len(),
        s.expiring_count()
    );
    Frame::bulk(text)
}

// ---- strings -------------------------------------------------------------

fn get(s: &mut Store, key: &[u8]) -> Frame {
    match s.get(key) {
        Some(e) => Frame::bulk(str_value(e).to_vec()),
        None => Frame::Null,
    }
}

fn mget(s: &mut Store, keys: &Args) -> Frame {
    Frame::Array(keys.iter().map(|k| get(s, k)).collect())
}

fn mset(s: &mut Store, args: &Args) -> Frame {
    if args.len() < 3 || args.len() % 2 == 0 {
        return wrong_args(&args[0]);
    }
    for pair in args[1..].chunks_exact(2) {
        s.set(pair[0].clone(), Entry::new(Value::Str(pair[1].clone())));
    }
    Frame::ok()
}

fn append(s: &mut Store, args: &Args) -> Frame {
    let (key, extra) = (&args[1], &args[2]);
    match s.get(key) {
        Some(entry) => {
            let Value::Str(bytes) = &mut entry.value;
            bytes.extend_from_slice(extra);
            Frame::Integer(bytes.len() as i64)
        }
        None => {
            s.set(key.clone(), Entry::new(Value::Str(extra.clone())));
            Frame::Integer(extra.len() as i64)
        }
    }
}

fn strlen(s: &mut Store, key: &[u8]) -> Frame {
    Frame::Integer(s.get(key).map_or(0, |e| str_value(e).len()) as i64)
}

fn incr_by(s: &mut Store, key: &[u8], delta: i64) -> Frame {
    let (current, expires_at) = match s.get(key) {
        Some(entry) => match parse_i64(str_value(entry)) {
            Some(n) => (n, entry.expires_at()),
            None => return not_integer(),
        },
        None => (0, None),
    };
    let Some(next) = current.checked_add(delta) else {
        return Frame::error("ERR increment or decrement would overflow");
    };
    s.set(
        key.to_vec(),
        Entry::with_expiry(Value::Str(next.to_string().into_bytes()), expires_at),
    );
    Frame::Integer(next)
}

/// `SET key value [NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ts-ms|KEEPTTL]`
fn set(s: &mut Store, args: &Args) -> Frame {
    if args.len() < 3 {
        return wrong_args(&args[0]);
    }
    let (key, value) = (&args[1], &args[2]);
    let (mut nx, mut xx, mut get_old, mut keep_ttl) = (false, false, false, false);
    let mut expires_at: Option<Instant> = None;

    let mut i = 3;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GET" => get_old = true,
            b"KEEPTTL" => keep_ttl = true,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                i += 1;
                if expires_at.is_some() {
                    return syntax_error();
                }
                let Some(raw) = args.get(i) else {
                    return syntax_error();
                };
                let Some(n) = parse_i64(raw) else {
                    return not_integer();
                };
                if n <= 0 {
                    return Frame::error("ERR invalid expire time in 'set' command");
                }
                let n = n as u64;
                expires_at = Some(match opt.as_slice() {
                    b"EX" => deadline_in(Duration::from_secs(n)),
                    b"PX" => deadline_in(Duration::from_millis(n)),
                    b"EXAT" => instant_from_unix(Duration::from_secs(n)),
                    _ => instant_from_unix(Duration::from_millis(n)),
                });
            }
            _ => return syntax_error(),
        }
        i += 1;
    }
    if (nx && xx) || (keep_ttl && expires_at.is_some()) {
        return syntax_error();
    }

    let (exists, old_value, old_expiry) = match s.get(key) {
        Some(e) => (true, get_old.then(|| str_value(e).to_vec()), e.expires_at()),
        None => (false, None, None),
    };
    let old_reply = || old_value.clone().map_or(Frame::Null, Frame::Bulk);

    if (nx && exists) || (xx && !exists) {
        return if get_old { old_reply() } else { Frame::Null };
    }
    let expiry = if keep_ttl { old_expiry } else { expires_at };
    s.set(
        key.clone(),
        Entry::with_expiry(Value::Str(value.clone()), expiry),
    );
    if get_old { old_reply() } else { Frame::ok() }
}

// ---- expiry --------------------------------------------------------------

fn deadline_in(d: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(d)
        .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 24 * 3600))
}

fn instant_from_unix(at: Duration) -> Instant {
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    match at.checked_sub(now_unix) {
        Some(ahead) => deadline_in(ahead),
        None => Instant::now(), // already in the past: expires immediately
    }
}

/// `EXPIRE`/`PEXPIRE`; `unit_ms` is 1000 for seconds and 1 for milliseconds.
fn expire(s: &mut Store, args: &Args, unit_ms: i64) -> Frame {
    let Some(n) = parse_i64(&args[2]) else {
        return not_integer();
    };
    let Some(ms) = n.checked_mul(unit_ms) else {
        return Frame::error("ERR invalid expire time in 'expire' command");
    };
    if ms <= 0 {
        return Frame::Integer(s.remove(&args[1]) as i64);
    }
    let at = deadline_in(Duration::from_millis(ms as u64));
    Frame::Integer(s.set_expiry(&args[1], Some(at)) as i64)
}

/// `TTL`/`PTTL`: -2 if missing, -1 if no TTL, otherwise time left.
fn ttl(s: &mut Store, key: &[u8], unit_ms: u128) -> Frame {
    match s.get(key) {
        None => Frame::Integer(-2),
        Some(e) => match e.expires_at() {
            None => Frame::Integer(-1),
            Some(at) => {
                let left = at.saturating_duration_since(Instant::now()).as_millis();
                // Round to the nearest unit, like the reference implementation.
                Frame::Integer(((left + unit_ms / 2) / unit_ms) as i64)
            }
        },
    }
}

fn persist(s: &mut Store, key: &[u8]) -> Frame {
    let had_ttl = s.get(key).is_some_and(|e| e.expires_at().is_some());
    if had_ttl {
        s.set_expiry(key, None);
    }
    Frame::Integer(had_ttl as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(db: &Db, parts: &[&str]) -> Frame {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match execute(frame, db) {
            Outcome::Reply(f) | Outcome::Close(f) => f,
            Outcome::Silent => panic!("no reply"),
        }
    }

    fn bulk(s: &str) -> Frame {
        Frame::bulk(s.as_bytes())
    }

    #[test]
    fn set_and_get() {
        let db = Db::new();
        assert_eq!(run(&db, &["SET", "k", "v"]), Frame::ok());
        assert_eq!(run(&db, &["get", "k"]), bulk("v"));
        assert_eq!(run(&db, &["GET", "missing"]), Frame::Null);
    }

    #[test]
    fn set_options() {
        let db = Db::new();
        assert_eq!(run(&db, &["SET", "k", "1", "XX"]), Frame::Null);
        assert_eq!(run(&db, &["SET", "k", "1", "NX"]), Frame::ok());
        assert_eq!(run(&db, &["SET", "k", "2", "NX"]), Frame::Null);
        assert_eq!(run(&db, &["SET", "k", "3", "GET"]), bulk("1"));
        assert_eq!(run(&db, &["SET", "k", "4", "EX", "100"]), Frame::ok());
        assert_eq!(run(&db, &["TTL", "k"]), Frame::Integer(100));
        assert_eq!(run(&db, &["SET", "k", "5", "KEEPTTL"]), Frame::ok());
        assert_eq!(run(&db, &["TTL", "k"]), Frame::Integer(100));
        assert_eq!(run(&db, &["SET", "k", "6"]), Frame::ok());
        assert_eq!(run(&db, &["TTL", "k"]), Frame::Integer(-1));
        assert_eq!(run(&db, &["SET", "k", "v", "NX", "XX"]), syntax_error());
        assert!(run(&db, &["SET", "k", "v", "EX", "0"]).is_error());
        assert_eq!(run(&db, &["SET", "k", "v", "EX"]), syntax_error());
        assert_eq!(run(&db, &["SET", "k", "v", "BOGUS"]), syntax_error());
    }

    #[test]
    fn counters() {
        let db = Db::new();
        assert_eq!(run(&db, &["INCR", "n"]), Frame::Integer(1));
        assert_eq!(run(&db, &["INCRBY", "n", "41"]), Frame::Integer(42));
        assert_eq!(run(&db, &["DECRBY", "n", "2"]), Frame::Integer(40));
        assert_eq!(run(&db, &["DECR", "n"]), Frame::Integer(39));
        run(&db, &["SET", "s", "abc"]);
        assert_eq!(run(&db, &["INCR", "s"]), not_integer());
        run(&db, &["SET", "max", &i64::MAX.to_string()]);
        assert!(run(&db, &["INCR", "max"]).is_error());
    }

    #[test]
    fn keys_and_expiry() {
        let db = Db::new();
        run(&db, &["MSET", "user:1", "a", "user:2", "b", "other", "c"]);
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(3));
        assert_eq!(
            run(&db, &["MGET", "user:1", "nope", "other"]),
            Frame::Array(vec![bulk("a"), Frame::Null, bulk("c")])
        );
        let Frame::Array(mut keys) = run(&db, &["KEYS", "user:*"]) else {
            panic!()
        };
        keys.sort_by_key(|f| f.to_bytes());
        assert_eq!(keys, vec![bulk("user:1"), bulk("user:2")]);
        assert_eq!(
            run(&db, &["EXISTS", "user:1", "user:1", "x"]),
            Frame::Integer(2)
        );
        assert_eq!(run(&db, &["EXPIRE", "other", "10"]), Frame::Integer(1));
        assert_eq!(run(&db, &["PERSIST", "other"]), Frame::Integer(1));
        assert_eq!(run(&db, &["TTL", "other"]), Frame::Integer(-1));
        assert_eq!(run(&db, &["EXPIRE", "other", "0"]), Frame::Integer(1));
        assert_eq!(run(&db, &["TTL", "other"]), Frame::Integer(-2));
        assert_eq!(
            run(&db, &["DEL", "user:1", "user:2", "x"]),
            Frame::Integer(2)
        );
        assert_eq!(run(&db, &["TYPE", "user:1"]), Frame::Simple("none".into()));
    }

    #[test]
    fn strings_misc() {
        let db = Db::new();
        assert_eq!(run(&db, &["APPEND", "a", "foo"]), Frame::Integer(3));
        assert_eq!(run(&db, &["APPEND", "a", "bar"]), Frame::Integer(6));
        assert_eq!(run(&db, &["STRLEN", "a"]), Frame::Integer(6));
        assert_eq!(run(&db, &["TYPE", "a"]), Frame::Simple("string".into()));
    }

    #[test]
    fn errors_and_connection() {
        let db = Db::new();
        assert_eq!(run(&db, &["PING"]), Frame::Simple("PONG".into()));
        assert_eq!(run(&db, &["PING", "hi"]), bulk("hi"));
        assert_eq!(run(&db, &["GET"]), wrong_args(b"GET"));
        assert!(run(&db, &["NOPE"]).is_error());
        assert_eq!(
            execute(Frame::Array(vec![bulk("QUIT")]), &db),
            Outcome::Close(Frame::ok())
        );
        assert_eq!(execute(Frame::Array(vec![]), &db), Outcome::Silent);
    }

    #[test]
    fn integer_parsing_is_strict() {
        assert_eq!(parse_i64(b"42"), Some(42));
        assert_eq!(parse_i64(b"-7"), Some(-7));
        assert_eq!(parse_i64(b"0"), Some(0));
        for bad in ["", "+1", " 1", "01", "-0", "1.5", "abc", "-"] {
            assert_eq!(parse_i64(bad.as_bytes()), None, "{bad:?}");
        }
    }

    trait IsError {
        fn is_error(&self) -> bool;
    }
    impl IsError for Frame {
        fn is_error(&self) -> bool {
            matches!(self, Frame::Error(_))
        }
    }
}
