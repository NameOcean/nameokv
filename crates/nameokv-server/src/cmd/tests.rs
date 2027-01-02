//! Command-level tests (no sockets).

use super::*;

/// Runs one command on a throwaway connection.
fn run(db: &Db, parts: &[&str]) -> Frame {
    let (mut client, _inbox) = Client::new(db.hub().clone());
    run_as(db, &mut client, parts)
}

/// The reply as the client sees it: RESP2 shapes unless the connection
/// switched to RESP3 with `HELLO 3`.
fn run_as(db: &Db, client: &mut Client, parts: &[&str]) -> Frame {
    let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
    let reply = match execute(frame, db, client) {
        Outcome::Reply(f) | Outcome::Close(f) => f,
        Outcome::Replies(fs) => Frame::Array(fs),
        Outcome::Silent => panic!("no reply"),
        Outcome::Block(_) => panic!("blocked"),
    };
    if client.resp3() {
        reply
    } else {
        reply.into_resp2()
    }
}

/// `execute` on a throwaway connection, returning the raw outcome.
fn exec(db: &Db, frame: Frame) -> Outcome {
    let (mut client, _inbox) = Client::new(db.hub().clone());
    execute(frame, db, &mut client)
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
fn expire_options() {
    let db = Db::new();
    let int = |parts: &[&str], n: i64| assert_eq!(run(&db, parts), Frame::Integer(n), "{parts:?}");
    for (cmd, ttl, unit) in [("EXPIRE", "TTL", 1), ("PEXPIRE", "TTL", 1000)] {
        let t = |secs: i64| (secs * unit).to_string();
        run(&db, &["SET", "k", "v"]);
        // Without a TTL: as if it were infinite.
        int(&[cmd, "k", &t(100), "XX"], 0);
        int(&[cmd, "k", &t(100), "GT"], 0);
        int(&[cmd, "k", &t(100), "XX", "LT"], 0);
        int(&[ttl, "k"], -1);
        int(&[cmd, "k", &t(100), "LT"], 1);
        int(&[ttl, "k"], 100);
        // With one.
        int(&[cmd, "k", &t(200), "nx"], 0);
        int(&[cmd, "k", &t(200), "lt"], 0);
        int(&[cmd, "k", &t(50), "gt"], 0);
        int(&[ttl, "k"], 100);
        int(&[cmd, "k", &t(200), "XX", "GT"], 1);
        int(&[ttl, "k"], 200);
        int(&[cmd, "k", &t(150), "LT", "XX", "LT"], 1);
        int(&[ttl, "k"], 150);
        int(&[cmd, "k", &t(300), "XX"], 1);
        int(&[ttl, "k"], 300);
        run(&db, &["PERSIST", "k"]);
        int(&[cmd, "k", &t(100), "NX"], 1);
        int(&[ttl, "k"], 100);
        // A time in the past deletes the key, if the condition is met.
        int(&[cmd, "k", "-1", "NX"], 0);
        int(&[cmd, "k", "-1", "GT"], 0);
        int(&["EXISTS", "k"], 1);
        int(&[cmd, "k", "-1", "LT"], 1);
        int(&["EXISTS", "k"], 0);
        for option in ["NX", "XX", "GT", "LT"] {
            int(&[cmd, "k", &t(100), option], 0);
        }
    }

    // The same absolute deadline is neither greater nor less.
    let at = (crate::clock::unix_now().as_secs() + 1000) as i64;
    for (cmd, read, unit) in [
        ("EXPIREAT", "EXPIRETIME", 1),
        ("PEXPIREAT", "PEXPIRETIME", 1000),
    ] {
        let t = |secs: i64| ((at + secs) * unit).to_string();
        run(&db, &["SET", "k", "v"]);
        int(&[cmd, "k", &t(0), "GT"], 0);
        int(&[cmd, "k", &t(0), "NX"], 1);
        int(&[cmd, "k", &t(5), "NX"], 0);
        for _ in 0..200 {
            int(&[cmd, "k", &t(0), "GT"], 0);
            int(&[cmd, "k", &t(0), "LT"], 0);
        }
        int(&[cmd, "k", &t(5), "GT"], 1);
        int(&[read, "k"], (at + 5) * unit);
        int(&[cmd, "k", &t(1), "LT"], 1);
        int(&[read, "k"], (at + 1) * unit);
        int(&[cmd, "k", "1", "GT"], 0);
        int(&[cmd, "k", "1", "XX"], 1);
        int(&["EXISTS", "k"], 0);
    }
}

#[test]
fn expire_errors() {
    let db = Db::new();
    run(&db, &["SET", "k", "v"]);
    for cmd in ["EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"] {
        let err = |rest: &[&str], msg: &str| {
            let parts = [&[cmd, "k"], rest].concat();
            assert_eq!(run(&db, &parts), Frame::error(msg), "{parts:?}");
        };
        let nx = "ERR NX and XX, GT or LT options at the same time are not compatible";
        err(&["100", "NX", "XX"], nx);
        err(&["100", "GT", "NX"], nx);
        err(&["100", "NX", "LT"], nx);
        err(&["100", "NX", "GT", "LT"], nx);
        err(
            &["100", "GT", "XX", "LT"],
            "ERR GT and LT options at the same time are not compatible",
        );
        err(&["100", "Bogus"], "ERR Unsupported option Bogus");
        // The options are checked before the time.
        err(&["abc", "NX", "XX"], nx);
        assert_eq!(run(&db, &[cmd, "k", "abc", "NX"]), not_integer());
        assert_eq!(run(&db, &[cmd, "k"]), wrong_args(cmd.as_bytes()));
        let max = i64::MAX.to_string();
        if cmd != "PEXPIREAT" {
            err(
                &[&max, "NX"],
                &format!(
                    "ERR invalid expire time in '{}' command",
                    cmd.to_lowercase()
                ),
            );
        }
    }
    assert_eq!(run(&db, &["TTL", "k"]), Frame::Integer(-1));
}

#[test]
fn unmet_expire_is_not_a_write() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    let mut exec_after = |touch: &[&str]| {
        run(&db, &["SET", "k", "v", "EX", "100"]);
        run_as(&db, &mut c, &["WATCH", "k"]);
        run(&db, touch);
        run_as(&db, &mut c, &["MULTI"]);
        run_as(&db, &mut c, &["PING"]);
        run_as(&db, &mut c, &["EXEC"])
    };
    let ran = Frame::Array(vec![Frame::Simple("PONG".into())]);
    assert_eq!(exec_after(&["EXPIRE", "k", "200", "NX"]), ran);
    assert_eq!(exec_after(&["EXPIRE", "k", "50", "GT"]), ran);
    assert_ne!(exec_after(&["EXPIRE", "k", "200", "GT"]), ran);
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
        exec(&db, Frame::Array(vec![bulk("QUIT")])),
        Outcome::Close(Frame::ok())
    );
    assert_eq!(exec(&db, Frame::Array(vec![])), Outcome::Silent);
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

fn ints(v: &[i64]) -> Frame {
    Frame::Array(v.iter().map(|n| Frame::Integer(*n)).collect())
}

fn bulks(v: &[&str]) -> Frame {
    Frame::Array(v.iter().map(|s| bulk(s)).collect())
}

/// Sorts an array reply so unordered types (hash/set) compare stably.
fn sorted(f: Frame) -> Frame {
    let Frame::Array(mut items) = f else {
        panic!("not an array: {f:?}")
    };
    items.sort_by_key(|f| f.to_bytes());
    Frame::Array(items)
}

#[test]
fn wrong_type_is_reported() {
    let db = Db::new();
    run(&db, &["SET", "s", "x"]);
    run(&db, &["LPUSH", "l", "x"]);
    for cmd in [
        vec!["HGET", "s", "f"],
        vec!["LPUSH", "s", "a"],
        vec!["SADD", "l", "a"],
        vec!["ZADD", "s", "1", "a"],
        vec!["GET", "l"],
        vec!["INCR", "l"],
        vec!["SET", "l", "v", "GET"],
    ] {
        assert_eq!(run(&db, &cmd), wrong_type(), "{cmd:?}");
    }
    // MGET reads non-strings as nil; SET overwrites any type.
    assert_eq!(
        run(&db, &["MGET", "l", "s"]),
        Frame::Array(vec![Frame::Null, bulk("x")])
    );
    assert_eq!(run(&db, &["SET", "l", "now-a-string"]), Frame::ok());
    assert_eq!(run(&db, &["TYPE", "l"]), Frame::Simple("string".into()));
}

#[test]
fn hsetex_without_field_ttls() {
    let db = Db::new();
    let set = |args: &[&str]| run(&db, args);
    assert_eq!(
        set(&["HSETEX", "h", "KEEPTTL", "FIELDS", "2", "a", "1", "b", "2"]),
        Frame::Integer(1)
    );
    assert_eq!(
        set(&["HSETEX", "h", "FNX", "FIELDS", "1", "a", "9"]),
        Frame::Integer(0)
    );
    assert_eq!(
        set(&["HSETEX", "h", "FXX", "FIELDS", "1", "a", "9"]),
        Frame::Integer(1)
    );
    assert_eq!(
        set(&["HSETEX", "h", "FXX", "FIELDS", "1", "zz", "9"]),
        Frame::Integer(0)
    );
    assert_eq!(run(&db, &["HGET", "h", "a"]), bulk("9"));
    assert_eq!(run(&db, &["HLEN", "h"]), Frame::Integer(2));
    assert_eq!(
        set(&["HSETEX", "h", "FIELDS", "2", "a", "1"]),
        Frame::error("ERR wrong number of arguments")
    );
    assert_eq!(
        set(&["HSETEX", "h", "BOGUS", "FIELDS", "1", "a", "1"]),
        Frame::error("ERR unknown argument: BOGUS")
    );
}

#[test]
fn hash_field_ttls() {
    let db = Db::new();
    let ints = |v: &[i64]| Frame::Array(v.iter().map(|&n| Frame::Integer(n)).collect());
    run(&db, &["HSET", "h", "a", "1", "b", "2", "c", "3"]);
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "100", "FIELDS", "2", "a", "x"]),
        ints(&[1, -2])
    );
    let encoding = run(&db, &["OBJECT", "ENCODING", "h"]);
    assert!(
        encoding == bulk("listpackex") || encoding == bulk("hashtable"),
        "{encoding:?}"
    );
    assert_eq!(
        run(&db, &["HTTL", "h", "FIELDS", "3", "a", "b", "x"]),
        ints(&[100, -1, -2])
    );
    assert_eq!(
        run(&db, &["HEXPIRE", "nokey", "100", "FIELDS", "2", "a", "b"]),
        ints(&[-2, -2])
    );
    // Conditions; no deadline counts as an infinite one.
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "50", "NX", "FIELDS", "2", "a", "b"]),
        ints(&[0, 1])
    );
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "200", "GT", "FIELDS", "2", "a", "c"]),
        ints(&[1, 0])
    );
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "10", "LT", "FIELDS", "1", "c"]),
        ints(&[1])
    );
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "10", "XX", "GT", "FIELDS", "1", "c"]),
        Frame::error("ERR Multiple condition flags specified")
    );
    // HSET drops a deadline, HINCRBY keeps it.
    run(&db, &["HSET", "h", "c", "4"]);
    run(&db, &["HINCRBY", "h", "a", "1"]);
    assert_eq!(
        run(&db, &["HTTL", "h", "FIELDS", "2", "a", "c"]),
        ints(&[200, -1])
    );
    assert_eq!(
        run(&db, &["HPERSIST", "h", "FIELDS", "3", "a", "c", "x"]),
        ints(&[1, -1, -2])
    );
    // A deadline already past deletes, and the key with the last field.
    assert_eq!(
        run(&db, &["HPEXPIREAT", "h", "1", "FIELDS", "3", "a", "b", "c"]),
        ints(&[2, 2, 2])
    );
    assert_eq!(run(&db, &["EXISTS", "h"]), Frame::Integer(0));
    assert_eq!(
        run(
            &db,
            &["HPEXPIREAT", "h", "70368744177664", "FIELDS", "1", "a"]
        ),
        Frame::error("ERR invalid expire time in 'hpexpireat' command")
    );
    assert_eq!(
        run(&db, &["HEXPIRE", "h", "-1", "FIELDS", "1", "a"]),
        Frame::error("ERR invalid expire time, must be >= 0")
    );

    // HSETEX with a deadline, KEEPTTL, and without (drops it).
    assert_eq!(
        run(
            &db,
            &[
                "HSETEX", "h", "EX", "100", "FIELDS", "2", "a", "1", "b", "2"
            ]
        ),
        Frame::Integer(1)
    );
    run(&db, &["HSETEX", "h", "FIELDS", "1", "a", "9"]);
    run(&db, &["HSETEX", "h", "KEEPTTL", "FIELDS", "1", "b", "9"]);
    assert_eq!(
        run(&db, &["HTTL", "h", "FIELDS", "2", "a", "b"]),
        ints(&[-1, 100])
    );
    // HGETEX sets, drops, and deletes with a past deadline.
    assert_eq!(
        run(&db, &["HGETEX", "h", "PX", "5000", "FIELDS", "1", "a"]),
        Frame::Array(vec![bulk("9")])
    );
    assert!(matches!(
        run(&db, &["HPTTL", "h", "FIELDS", "1", "a"]),
        Frame::Array(v) if matches!(v[0], Frame::Integer(4900..=5000))
    ));
    run(&db, &["HGETEX", "h", "PERSIST", "FIELDS", "1", "a"]);
    assert_eq!(run(&db, &["HTTL", "h", "FIELDS", "1", "a"]), ints(&[-1]));

    // A field whose deadline passes is gone for every command.
    run(&db, &["HPEXPIRE", "h", "30", "FIELDS", "1", "b"]);
    std::thread::sleep(std::time::Duration::from_millis(60));
    assert_eq!(run(&db, &["HGET", "h", "b"]), Frame::Null);
    assert_eq!(run(&db, &["HLEN", "h"]), Frame::Integer(1));
    run(&db, &["HPEXPIRE", "h", "30", "FIELDS", "1", "a"]);
    std::thread::sleep(std::time::Duration::from_millis(60));
    assert_eq!(run(&db, &["HGETALL", "h"]), Frame::Array(vec![]));
    assert_eq!(run(&db, &["EXISTS", "h"]), Frame::Integer(0));
}

#[test]
fn hash_field_ttls_are_swept() {
    let db = Db::new();
    run(&db, &["HSET", "h", "a", "1", "b", "2"]);
    run(&db, &["HSET", "g", "a", "1"]);
    run(&db, &["HPEXPIRE", "h", "20", "FIELDS", "1", "a"]);
    run(&db, &["HPEXPIRE", "g", "20", "FIELDS", "1", "a"]);
    run(&db, &["HPEXPIRE", "g", "100000", "FIELDS", "1", "a"]);
    std::thread::sleep(std::time::Duration::from_millis(50));
    db.lock().sweep_expired(100);
    // Neither read: the sweeper took `h`'s field, and left `g` (its
    // deadline moved).
    let info = String::from_utf8(match run(&db, &["INFO", "keyspace"]) {
        Frame::Bulk(b) => b,
        other => panic!("{other:?}"),
    })
    .unwrap();
    assert!(
        info.contains("keys=2,expires=0,avg_ttl=0,subexpiry=1"),
        "{info}"
    );
    assert_eq!(run(&db, &["HLEN", "h"]), Frame::Integer(1));
    assert_eq!(run(&db, &["HLEN", "g"]), Frame::Integer(1));
    // RENAME and DEL keep the index right.
    run(&db, &["RENAME", "g", "g2"]);
    let info = match run(&db, &["INFO", "keyspace"]) {
        Frame::Bulk(b) => String::from_utf8(b).unwrap(),
        other => panic!("{other:?}"),
    };
    assert!(info.contains("subexpiry=1"), "{info}");
    run(&db, &["DEL", "g2"]);
    let info = match run(&db, &["INFO", "keyspace"]) {
        Frame::Bulk(b) => String::from_utf8(b).unwrap(),
        other => panic!("{other:?}"),
    };
    assert!(info.contains("subexpiry=0"), "{info}");
}

#[test]
fn hashes() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["HSET", "h", "a", "1", "b", "2"]),
        Frame::Integer(2)
    );
    assert_eq!(
        run(&db, &["HSET", "h", "a", "10", "c", "3"]),
        Frame::Integer(1)
    );
    assert_eq!(run(&db, &["HSET", "h", "a"]), wrong_args(b"HSET"));
    assert_eq!(run(&db, &["HGET", "h", "a"]), bulk("10"));
    assert_eq!(run(&db, &["HGET", "h", "zz"]), Frame::Null);
    assert_eq!(
        run(&db, &["HMGET", "h", "a", "zz", "c"]),
        Frame::Array(vec![bulk("10"), Frame::Null, bulk("3")])
    );
    assert_eq!(run(&db, &["HLEN", "h"]), Frame::Integer(3));
    assert_eq!(run(&db, &["HEXISTS", "h", "b"]), Frame::Integer(1));
    assert_eq!(run(&db, &["HSTRLEN", "h", "a"]), Frame::Integer(2));
    assert_eq!(run(&db, &["HSETNX", "h", "a", "x"]), Frame::Integer(0));
    assert_eq!(run(&db, &["HSETNX", "h", "d", "4"]), Frame::Integer(1));
    assert_eq!(
        sorted(run(&db, &["HKEYS", "h"])),
        bulks(&["a", "b", "c", "d"])
    );
    assert_eq!(
        sorted(run(&db, &["HVALS", "h"])),
        bulks(&["2", "3", "4", "10"])
    );
    assert_eq!(
        sorted(run(&db, &["HGETALL", "h"])).to_bytes().len(),
        bulks(&["a", "10", "b", "2", "c", "3", "d", "4"])
            .to_bytes()
            .len()
    );
    assert_eq!(run(&db, &["HINCRBY", "h", "a", "5"]), Frame::Integer(15));
    assert_eq!(run(&db, &["HINCRBY", "h", "new", "-3"]), Frame::Integer(-3));
    assert_eq!(run(&db, &["HINCRBYFLOAT", "h", "f", "1.5"]), bulk("1.5"));
    assert_eq!(run(&db, &["HINCRBYFLOAT", "h", "f", "0.25"]), bulk("1.75"));
    assert_eq!(run(&db, &["HMSET", "h", "x", "y"]), Frame::ok());
    assert_eq!(
        run(&db, &["HDEL", "h", "a", "b", "nope"]),
        Frame::Integer(2)
    );
    assert_eq!(run(&db, &["TYPE", "h"]), Frame::Simple("hash".into()));

    // Deleting the last field deletes the key.
    run(&db, &["HSET", "one", "f", "v"]);
    assert_eq!(run(&db, &["HDEL", "one", "f"]), Frame::Integer(1));
    assert_eq!(run(&db, &["EXISTS", "one"]), Frame::Integer(0));
}

#[test]
fn lists() {
    let db = Db::new();
    assert_eq!(run(&db, &["RPUSH", "l", "a", "b", "c"]), Frame::Integer(3));
    assert_eq!(run(&db, &["LPUSH", "l", "z"]), Frame::Integer(4));
    assert_eq!(
        run(&db, &["LRANGE", "l", "0", "-1"]),
        bulks(&["z", "a", "b", "c"])
    );
    assert_eq!(run(&db, &["LRANGE", "l", "-2", "100"]), bulks(&["b", "c"]));
    assert_eq!(run(&db, &["LRANGE", "l", "5", "10"]), bulks(&[]));
    assert_eq!(run(&db, &["LINDEX", "l", "-1"]), bulk("c"));
    assert_eq!(run(&db, &["LINDEX", "l", "9"]), Frame::Null);
    assert_eq!(run(&db, &["LSET", "l", "0", "first"]), Frame::ok());
    assert!(run(&db, &["LSET", "l", "9", "x"]).is_error());
    assert_eq!(
        run(&db, &["LINSERT", "l", "AFTER", "a", "a2"]),
        Frame::Integer(5)
    );
    assert_eq!(
        run(&db, &["LINSERT", "l", "BEFORE", "nope", "x"]),
        Frame::Integer(-1)
    );
    assert_eq!(
        run(&db, &["LRANGE", "l", "0", "-1"]),
        bulks(&["first", "a", "a2", "b", "c"])
    );
    assert_eq!(run(&db, &["LPOP", "l"]), bulk("first"));
    assert_eq!(run(&db, &["RPOP", "l", "2"]), bulks(&["c", "b"]));
    assert_eq!(run(&db, &["LLEN", "l"]), Frame::Integer(2));
    assert_eq!(run(&db, &["LPUSHX", "missing", "x"]), Frame::Integer(0));
    assert_eq!(run(&db, &["EXISTS", "missing"]), Frame::Integer(0));
    assert_eq!(run(&db, &["LPOP", "missing"]), Frame::Null);
    assert_eq!(run(&db, &["LPOP", "missing", "2"]), Frame::NullArray);

    run(&db, &["RPUSH", "r", "x", "y", "x", "z", "x"]);
    assert_eq!(run(&db, &["LREM", "r", "-2", "x"]), Frame::Integer(2));
    assert_eq!(
        run(&db, &["LRANGE", "r", "0", "-1"]),
        bulks(&["x", "y", "z"])
    );
    assert_eq!(run(&db, &["LTRIM", "r", "1", "-1"]), Frame::ok());
    assert_eq!(run(&db, &["LRANGE", "r", "0", "-1"]), bulks(&["y", "z"]));
    assert_eq!(run(&db, &["LTRIM", "r", "5", "10"]), Frame::ok());
    assert_eq!(run(&db, &["EXISTS", "r"]), Frame::Integer(0));

    run(&db, &["RPUSH", "p", "a", "b", "a", "c", "a"]);
    assert_eq!(run(&db, &["LPOS", "p", "a"]), Frame::Integer(0));
    assert_eq!(
        run(&db, &["LPOS", "p", "a", "RANK", "2"]),
        Frame::Integer(2)
    );
    assert_eq!(
        run(&db, &["LPOS", "p", "a", "RANK", "-1"]),
        Frame::Integer(4)
    );
    assert_eq!(
        run(&db, &["LPOS", "p", "a", "COUNT", "0"]),
        ints(&[0, 2, 4])
    );
    assert_eq!(run(&db, &["LPOS", "p", "nope"]), Frame::Null);

    // LMOVE between lists, and rotating a list onto itself.
    run(&db, &["RPUSH", "src", "1", "2"]);
    assert_eq!(
        run(&db, &["LMOVE", "src", "dst", "LEFT", "RIGHT"]),
        bulk("1")
    );
    assert_eq!(run(&db, &["RPOPLPUSH", "src", "dst"]), bulk("2"));
    assert_eq!(run(&db, &["EXISTS", "src"]), Frame::Integer(0));
    assert_eq!(run(&db, &["LRANGE", "dst", "0", "-1"]), bulks(&["2", "1"]));
    assert_eq!(run(&db, &["RPOPLPUSH", "dst", "dst"]), bulk("1"));
    assert_eq!(run(&db, &["LRANGE", "dst", "0", "-1"]), bulks(&["1", "2"]));
}

#[test]
fn sets() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["SADD", "a", "1", "2", "3", "3"]),
        Frame::Integer(3)
    );
    assert_eq!(run(&db, &["SADD", "b", "2", "3", "4"]), Frame::Integer(3));
    assert_eq!(run(&db, &["SCARD", "a"]), Frame::Integer(3));
    assert_eq!(run(&db, &["SISMEMBER", "a", "2"]), Frame::Integer(1));
    assert_eq!(run(&db, &["SMISMEMBER", "a", "1", "9"]), ints(&[1, 0]));
    assert_eq!(
        sorted(run(&db, &["SMEMBERS", "a"])),
        bulks(&["1", "2", "3"])
    );
    assert_eq!(sorted(run(&db, &["SINTER", "a", "b"])), bulks(&["2", "3"]));
    assert_eq!(
        sorted(run(&db, &["SUNION", "a", "b"])),
        bulks(&["1", "2", "3", "4"])
    );
    assert_eq!(sorted(run(&db, &["SDIFF", "a", "b"])), bulks(&["1"]));
    assert_eq!(run(&db, &["SINTER", "a", "missing"]), bulks(&[]));
    assert_eq!(run(&db, &["SUNIONSTORE", "u", "a", "b"]), Frame::Integer(4));
    assert_eq!(run(&db, &["SCARD", "u"]), Frame::Integer(4));
    assert_eq!(
        run(&db, &["SINTERSTORE", "u", "a", "missing"]),
        Frame::Integer(0)
    );
    assert_eq!(run(&db, &["EXISTS", "u"]), Frame::Integer(0));
    assert_eq!(run(&db, &["SMOVE", "a", "c", "1"]), Frame::Integer(1));
    assert_eq!(run(&db, &["SMOVE", "a", "c", "1"]), Frame::Integer(0));
    assert_eq!(run(&db, &["SREM", "a", "2", "9"]), Frame::Integer(1));

    let Frame::Bulk(m) = run(&db, &["SRANDMEMBER", "b"]) else {
        panic!()
    };
    assert!(["2", "3", "4"].contains(&std::str::from_utf8(&m).unwrap()));
    let Frame::Array(three) = run(&db, &["SRANDMEMBER", "b", "-3"]) else {
        panic!()
    };
    assert_eq!(three.len(), 3);
    assert_eq!(
        sorted(run(&db, &["SRANDMEMBER", "b", "10"])),
        bulks(&["2", "3", "4"])
    );
    let Frame::Array(popped) = run(&db, &["SPOP", "b", "10"]) else {
        panic!()
    };
    assert_eq!(popped.len(), 3);
    assert_eq!(run(&db, &["EXISTS", "b"]), Frame::Integer(0));
}

#[test]
fn sorted_sets() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["ZADD", "z", "1", "a", "2", "b", "3", "c"]),
        Frame::Integer(3)
    );
    assert_eq!(
        run(&db, &["ZADD", "z", "CH", "5", "a", "4", "d"]),
        Frame::Integer(2)
    );
    assert_eq!(
        run(&db, &["ZADD", "z", "NX", "100", "a"]),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&db, &["ZADD", "z", "XX", "GT", "CH", "1", "a"]),
        Frame::Integer(0)
    );
    assert_eq!(
        run(&db, &["ZADD", "z", "XX", "GT", "CH", "6", "a"]),
        Frame::Integer(1)
    );
    assert_eq!(run(&db, &["ZADD", "z", "INCR", "0.5", "a"]), bulk("6.5"));
    assert_eq!(
        run(&db, &["ZADD", "z", "NX", "INCR", "1", "a"]),
        Frame::Null
    );
    assert!(run(&db, &["ZADD", "z", "NX", "XX", "1", "a"]).is_error());
    assert_eq!(run(&db, &["ZADD", "z", "x", "a"]), not_float());
    assert_eq!(
        run(&db, &["ZADD", "nope", "XX", "1", "a"]),
        Frame::Integer(0)
    );
    assert_eq!(run(&db, &["EXISTS", "nope"]), Frame::Integer(0));

    // z = b:2 c:3 d:4 a:6.5
    assert_eq!(run(&db, &["ZCARD", "z"]), Frame::Integer(4));
    assert_eq!(run(&db, &["ZSCORE", "z", "c"]), bulk("3"));
    assert_eq!(
        run(&db, &["ZMSCORE", "z", "c", "zz"]),
        Frame::Array(vec![bulk("3"), Frame::Null])
    );
    assert_eq!(run(&db, &["ZINCRBY", "z", "-1", "c"]), bulk("2"));
    // z = b:2 c:2 d:4 a:6.5
    assert_eq!(
        run(&db, &["ZRANGE", "z", "0", "-1"]),
        bulks(&["b", "c", "d", "a"])
    );
    assert_eq!(
        run(&db, &["ZRANGE", "z", "0", "1", "WITHSCORES"]),
        bulks(&["b", "2", "c", "2"])
    );
    assert_eq!(run(&db, &["ZREVRANGE", "z", "0", "1"]), bulks(&["a", "d"]));
    assert_eq!(run(&db, &["ZRANGE", "z", "0", "0", "REV"]), bulks(&["a"]));
    assert_eq!(
        run(&db, &["ZRANGEBYSCORE", "z", "(2", "+inf"]),
        bulks(&["d", "a"])
    );
    assert_eq!(
        run(
            &db,
            &["ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", "1", "2"]
        ),
        bulks(&["c", "d"])
    );
    assert_eq!(
        run(&db, &["ZREVRANGEBYSCORE", "z", "4", "2"]),
        bulks(&["d", "c", "b"])
    );
    assert_eq!(
        run(
            &db,
            &["ZRANGE", "z", "5", "(2", "BYSCORE", "REV", "WITHSCORES"]
        ),
        bulks(&["d", "4"])
    );
    assert!(run(&db, &["ZRANGE", "z", "0", "1", "LIMIT", "0", "1"]).is_error());
    assert_eq!(
        run(&db, &["ZRANGEBYSCORE", "z", "abc", "1"]),
        bad_bound_frame()
    );
    assert_eq!(run(&db, &["ZCOUNT", "z", "2", "4"]), Frame::Integer(3));
    assert_eq!(run(&db, &["ZRANK", "z", "d"]), Frame::Integer(2));
    assert_eq!(run(&db, &["ZREVRANK", "z", "d"]), Frame::Integer(1));
    assert_eq!(
        run(&db, &["ZRANK", "z", "a", "WITHSCORE"]),
        Frame::Array(vec![Frame::Integer(3), bulk("6.5")])
    );
    assert_eq!(run(&db, &["ZRANK", "z", "zz"]), Frame::Null);
    assert_eq!(run(&db, &["ZPOPMIN", "z"]), bulks(&["b", "2"]));
    assert_eq!(
        run(&db, &["ZPOPMAX", "z", "2"]),
        bulks(&["a", "6.5", "d", "4"])
    );
    assert_eq!(run(&db, &["ZREM", "z", "c", "nope"]), Frame::Integer(1));
    assert_eq!(run(&db, &["EXISTS", "z"]), Frame::Integer(0));

    run(&db, &["ZADD", "inf", "-inf", "lo", "+inf", "hi"]);
    assert_eq!(
        run(&db, &["ZRANGE", "inf", "0", "-1", "WITHSCORES"]),
        bulks(&["lo", "-inf", "hi", "inf"])
    );
}

fn bad_bound_frame() -> Frame {
    Frame::error("ERR min or max is not a float")
}

#[test]
fn float_parsing() {
    assert_eq!(parse_f64(b"1.5"), Some(1.5));
    assert_eq!(parse_f64(b"-inf"), Some(f64::NEG_INFINITY));
    assert_eq!(parse_f64(b"+inf"), Some(f64::INFINITY));
    for bad in ["", "nan", "NaN", "abc", " 1", "1 "] {
        assert_eq!(parse_f64(bad.as_bytes()), None, "{bad:?}");
    }
    assert_eq!(fmt_f64(3.0), b"3");
    assert_eq!(fmt_f64(0.1 + 0.2), b"0.30000000000000004");
}

#[test]
fn index_ranges() {
    assert_eq!(index_range(0, -1, 3), Some((0, 2)));
    assert_eq!(index_range(-100, 100, 3), Some((0, 2)));
    assert_eq!(index_range(2, 1, 3), None);
    assert_eq!(index_range(3, 5, 3), None);
    assert_eq!(index_range(0, -1, 0), None);
    assert_eq!(index_range(-1, -1, 3), Some((2, 2)));
}

#[test]
fn pubsub_commands() {
    let db = Db::new();
    let (mut sub, mut inbox) = Client::new(db.hub().clone());
    let conf = |kind: &str, target: Frame, n: i64| {
        Frame::Array(vec![bulk(kind), target, Frame::Integer(n)])
    };

    assert_eq!(
        run_as(&db, &mut sub, &["SUBSCRIBE", "a", "b"]),
        Frame::Array(vec![
            conf("subscribe", bulk("a"), 1),
            conf("subscribe", bulk("b"), 2)
        ])
    );
    assert_eq!(
        run_as(&db, &mut sub, &["PSUBSCRIBE", "news.*"]),
        Frame::Array(vec![conf("psubscribe", bulk("news.*"), 3)])
    );

    // Subscriber mode: only pub/sub commands, PING, QUIT and RESET.
    assert!(
        matches!(run_as(&db, &mut sub, &["GET", "k"]), Frame::Error(e) if e.contains("only (P|S)SUBSCRIBE"))
    );
    assert_eq!(
        run_as(&db, &mut sub, &["PING"]),
        Frame::Array(vec![bulk("pong"), bulk("")])
    );

    assert_eq!(run(&db, &["PUBLISH", "a", "hello"]), Frame::Integer(1));
    assert_eq!(run(&db, &["PUBLISH", "news.tr", "x"]), Frame::Integer(1));
    assert_eq!(run(&db, &["PUBLISH", "nobody", "x"]), Frame::Integer(0));
    assert_eq!(
        inbox.try_recv().unwrap().as_slice(),
        b"*3\r\n$7\r\nmessage\r\n$1\r\na\r\n$5\r\nhello\r\n"
    );
    assert!(
        inbox
            .try_recv()
            .unwrap()
            .starts_with(b"*4\r\n$8\r\npmessage")
    );

    let Frame::Array(chans) = run(&db, &["PUBSUB", "CHANNELS"]) else {
        panic!()
    };
    assert_eq!(chans.len(), 2);
    assert_eq!(
        run(&db, &["PUBSUB", "NUMSUB", "a", "zz"]),
        Frame::Array(vec![
            bulk("a"),
            Frame::Integer(1),
            bulk("zz"),
            Frame::Integer(0)
        ])
    );
    assert_eq!(run(&db, &["PUBSUB", "NUMPAT"]), Frame::Integer(1));

    assert_eq!(
        run_as(&db, &mut sub, &["UNSUBSCRIBE", "a"]),
        Frame::Array(vec![conf("unsubscribe", bulk("a"), 2)])
    );
    let Frame::Array(rest) = run_as(&db, &mut sub, &["UNSUBSCRIBE"]) else {
        panic!()
    };
    assert_eq!(rest, vec![conf("unsubscribe", bulk("b"), 1)]);
    assert_eq!(
        run_as(&db, &mut sub, &["UNSUBSCRIBE"]),
        conf("unsubscribe", Frame::Null, 1)
    );
    assert_eq!(
        run_as(&db, &mut sub, &["RESET"]),
        Frame::Simple("RESET".into())
    );
    assert!(!sub.in_subscriber_mode());
    assert_eq!(
        run_as(&db, &mut sub, &["PING"]),
        Frame::Simple("PONG".into())
    );
    assert_eq!(run(&db, &["PUBLISH", "news.tr", "x"]), Frame::Integer(0));
}

#[test]
fn more_string_commands() {
    let db = Db::new();
    assert_eq!(run(&db, &["SETNX", "k", "1"]), Frame::Integer(1));
    assert_eq!(run(&db, &["SETNX", "k", "2"]), Frame::Integer(0));
    assert_eq!(run(&db, &["GETSET", "k", "3"]), bulk("1"));
    assert_eq!(run(&db, &["GETDEL", "k"]), bulk("3"));
    assert_eq!(run(&db, &["EXISTS", "k"]), Frame::Integer(0));
    assert_eq!(run(&db, &["GETDEL", "k"]), Frame::Null);

    assert_eq!(run(&db, &["SETEX", "t", "100", "v"]), Frame::ok());
    assert_eq!(run(&db, &["TTL", "t"]), Frame::Integer(100));
    assert!(matches!(
        run(&db, &["SETEX", "t", "0", "v"]),
        Frame::Error(_)
    ));
    assert_eq!(run(&db, &["PSETEX", "t", "5000", "v"]), Frame::ok());
    assert_eq!(run(&db, &["TTL", "t"]), Frame::Integer(5));
    assert_eq!(run(&db, &["GETEX", "t", "PERSIST"]), bulk("v"));
    assert_eq!(run(&db, &["TTL", "t"]), Frame::Integer(-1));
    assert_eq!(run(&db, &["GETEX", "t", "EX", "50"]), bulk("v"));
    assert_eq!(run(&db, &["TTL", "t"]), Frame::Integer(50));
    assert_eq!(run(&db, &["GETEX", "t", "BOGUS", "1"]), syntax_error());

    assert_eq!(run(&db, &["MSETNX", "a", "1", "b", "2"]), Frame::Integer(1));
    assert_eq!(run(&db, &["MSETNX", "b", "9", "c", "3"]), Frame::Integer(0));
    assert_eq!(run(&db, &["EXISTS", "c"]), Frame::Integer(0));

    assert_eq!(run(&db, &["SETRANGE", "r", "3", "ab"]), Frame::Integer(5));
    assert_eq!(run(&db, &["GET", "r"]), Frame::Bulk(b"\0\0\0ab".to_vec()));
    assert_eq!(run(&db, &["SET", "r", "Hello World"]), Frame::ok());
    assert_eq!(
        run(&db, &["SETRANGE", "r", "6", "Redix"]),
        Frame::Integer(11)
    );
    assert_eq!(run(&db, &["GETRANGE", "r", "0", "4"]), bulk("Hello"));
    assert_eq!(run(&db, &["GETRANGE", "r", "-5", "-1"]), bulk("Redix"));
    assert_eq!(run(&db, &["GETRANGE", "nope", "0", "-1"]), bulk(""));

    assert_eq!(run(&db, &["SET", "f", "10.5", "EX", "100"]), Frame::ok());
    assert_eq!(run(&db, &["INCRBYFLOAT", "f", "0.1"]), bulk("10.6"));
    assert_eq!(run(&db, &["TTL", "f"]), Frame::Integer(100));
    assert_eq!(run(&db, &["INCRBYFLOAT", "r", "1"]), not_float());
}

#[test]
fn rename_and_copy() {
    let db = Db::new();
    run(&db, &["SET", "a", "1", "EX", "100"]);
    assert_eq!(run(&db, &["RENAME", "a", "b"]), Frame::ok());
    assert_eq!(run(&db, &["GET", "b"]), bulk("1"));
    assert_eq!(run(&db, &["TTL", "b"]), Frame::Integer(100));
    assert_eq!(run(&db, &["EXISTS", "a"]), Frame::Integer(0));
    assert_eq!(
        run(&db, &["RENAME", "a", "b"]),
        Frame::error("ERR no such key")
    );
    run(&db, &["SET", "c", "3"]);
    assert_eq!(run(&db, &["RENAMENX", "b", "c"]), Frame::Integer(0));
    assert_eq!(run(&db, &["RENAMENX", "b", "d"]), Frame::Integer(1));
    assert_eq!(run(&db, &["RENAME", "d", "d"]), Frame::ok());

    assert_eq!(run(&db, &["COPY", "d", "c"]), Frame::Integer(0));
    assert_eq!(run(&db, &["COPY", "d", "c", "REPLACE"]), Frame::Integer(1));
    assert_eq!(run(&db, &["GET", "c"]), bulk("1"));
    run(&db, &["RPUSH", "l", "x"]);
    assert_eq!(run(&db, &["COPY", "l", "l2", "DB", "0"]), Frame::Integer(1));
    run(&db, &["RPUSH", "l2", "y"]);
    assert_eq!(run(&db, &["LLEN", "l"]), Frame::Integer(1), "copy is deep");
    assert!(matches!(
        run(&db, &["COPY", "l", "l3", "DB", "1"]),
        Frame::Error(_)
    ));
    assert_eq!(run(&db, &["COPY", "nope", "x"]), Frame::Integer(0));
}

#[test]
fn zset_range_removal() {
    let db = Db::new();
    run(
        &db,
        &[
            "ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e",
        ],
    );
    assert_eq!(
        run(&db, &["ZREMRANGEBYSCORE", "z", "(1", "2"]),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&db, &["ZREMRANGEBYRANK", "z", "-2", "-1"]),
        Frame::Integer(2)
    );
    assert_eq!(run(&db, &["ZRANGE", "z", "0", "-1"]), bulks(&["a", "c"]));
    assert_eq!(
        run(&db, &["ZREMRANGEBYRANK", "z", "0", "-1"]),
        Frame::Integer(2)
    );
    assert_eq!(run(&db, &["EXISTS", "z"]), Frame::Integer(0));
}

#[test]
fn aof_forms_are_deterministic() {
    let args = |v: &[&str]| v.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    let normalize = |mut a: Vec<Vec<u8>>| {
        let name = a[0].to_ascii_uppercase();
        let renamed = normalize_relative_expiry(&mut a, &name);
        assert_eq!(renamed.is_some(), !a[0].eq_ignore_ascii_case(&name));
        a
    };
    let n = normalize(args(&["SETEX", "k", "10", "v"]));
    assert_eq!(&n[..4], &args(&["SET", "k", "v", "PXAT"])[..]);
    let n = normalize(args(&["GETEX", "k", "px", "10"]));
    assert_eq!(n[2], b"PXAT");
    let n = normalize(args(&["set", "k", "v", "ex", "5"]));
    assert_eq!(n[3], b"PXAT");
    let n = normalize(args(&["pexpire", "k", "5"]));
    assert_eq!(n[0], b"PEXPIREAT");
    let n = normalize(args(&["EXPIRE", "k", "5", "NX"]));
    assert_eq!((&n[0][..], &n[3][..]), (&b"PEXPIREAT"[..], &b"NX"[..]));
    assert_eq!(
        aof_entry(
            b"PEXPIREAT",
            &args(&["PEXPIREAT", "k", "5", "NX"]),
            &Frame::Integer(1)
        ),
        Some(args(&["PEXPIREAT", "k", "5"])),
        "a met condition is not logged"
    );
    let n = normalize(args(&["GET", "k"]));
    assert_eq!(n, args(&["GET", "k"]));
    let n = normalize(args(&["SETEX", "k", "0", "v"]));
    assert_eq!(
        n,
        args(&["SETEX", "k", "0", "v"]),
        "invalid input left to fail"
    );
    assert_eq!(
        aof_entry(
            b"INCRBYFLOAT",
            &args(&["INCRBYFLOAT", "f", "0.1"]),
            &bulk("1.1")
        ),
        Some(args(&["SET", "f", "1.1", "KEEPTTL"]))
    );
    assert_eq!(
        aof_entry(
            b"HINCRBYFLOAT",
            &args(&["HINCRBYFLOAT", "h", "x", "1"]),
            &bulk("2")
        ),
        Some(args(&["HSET", "h", "x", "2"]))
    );
    // XADD logs the ID it used, wherever the ID is.
    let x = |a: &[&str], reply: Frame| aof_entry(b"XADD", &args(a), &reply);
    assert_eq!(
        x(
            &["XADD", "s", "MAXLEN", "~", "5", "*", "f", "v"],
            bulk("7-0")
        ),
        Some(args(&["XADD", "s", "MAXLEN", "~", "5", "7-0", "f", "v"]))
    );
    assert_eq!(
        x(&["XADD", "s", "NOMKSTREAM", "3-*", "f", "v"], bulk("3-1")),
        Some(args(&["XADD", "s", "NOMKSTREAM", "3-1", "f", "v"]))
    );
}

#[test]
fn multiple_databases() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    let mut r = |parts: &[&str]| run_as(&db, &mut c, parts);
    assert_eq!(r(&["SET", "k", "zero"]), Frame::ok());
    assert_eq!(r(&["SELECT", "3"]), Frame::ok());
    assert_eq!(r(&["GET", "k"]), Frame::Null);
    assert_eq!(r(&["SET", "k", "three", "EX", "100"]), Frame::ok());
    assert_eq!(r(&["DBSIZE"]), Frame::Integer(1));
    assert_eq!(
        r(&["SELECT", "16"]),
        Frame::error("ERR DB index is out of range")
    );
    assert_eq!(
        r(&["SELECT", "-1"]),
        Frame::error("ERR DB index is out of range")
    );
    assert_eq!(r(&["SELECT", "x"]), not_integer());

    // MOVE keeps the TTL and refuses to overwrite.
    assert_eq!(r(&["MOVE", "k", "0"]), Frame::Integer(0), "exists in 0");
    assert_eq!(r(&["MOVE", "k", "4"]), Frame::Integer(1));
    assert_eq!(
        r(&["MOVE", "k", "3"]),
        Frame::error("ERR source and destination objects are the same")
    );
    assert_eq!(
        r(&["MOVE", "k", "99"]),
        Frame::error("ERR DB index is out of range")
    );
    assert_eq!(r(&["EXISTS", "k"]), Frame::Integer(0));
    r(&["SELECT", "4"]);
    assert_eq!(r(&["TTL", "k"]), Frame::Integer(100));

    // SWAPDB: database 4's data is now in 0 and vice versa.
    assert_eq!(r(&["SWAPDB", "0", "4"]), Frame::ok());
    assert_eq!(r(&["GET", "k"]), bulk("zero"));
    assert_eq!(
        r(&["SWAPDB", "x", "1"]),
        Frame::error("ERR invalid first DB index")
    );
    assert_eq!(
        r(&["SWAPDB", "1", "99"]),
        Frame::error("ERR DB index is out of range")
    );

    // FLUSHDB only touches the selected database; FLUSHALL all of them.
    assert_eq!(r(&["FLUSHDB"]), Frame::ok());
    assert_eq!(r(&["DBSIZE"]), Frame::Integer(0));
    r(&["SELECT", "0"]);
    assert_eq!(r(&["GET", "k"]), bulk("three"));
    assert_eq!(r(&["FLUSHALL", "ASYNC"]), Frame::ok());
    assert_eq!(r(&["DBSIZE"]), Frame::Integer(0));

    // RESET goes back to database 0.
    r(&["SELECT", "7"]);
    r(&["SET", "in7", "x"]);
    r(&["RESET"]);
    assert_eq!(r(&["EXISTS", "in7"]), Frame::Integer(0));

    // Another connection starts in database 0.
    assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(0));
    let info = match run(&db, &["INFO"]) {
        Frame::Bulk(b) => String::from_utf8(b).unwrap(),
        other => panic!("{other:?}"),
    };
    assert!(info.contains("db7:keys=1,expires=0"), "{info}");
    assert!(!info.contains("db0:"), "empty databases are not listed");
}

#[test]
fn transactions() {
    let db = Db::new();
    let (mut c, _i1) = Client::new(db.hub().clone());
    let (mut other, _i2) = Client::new(db.hub().clone());
    let queued = Frame::Simple("QUEUED".into());

    // Basic MULTI/EXEC: replies come back together, in order.
    assert_eq!(run_as(&db, &mut c, &["MULTI"]), Frame::ok());
    assert_eq!(
        run_as(&db, &mut c, &["MULTI"]),
        Frame::error("ERR MULTI calls can not be nested")
    );
    assert_eq!(run_as(&db, &mut c, &["SET", "a", "1"]), queued);
    assert_eq!(run_as(&db, &mut c, &["INCR", "a"]), queued);
    assert_eq!(run_as(&db, &mut c, &["GET", "a"]), queued);
    assert_eq!(
        run(&db, &["GET", "a"]),
        Frame::Null,
        "nothing runs before EXEC"
    );
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::ok(), Frame::Integer(2), bulk("2")])
    );
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::error("ERR EXEC without MULTI")
    );

    // A runtime error (wrong type) doesn't stop the other commands.
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["LPUSH", "a", "x"]);
    run_as(&db, &mut c, &["INCR", "a"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![wrong_type(), Frame::Integer(3)])
    );

    // Queuing errors abort the whole transaction.
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "b", "1"]);
    assert!(matches!(
        run_as(&db, &mut c, &["NOSUCHCMD"]),
        Frame::Error(_)
    ));
    assert_eq!(run_as(&db, &mut c, &["GET"]), wrong_args(b"GET"));
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::error("EXECABORT Transaction discarded because of previous errors.")
    );
    assert_eq!(run(&db, &["EXISTS", "b"]), Frame::Integer(0));

    // DISCARD.
    assert_eq!(
        run_as(&db, &mut c, &["DISCARD"]),
        Frame::error("ERR DISCARD without MULTI")
    );
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "b", "1"]);
    assert_eq!(run_as(&db, &mut c, &["DISCARD"]), Frame::ok());
    assert_eq!(run(&db, &["EXISTS", "b"]), Frame::Integer(0));

    // WATCH: another client's write aborts EXEC (null reply)...
    assert_eq!(run_as(&db, &mut c, &["WATCH", "w"]), Frame::ok());
    run_as(&db, &mut other, &["SET", "w", "changed"]);
    run_as(&db, &mut c, &["MULTI"]);
    assert_eq!(
        run_as(&db, &mut c, &["WATCH", "x"]),
        Frame::error("ERR WATCH inside MULTI is not allowed")
    );
    run_as(&db, &mut c, &["SET", "w", "mine"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);
    assert_eq!(run(&db, &["GET", "w"]), bulk("changed"));

    // ...the watch ends with EXEC, so the next transaction runs.
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "w", "mine"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::ok()])
    );

    // Untouched watched keys don't abort; reads don't count as changes.
    run_as(&db, &mut c, &["WATCH", "w", "nokey"]);
    run_as(&db, &mut other, &["GET", "w"]);
    run_as(&db, &mut other, &["SET", "unrelated", "1"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["INCR", "n"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::Integer(1)])
    );

    // Creating a watched key that didn't exist aborts; so do DEL, FLUSHALL, MOVE.
    for change in [
        &["SET", "nokey", "1"][..],
        &["DEL", "w"],
        &["FLUSHALL"],
        &["MOVE", "w", "1"],
    ] {
        run(&db, &["SET", "w", "v"]);
        run(&db, &["DEL", "nokey"]);
        run_as(&db, &mut c, &["WATCH", "w", "nokey"]);
        run_as(&db, &mut other, change);
        run_as(&db, &mut c, &["MULTI"]);
        run_as(&db, &mut c, &["PING"]);
        assert_eq!(
            run_as(&db, &mut c, &["EXEC"]),
            Frame::NullArray,
            "{change:?}"
        );
    }

    // UNWATCH, and watches are per database.
    run_as(&db, &mut c, &["WATCH", "w"]);
    assert_eq!(run_as(&db, &mut c, &["UNWATCH"]), Frame::ok());
    run(&db, &["SET", "w", "again"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["PING"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::Simple("PONG".into())])
    );
    run_as(&db, &mut c, &["WATCH", "w"]);
    run_as(&db, &mut other, &["SELECT", "2"]);
    run_as(&db, &mut other, &["SET", "w", "db2"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SELECT", "2"]);
    run_as(&db, &mut c, &["GET", "w"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::ok(), bulk("db2")]),
        "a write in another database doesn't abort; SELECT inside MULTI applies"
    );
    assert_eq!(c.db, 2);

    // An expired watched key counts as changed.
    run_as(&db, &mut c, &["SELECT", "0"]);
    run(&db, &["SET", "short", "v", "PX", "30"]);
    run_as(&db, &mut c, &["WATCH", "short"]);
    std::thread::sleep(std::time::Duration::from_millis(50));
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["PING"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);

    // Disconnecting releases watches; nothing leaks.
    run_as(&db, &mut c, &["WATCH", "a", "b", "c"]);
    disconnect(&db, &mut c);
    assert!(db.lock().watch_version(2, b"a").is_none());
}

/// EXEC on the shared path holds every stripe of the transaction until it
/// ends: readers running in parallel never see half of it.
#[test]
fn shared_exec_is_atomic_under_load() {
    let db = Db::new();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let db = db.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut seen = 0;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let Frame::Array(v) = run(&db, &["MGET", "ta", "tb", "tc"]) else {
                        panic!("MGET")
                    };
                    assert!(v[0] == v[1] && v[1] == v[2], "half a transaction: {v:?}");
                    seen += 1;
                }
                seen
            })
        })
        .collect();
    let writers: Vec<_> = (0..3)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || {
                let (mut c, _inbox) = Client::new(db.hub().clone());
                for _ in 0..2000 {
                    run_as(&db, &mut c, &["MULTI"]);
                    for k in ["ta", "tb", "tc"] {
                        run_as(&db, &mut c, &["INCR", k]);
                    }
                    let Frame::Array(r) = run_as(&db, &mut c, &["EXEC"]) else {
                        panic!("EXEC")
                    };
                    assert!(r[0] == r[1] && r[1] == r[2], "{r:?}");
                }
            })
        })
        .collect();
    writers.into_iter().for_each(|w| w.join().unwrap());
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for r in readers {
        assert!(r.join().unwrap() > 0);
    }
    assert_eq!(run(&db, &["GET", "tc"]), bulk("6000"));
}

/// Transactions the shared path can't take still run, exclusively: a
/// keyspace-wide command inside, or a watch in another database.
#[test]
fn exec_falls_back_to_the_exclusive_path() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "a", "1"]);
    run_as(&db, &mut c, &["DBSIZE"]);
    run_as(&db, &mut c, &["EXPIRE", "a", "100"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::ok(), Frame::Integer(1), Frame::Integer(1)])
    );
    assert_eq!(run(&db, &["TTL", "a"]), Frame::Integer(100));

    // Watching in database 1, then running the transaction in 0.
    run_as(&db, &mut c, &["SELECT", "1"]);
    run_as(&db, &mut c, &["WATCH", "w"]);
    run_as(&db, &mut c, &["SELECT", "0"]);
    let (mut other, _inbox2) = Client::new(db.hub().clone());
    run_as(&db, &mut other, &["SELECT", "1"]);
    run_as(&db, &mut other, &["SET", "w", "x"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "a", "2"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);
    assert_eq!(run(&db, &["GET", "a"]), bulk("1"));
    assert!(db.lock().watch_version(1, b"w").is_none(), "watch released");

    // On the shared path: a watched key that isn't in the transaction,
    // and relative expiries resolved when EXEC runs.
    run_as(&db, &mut c, &["WATCH", "w0"]);
    run_as(&db, &mut other, &["SELECT", "0"]);
    run_as(&db, &mut other, &["INCR", "w0"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "a", "3"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);
    assert!(
        db.lock().watch_version(0, b"w0").is_none(),
        "watch released"
    );
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SETEX", "a", "50", "4"]);
    run_as(&db, &mut c, &["UNWATCH"]);
    run_as(&db, &mut c, &["GET", "a"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::ok(), Frame::ok(), bulk("4")])
    );
    assert_eq!(run(&db, &["TTL", "a"]), Frame::Integer(50));
}

/// Runs a SCAN-style command to completion; returns every item and the
/// number of calls it took.
fn scan_all(db: &Db, prefix: &[&str], extra: &[&str]) -> (Vec<Vec<u8>>, usize) {
    let mut cursor = "0".to_string();
    let mut items = Vec::new();
    let mut calls = 0;
    loop {
        let mut args: Vec<&str> = prefix.to_vec();
        args.push(&cursor);
        args.extend_from_slice(extra);
        let Frame::Array(reply) = run(db, &args) else {
            panic!("bad reply")
        };
        calls += 1;
        let [Frame::Bulk(next), Frame::Array(batch)] = &reply[..] else {
            panic!("bad reply {reply:?}")
        };
        items.extend(batch.iter().map(|f| match f {
            Frame::Bulk(b) => b.clone(),
            other => panic!("{other:?}"),
        }));
        cursor = String::from_utf8(next.clone()).unwrap();
        if cursor == "0" {
            return (items, calls);
        }
    }
}

#[test]
fn scan_family() {
    let db = Db::new();
    for i in 0..1000 {
        run(&db, &["SET", &format!("user:{i}"), "x"]);
    }
    for i in 0..50 {
        run(&db, &["RPUSH", &format!("queue:{i}"), "x"]);
    }
    let (keys, calls) = scan_all(&db, &["SCAN"], &[]);
    assert_eq!(keys.len(), 1050);
    assert!(calls > 50, "COUNT 10 should take many calls, took {calls}");
    let (keys, _) = scan_all(&db, &["SCAN"], &["MATCH", "queue:*", "COUNT", "100"]);
    assert_eq!(keys.len(), 50);
    let (keys, _) = scan_all(&db, &["SCAN"], &["TYPE", "list"]);
    assert_eq!(keys.len(), 50);
    let (keys, calls) = scan_all(&db, &["SCAN"], &["COUNT", "100000"]);
    assert_eq!((keys.len(), calls), (1050, 1));

    assert_eq!(
        run(&db, &["SCAN", "abc"]),
        Frame::error("ERR invalid cursor")
    );
    assert_eq!(
        run(&db, &["SCAN", "-1"]),
        Frame::error("ERR invalid cursor")
    );
    assert_eq!(run(&db, &["SCAN", "0", "COUNT", "0"]), syntax_error());
    assert_eq!(run(&db, &["SCAN", "0", "COUNT", "x"]), not_integer());
    assert_eq!(run(&db, &["SCAN", "0", "MATCH"]), syntax_error());
    assert_eq!(run(&db, &["SCAN", "0", "NOVALUES"]), syntax_error());

    // Expired keys are not returned.
    run(&db, &["SET", "user:gone", "x", "PX", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let (keys, _) = scan_all(&db, &["SCAN"], &["MATCH", "user:gone"]);
    assert!(keys.is_empty());

    // Collections: small ones in one call, big ones in many.
    run(&db, &["HSET", "h", "a", "1", "b", "2"]);
    let (items, calls) = scan_all(&db, &["HSCAN", "h"], &[]);
    assert_eq!(calls, 1);
    let mut pairs: Vec<_> = items
        .chunks(2)
        .map(|p| (p[0].clone(), p[1].clone()))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec())
        ]
    );
    let (items, _) = scan_all(&db, &["HSCAN", "h"], &["NOVALUES"]);
    assert_eq!(items.len(), 2);
    // Under 128 fields but with values too long to pack: paged like the
    // reference server's hashtable encoding (BullMQ's getDependencies
    // pages its processed-children hash this way).
    let long = "x".repeat(100);
    for i in 0..72 {
        run(&db, &["HSET", "deps", &format!("child-{i}"), &long]);
    }
    let Frame::Array(reply) = run(&db, &["HSCAN", "deps", "0", "COUNT", "50"]) else {
        panic!("bad reply")
    };
    let [Frame::Bulk(next), Frame::Array(page)] = &reply[..] else {
        panic!("bad reply {reply:?}")
    };
    assert_ne!(
        next.as_slice(),
        b"0",
        "72 long fields should need a second page"
    );
    assert!((100..=110).contains(&page.len()), "{} items", page.len());
    let (items, calls) = scan_all(&db, &["HSCAN", "deps"], &["COUNT", "50"]);
    assert_eq!((items.len(), calls), (144, 2));
    for i in 0..5000 {
        run(&db, &["SADD", "bigset", &i.to_string()]);
        run(&db, &["ZADD", "bigz", &i.to_string(), &format!("m{i}")]);
    }
    let (members, calls) = scan_all(&db, &["SSCAN", "bigset"], &[]);
    assert_eq!(members.len(), 5000);
    assert_eq!(
        members
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        5000
    );
    assert!(calls > 1);
    let (items, _) = scan_all(&db, &["ZSCAN", "bigz"], &["MATCH", "m1?"]);
    assert_eq!(items.len(), 20, "m10..m19 with scores");
    assert_eq!(scan_all(&db, &["SSCAN", "nokey"], &[]).0.len(), 0);
    assert_eq!(run(&db, &["SSCAN", "h", "0"]), wrong_type());

    // RANDOMKEY and TOUCH.
    let Frame::Bulk(k) = run(&db, &["RANDOMKEY"]) else {
        panic!()
    };
    assert_eq!(
        run(&db, &["EXISTS", &String::from_utf8(k).unwrap()]),
        Frame::Integer(1)
    );
    assert_eq!(
        run(&db, &["TOUCH", "h", "nokey", "bigset"]),
        Frame::Integer(2)
    );
    run(&db, &["FLUSHALL"]);
    assert_eq!(run(&db, &["RANDOMKEY"]), Frame::Null);
}

#[test]
fn object_encodings() {
    let db = Db::new();
    let enc = |key: &str| run(&db, &["OBJECT", "ENCODING", key]);
    run(&db, &["SET", "i", "12345"]);
    run(&db, &["SET", "e", "short string"]);
    run(&db, &["SET", "r", &"x".repeat(45)]);
    run(&db, &["SET", "lead0", "0123"]);
    run(&db, &["RPUSH", "l", "a", "b"]);
    run(&db, &["SADD", "is", "1", "2"]);
    run(&db, &["SADD", "ls", "a", "b"]);
    run(&db, &["HSET", "h", "f", "v"]);
    run(&db, &["ZADD", "z", "1", "m"]);
    for (key, want) in [
        ("i", "int"),
        ("e", "embstr"),
        ("r", "raw"),
        ("lead0", "embstr"),
        ("l", "listpack"),
        ("is", "intset"),
        ("ls", "listpack"),
        ("h", "listpack"),
        ("z", "listpack"),
    ] {
        assert_eq!(enc(key), bulk(want), "{key}");
    }
    for i in 0..600 {
        run(&db, &["SADD", "ls", &format!("m{i}")]);
        run(&db, &["HSET", "h", &format!("f{i}"), "v"]);
        run(&db, &["ZADD", "z", "1", &format!("m{i}")]);
        run(&db, &["RPUSH", "l", &"x".repeat(100)]);
    }
    assert_eq!(enc("ls"), bulk("hashtable"));
    assert_eq!(enc("h"), bulk("hashtable"));
    assert_eq!(enc("z"), bulk("skiplist"));
    assert_eq!(enc("l"), bulk("quicklist"));
    assert_eq!(enc("nokey"), Frame::Null);
    assert_eq!(run(&db, &["OBJECT", "REFCOUNT", "i"]), Frame::Integer(1));
    assert_eq!(run(&db, &["OBJECT", "IDLETIME", "i"]), Frame::Integer(0));
    assert!(matches!(
        run(&db, &["OBJECT", "FREQ", "i"]),
        Frame::Error(_)
    ));
    assert!(matches!(
        run(&db, &["OBJECT", "BOGUS", "i"]),
        Frame::Error(_)
    ));
    assert!(matches!(run(&db, &["OBJECT", "HELP"]), Frame::Array(_)));
}

fn arr(items: &[&str]) -> Frame {
    Frame::Array(items.iter().map(|s| bulk(s)).collect())
}

#[test]
fn blocking_pops_return_at_once_when_data_is_there() {
    let db = Db::new();
    run(&db, &["RPUSH", "b", "1", "2", "3"]);
    assert_eq!(run(&db, &["BLPOP", "a", "b", "0"]), arr(&["b", "1"]));
    assert_eq!(run(&db, &["BRPOP", "b", "0"]), arr(&["b", "3"]));
    assert_eq!(run(&db, &["BRPOPLPUSH", "b", "c", "0"]), bulk("2"));
    assert_eq!(
        run(&db, &["BLMOVE", "c", "d", "LEFT", "RIGHT", "1.5"]),
        bulk("2")
    );
    run(&db, &["RPUSH", "l", "x", "y", "z"]);
    assert_eq!(
        run(&db, &["LMPOP", "2", "none", "l", "RIGHT", "COUNT", "2"]),
        Frame::Array(vec![bulk("l"), arr(&["z", "y"])])
    );
    assert_eq!(run(&db, &["LMPOP", "1", "none", "LEFT"]), Frame::NullArray);
    run(&db, &["ZADD", "z", "1", "a", "2", "b", "3", "c"]);
    assert_eq!(run(&db, &["BZPOPMIN", "z", "0"]), arr(&["z", "a", "1"]));
    assert_eq!(run(&db, &["BZPOPMAX", "z", "0"]), arr(&["z", "c", "3"]));
    assert_eq!(
        run(&db, &["ZMPOP", "1", "z", "MIN", "COUNT", "5"]),
        Frame::Array(vec![bulk("z"), Frame::Array(vec![arr(&["b", "2"])])])
    );
    assert_eq!(run(&db, &["ZMPOP", "1", "z", "MAX"]), Frame::NullArray);
    run(&db, &["SET", "s", "v"]);
    assert_eq!(run(&db, &["BLPOP", "s", "0"]), wrong_type());
}

#[test]
fn blocking_argument_errors() {
    let db = Db::new();
    let err = |s: &str| Frame::error(s);
    assert_eq!(
        run(&db, &["BLPOP", "q", "-1"]),
        err("ERR timeout is negative")
    );
    assert_eq!(
        run(&db, &["BLPOP", "q", "soon"]),
        err("ERR timeout is not a float or out of range")
    );
    assert_eq!(
        run(&db, &["BLMPOP", "0", "0", "q", "LEFT"]),
        err("ERR numkeys should be greater than 0")
    );
    assert_eq!(
        run(&db, &["LMPOP", "1", "q", "LEFT", "COUNT", "0"]),
        err("ERR count should be greater than 0")
    );
    assert_eq!(run(&db, &["LMPOP", "1", "q", "UP"]), syntax_error());
    assert_eq!(run(&db, &["ZMPOP", "2", "q", "MIN"]), syntax_error());
    assert_eq!(
        run(&db, &["BLMOVE", "a", "b", "UP", "LEFT", "0"]),
        syntax_error()
    );
    assert_eq!(run(&db, &["BLPOP", "q"]), wrong_args(b"BLPOP"));
}

#[test]
fn waiters_are_served_first_come_first_served() {
    let db = Db::new();
    let block = |client: &mut Client, parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| bulk(p)).collect());
        match execute(frame, &db, client) {
            Outcome::Block(wait) => wait,
            other => panic!("{other:?}"),
        }
    };
    let (mut c1, _i1) = Client::new(db.hub().clone());
    let (mut c2, _i2) = Client::new(db.hub().clone());
    let (mut c3, _i3) = Client::new(db.hub().clone());
    let mut w1 = block(&mut c1, &["BLPOP", "q", "0"]);
    let mut w2 = block(&mut c2, &["BRPOP", "other", "q", "0"]);
    let mut w3 = block(&mut c3, &["BLPOP", "q", "0"]);
    assert_eq!(db.lock().blocked_count(), 3);
    // Waiter 2 leaves before anything arrives.
    assert!(cancel(&db, &mut c2, w2.id));
    assert_eq!(run(&db, &["RPUSH", "q", "a", "b", "c"]), Frame::Integer(3));
    assert_eq!(w1.rx.try_recv().unwrap(), arr(&["q", "a"]));
    assert!(w2.rx.try_recv().is_err());
    assert_eq!(w3.rx.try_recv().unwrap(), arr(&["q", "b"]));
    assert_eq!(run(&db, &["LRANGE", "q", "0", "-1"]), arr(&["c"]));
    assert_eq!(db.lock().blocked_count(), 0);
}

#[test]
fn wrong_type_keys_keep_waiters_waiting() {
    let db = Db::new();
    let (mut c, _i) = Client::new(db.hub().clone());
    let frame = Frame::Array(["BLPOP", "k", "0"].iter().map(|p| bulk(p)).collect());
    let Outcome::Block(mut w) = execute(frame, &db, &mut c) else {
        panic!("should block");
    };
    run(&db, &["SET", "k", "string"]);
    assert!(w.rx.try_recv().is_err());
    run(&db, &["DEL", "k"]);
    run(&db, &["LPUSH", "k", "v"]);
    assert_eq!(w.rx.try_recv().unwrap(), arr(&["k", "v"]));
}

#[test]
fn blocking_pops_in_a_transaction_never_block() {
    let db = Db::new();
    let (mut c, _i) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["BLPOP", "q", "0"]);
    run_as(&db, &mut c, &["BLMOVE", "q", "r", "LEFT", "LEFT", "0"]);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Array(vec![Frame::NullArray, Frame::Null])
    );
}

fn locked_db() -> (Db, Client) {
    let db = Db::with_config(crate::config::Config {
        requirepass: Some("s3cret".into()),
        ..crate::config::Config::in_memory()
    });
    let (mut client, _inbox) = Client::new(db.hub().clone());
    client.authenticated = starts_authenticated(&db.persistence().live);
    (db, client)
}

#[test]
fn password_keeps_commands_out_until_auth() {
    let (db, mut c) = locked_db();
    let noauth = Frame::error("NOAUTH Authentication required.");
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), noauth);
    assert_eq!(run_as(&db, &mut c, &["MULTI"]), noauth);
    // Unknown commands and bad arity are reported first, as upstream.
    assert_eq!(
        run_as(&db, &mut c, &["NOSUCH"]),
        unknown_command(&[b"NOSUCH".to_vec()])
    );
    assert_eq!(run_as(&db, &mut c, &["GET"]), wrong_args(b"GET"));
    let wrongpass = Frame::error("WRONGPASS invalid username-password pair or user is disabled.");
    assert_eq!(run_as(&db, &mut c, &["AUTH", "nope"]), wrongpass);
    assert_eq!(run_as(&db, &mut c, &["AUTH", "bob", "s3cret"]), wrongpass);
    assert_eq!(
        run_as(&db, &mut c, &["AUTH", "a", "b", "c"]),
        syntax_error()
    );
    assert_eq!(run_as(&db, &mut c, &["AUTH", "s3cret"]), Frame::ok());
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), Frame::Null);
    // RESET logs the client out again.
    assert_eq!(
        run_as(&db, &mut c, &["RESET"]),
        Frame::Simple("RESET".into())
    );
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), noauth);
    assert_eq!(
        run_as(&db, &mut c, &["AUTH", "default", "s3cret"]),
        Frame::ok()
    );
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), Frame::Null);
}

#[test]
fn resp3_after_hello_3() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    let Frame::Map(fields) = run_as(&db, &mut c, &["HELLO", "3"]) else {
        panic!("HELLO 3 replies with a map");
    };
    assert_eq!(fields[4..6], [bulk("proto"), Frame::Integer(3)]);
    run_as(&db, &mut c, &["HSET", "h", "f", "v"]);
    run_as(&db, &mut c, &["ZADD", "z", "1.5", "a", "2", "b"]);
    run_as(&db, &mut c, &["SADD", "s", "m"]);
    assert_eq!(
        run_as(&db, &mut c, &["HGETALL", "h"]),
        Frame::Map(vec![bulk("f"), bulk("v")])
    );
    assert_eq!(
        run_as(&db, &mut c, &["ZSCORE", "z", "a"]),
        Frame::Double(1.5)
    );
    assert_eq!(
        run_as(&db, &mut c, &["ZRANGE", "z", "0", "-1", "WITHSCORES"]),
        Frame::Pairs(vec![
            bulk("a"),
            Frame::Double(1.5),
            bulk("b"),
            Frame::Double(2.0)
        ])
    );
    // ZPOPMIN without a count is one flat pair, with a count nested pairs.
    assert_eq!(
        run_as(&db, &mut c, &["ZPOPMIN", "z"]),
        Frame::Array(vec![bulk("a"), Frame::Double(1.5)])
    );
    assert!(matches!(
        run_as(&db, &mut c, &["ZPOPMIN", "z", "1"]),
        Frame::Pairs(_)
    ));
    assert_eq!(
        run_as(&db, &mut c, &["SMEMBERS", "s"]),
        Frame::Set(vec![bulk("m")])
    );
    assert!(matches!(
        run_as(&db, &mut c, &["CONFIG", "GET", "port"]),
        Frame::Map(_)
    ));
    assert!(matches!(
        run_as(&db, &mut c, &["INFO", "server"]),
        Frame::Verbatim(_)
    ));
    let Frame::Verbatim(info) = run_as(&db, &mut c, &["CLIENT", "INFO"]) else {
        panic!("CLIENT INFO is verbatim text");
    };
    assert!(String::from_utf8_lossy(&info).contains(" resp=3 "));
    // Lua: typed returns, and RESP3 conversions after redis.setresp(3).
    assert_eq!(
        run_as(&db, &mut c, &["EVAL", "return {double=2.5}", "0"]),
        Frame::Double(2.5)
    );
    assert_eq!(
        run_as(&db, &mut c, &["EVAL", "return true", "0"]),
        Frame::Integer(1)
    );
    assert_eq!(
        run_as(&db, &mut c, &["EVAL", "redis.setresp(3); return true", "0"]),
        Frame::Boolean(true)
    );
    assert_eq!(
        run_as(
            &db,
            &mut c,
            &[
                "EVAL",
                "redis.setresp(3); return redis.call('hgetall', 'h').map.f",
                "0"
            ]
        ),
        bulk("v")
    );
    assert_eq!(
        run_as(
            &db,
            &mut c,
            &[
                "EVAL",
                "redis.setresp(3); return tostring(redis.call('get', 'nope'))",
                "0"
            ]
        ),
        bulk("nil")
    );
    // A subscribed RESP3 connection can still run commands.
    run_as(&db, &mut c, &["SUBSCRIBE", "ch"]);
    assert_eq!(run_as(&db, &mut c, &["GET", "nope"]), Frame::Null);
    assert_eq!(run_as(&db, &mut c, &["PING"]), Frame::Simple("PONG".into()));
    // RESET goes back to RESP2.
    run_as(&db, &mut c, &["RESET"]);
    assert!(!c.resp3());
    assert_eq!(
        run_as(&db, &mut c, &["HGETALL", "h"]),
        Frame::Array(vec![bulk("f"), bulk("v")])
    );
}

#[test]
fn hello_can_authenticate() {
    let (db, mut c) = locked_db();
    let reply = run_as(&db, &mut c, &["HELLO", "2"]);
    assert!(matches!(reply, Frame::Error(e) if e.starts_with("NOAUTH HELLO must be called")));
    assert_eq!(
        run_as(&db, &mut c, &["HELLO", "2", "AUTH", "default", "bad"]),
        Frame::error("WRONGPASS invalid username-password pair or user is disabled.")
    );
    assert_eq!(
        run_as(&db, &mut c, &["HELLO", "2", "auth", "default"]),
        Frame::error("ERR Syntax error in HELLO option 'auth'")
    );
    assert_eq!(
        run_as(&db, &mut c, &["HELLO", "x"]),
        Frame::error("ERR Protocol version is not an integer or out of range")
    );
    assert_eq!(
        run_as(&db, &mut c, &["HELLO", "4"]),
        Frame::error("NOPROTO unsupported protocol version")
    );
    let Frame::Array(fields) = run_as(
        &db,
        &mut c,
        &["HELLO", "2", "AUTH", "default", "s3cret", "SETNAME", "w1"],
    ) else {
        panic!("expected the server info");
    };
    assert_eq!(fields[6..8], [bulk("id"), Frame::Integer(c.id as i64)]);
    assert_eq!(run_as(&db, &mut c, &["CLIENT", "GETNAME"]), bulk("w1"));
    assert_eq!(
        run_as(&db, &mut c, &["CLIENT", "SETNAME", "has space"]),
        Frame::error("ERR Client names cannot contain spaces, newlines or special characters.")
    );
}

#[test]
fn auth_without_a_password() {
    let db = Db::new();
    let (mut c, _i) = Client::new(db.hub().clone());
    assert!(matches!(
        run_as(&db, &mut c, &["AUTH", "x"]),
        Frame::Error(e) if e.starts_with("ERR AUTH <password> called without any password")
    ));
    assert_eq!(
        run_as(&db, &mut c, &["AUTH", "default", "anything"]),
        Frame::ok()
    );
    assert_eq!(
        run_as(&db, &mut c, &["AUTH", "bob", "x"]),
        Frame::error("WRONGPASS invalid username-password pair or user is disabled.")
    );
}

fn memory_db(policy: crate::evict::Policy, maxmemory: u64) -> Db {
    Db::with_config(crate::config::Config {
        maxmemory,
        maxmemory_policy: policy,
        ..crate::config::Config::in_memory()
    })
}

#[test]
fn deny_oom_commands_are_known() {
    for name in crate::evict::DENY_OOM {
        assert!(
            table::arity_of(name).is_some(),
            "{}",
            String::from_utf8_lossy(name)
        );
    }
}

#[test]
fn over_the_limit_without_eviction_refuses_growing_writes() {
    use crate::evict::Policy;
    // One byte: always over the limit.
    let db = memory_db(Policy::NoEviction, 1);
    let (mut c, _i) = Client::new(db.hub().clone());
    let oom = Frame::error("OOM command not allowed when used memory > 'maxmemory'.");
    assert_eq!(run_as(&db, &mut c, &["SET", "k", "v"]), oom);
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), Frame::Null);
    assert_eq!(run_as(&db, &mut c, &["DEL", "k"]), Frame::Integer(0));
    run_as(&db, &mut c, &["MULTI"]);
    assert_eq!(run_as(&db, &mut c, &["LPUSH", "l", "x"]), oom);
    assert_eq!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::error("EXECABORT Transaction discarded because of previous errors.")
    );
    // Queued before memory ran out: EXEC itself is refused.
    let unlimited = memory_db(Policy::NoEviction, 0);
    let (mut c2, _i2) = Client::new(unlimited.hub().clone());
    run_as(&unlimited, &mut c2, &["MULTI"]);
    run_as(&unlimited, &mut c2, &["SET", "a", "1"]);
    std::mem::swap(&mut c, &mut c2);
    assert!(matches!(
        run_as(&db, &mut c, &["EXEC"]),
        Frame::Error(e) if e.starts_with("EXECABORT Transaction discarded because of: OOM")
    ));
}

#[test]
fn eviction_policies_pick_the_right_keys() {
    use crate::evict::Policy;
    let fill = |db: &Db| {
        for i in 0..50 {
            run(db, &["SET", &format!("plain:{i}"), "v"]);
            run(
                db,
                &[
                    "SET",
                    &format!("ttl:{i}"),
                    "v",
                    "EX",
                    &format!("{}", 1000 + i),
                ],
            );
        }
    };
    let evict_down_to = |db: &Db, keep: usize| {
        let mut ks = db.lock();
        memory::make_room(&mut ks, db, |ks| ks.len() > keep)
    };

    // volatile-* only touch keys with a TTL, and give up when none is left.
    for policy in [
        Policy::VolatileLru,
        Policy::VolatileRandom,
        Policy::VolatileTtl,
        Policy::VolatileLfu,
    ] {
        let db = memory_db(policy, 0);
        fill(&db);
        assert!(evict_down_to(&db, 60), "{policy:?}");
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(60));
        assert!(!evict_down_to(&db, 10), "{policy:?}");
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(50), "{policy:?}");
        assert_eq!(db.lock().evicted, 50);
    }

    // volatile-ttl evicts the soonest deadlines first.
    let db = memory_db(Policy::VolatileTtl, 0);
    fill(&db);
    evict_down_to(&db, 90);
    assert_eq!(run(&db, &["EXISTS", "ttl:9"]), Frame::Integer(0));
    assert_eq!(run(&db, &["EXISTS", "ttl:10"]), Frame::Integer(1));

    // allkeys-* may take any key; noeviction takes none.
    for policy in [
        Policy::AllKeysLru,
        Policy::AllKeysRandom,
        Policy::AllKeysLfu,
    ] {
        let db = memory_db(policy, 0);
        fill(&db);
        run(&db, &["SELECT", "3"]);
        assert!(evict_down_to(&db, 0), "{policy:?}");
    }
    let db = memory_db(Policy::NoEviction, 0);
    fill(&db);
    assert!(!evict_down_to(&db, 0));
}

#[test]
fn evictions_are_logged_as_deletes_and_wake_watchers() {
    use crate::evict::Policy;
    let db = memory_db(Policy::AllKeysRandom, 0);
    let (mut c, _i) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["SET", "w", "1"]);
    run_as(&db, &mut c, &["WATCH", "w"]);
    {
        let mut ks = db.lock();
        memory::make_room(&mut ks, &db, |ks| !ks.is_empty());
    }
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "w", "2"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);
}

#[test]
fn memory_and_object_introspection() {
    let db = Db::new();
    run(&db, &["SET", "s", "hello"]);
    run(&db, &["RPUSH", "l", "a", "b", "c"]);
    let Frame::Integer(small) = run(&db, &["MEMORY", "USAGE", "s"]) else {
        panic!()
    };
    run(&db, &["SET", "big", &"x".repeat(10_000)]);
    let Frame::Integer(big) = run(&db, &["MEMORY", "USAGE", "big", "SAMPLES", "0"]) else {
        panic!()
    };
    assert!(small > 20 && small < 500, "{small}");
    assert!(big > 10_000 && big < 11_000, "{big}");
    assert!(matches!(run(&db, &["MEMORY", "USAGE", "l"]), Frame::Integer(n) if n > 0));
    assert_eq!(run(&db, &["MEMORY", "USAGE", "nokey"]), Frame::Null);
    assert_eq!(
        run(&db, &["MEMORY", "USAGE", "s", "SAMPLES", "-1"]),
        syntax_error()
    );
    assert_eq!(run(&db, &["MEMORY", "USAGE", "s", "FOO"]), syntax_error());
    assert_eq!(
        run(&db, &["MEMORY", "FOO"]),
        Frame::error("ERR unknown subcommand 'FOO'. Try MEMORY HELP.")
    );
    assert_eq!(run(&db, &["OBJECT", "IDLETIME", "s"]), Frame::Integer(0));
    let Frame::Bulk(info) = run(&db, &["INFO"]) else {
        panic!()
    };
    let info = String::from_utf8(info).unwrap();
    assert!(info.contains("maxmemory_policy:noeviction\r\n"), "{info}");
    assert!(info.contains("evicted_keys:0\r\n"));
}

/// The error text of a reply, panicking on anything else.
fn err_text(f: Frame) -> String {
    match f {
        Frame::Error(e) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn eval_number_arguments_keep_their_precision() {
    let db = Db::new();
    // Lua's own tostring gives 1.7971227998351e+15; redis.call must not.
    let cases = [
        ("1797122799835123", "1797122799835123"),
        ("7361117384503297", "7361117384503297"),
        ("-42", "-42"),
        ("1.5", "1.5"),
        ("0.1", "0.1"),
        ("1/0", "inf"),
        ("-1/0", "-inf"),
    ];
    for (lua, want) in cases {
        let script = format!("redis.call('SET', 'n', {lua}); return redis.call('GET', 'n')");
        assert_eq!(run(&db, &["EVAL", &script, "0"]), bulk(want), "{lua}");
    }
    run(&db, &["DEL", "z"]);
    run(
        &db,
        &[
            "EVAL",
            "redis.call('ZADD', 'z', 7361117384503297, 'm')",
            "0",
        ],
    );
    assert_eq!(run(&db, &["ZSCORE", "z", "m"]), bulk("7361117384503297"));
}

#[test]
fn eval_converts_replies_both_ways() {
    let db = Db::new();
    assert_eq!(run(&db, &["EVAL", "return 1", "0"]), Frame::Integer(1));
    assert_eq!(run(&db, &["EVAL", "return 3.99", "0"]), Frame::Integer(3));
    assert_eq!(run(&db, &["EVAL", "return 'x'", "0"]), bulk("x"));
    assert_eq!(run(&db, &["EVAL", "return true", "0"]), Frame::Integer(1));
    assert_eq!(run(&db, &["EVAL", "return false", "0"]), Frame::Null);
    assert_eq!(run(&db, &["EVAL", "return nil", "0"]), Frame::Null);
    // Arrays stop at the first nil.
    assert_eq!(
        run(&db, &["EVAL", "return {1, 'a', nil, 2}", "0"]),
        Frame::Array(vec![Frame::Integer(1), bulk("a")])
    );
    assert_eq!(
        run(&db, &["EVAL", "return {ok='FINE'}", "0"]),
        Frame::Simple("FINE".into())
    );
    assert_eq!(
        run(&db, &["EVAL", "return {err='BAD thing'}", "0"]),
        Frame::error("BAD thing")
    );
    assert_eq!(
        run(&db, &["EVAL", "return redis.error_reply('My Error')", "0"]),
        Frame::error("My Error")
    );
    assert_eq!(
        run(&db, &["EVAL", "return redis.status_reply('OKAY')", "0"]),
        Frame::Simple("OKAY".into())
    );
    // Keys and arguments.
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "return {KEYS[1], KEYS[2], ARGV[1]}",
                "2",
                "a",
                "b",
                "c"
            ]
        ),
        bulks(&["a", "b", "c"])
    );
    // Replies coming into Lua.
    run(&db, &["RPUSH", "l", "x", "y"]);
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "local r = redis.call('LRANGE', KEYS[1], 0, -1) return #r",
                "1",
                "l"
            ]
        ),
        Frame::Integer(2)
    );
    assert_eq!(
        run(
            &db,
            &["EVAL", "return type(redis.call('GET', 'nokey'))", "0"]
        ),
        bulk("boolean")
    );
    assert_eq!(
        run(&db, &["EVAL", "return redis.call('SET', 'k', 'v').ok", "0"]),
        bulk("OK")
    );
}

#[test]
fn eval_errors_match_the_reference_server() {
    let db = Db::new();
    assert_eq!(
        err_text(run(&db, &["EVAL", "return 1", "2", "a"])),
        "ERR Number of keys can't be greater than number of args"
    );
    assert_eq!(
        err_text(run(&db, &["EVAL", "return 1", "-1"])),
        "ERR Number of keys can't be negative"
    );
    assert_eq!(
        err_text(run(&db, &["EVAL", "return 1", "x"])),
        "ERR value is not an integer or out of range"
    );
    assert!(
        err_text(run(&db, &["EVAL", "return (", "0"])).starts_with("ERR Error compiling script")
    );
    run(&db, &["SET", "s", "v"]);
    let e = err_text(run(&db, &["EVAL", "return redis.call('INCR', 's')", "0"]));
    assert!(
        e.starts_with("ERR value is not an integer or out of range script: "),
        "{e}"
    );
    assert!(e.ends_with(", on @user_script:1."), "{e}");
    let e = err_text(run(
        &db,
        &["EVAL", "\nreturn redis.call('LPUSH', 's', 'x')", "0"],
    ));
    assert!(e.starts_with("WRONGTYPE"), "{e}");
    assert!(e.ends_with("on @user_script:2."), "{e}");
    let e = err_text(run(&db, &["EVAL", "return redis.call('NOPE')", "0"]));
    assert!(
        e.starts_with("ERR Unknown Redis command called from script"),
        "{e}"
    );
    let e = err_text(run(
        &db,
        &["EVAL", "return redis.call('EVAL', 'return 1', 0)", "0"],
    ));
    assert!(
        e.contains("This Redis command is not allowed from script"),
        "{e}"
    );
    // pcall hands the error back as a table.
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "local r = redis.pcall('INCR', 's') return r.err",
                "0"
            ]
        ),
        bulk("ERR value is not an integer or out of range")
    );
    let e = err_text(run(&db, &["EVAL", "error('boom')", "0"]));
    assert!(e.starts_with("ERR user_script:1: boom script: "), "{e}");
    assert_eq!(
        err_text(run(&db, &["EVAL", "error({err='CUSTOM no'})", "0"]))
            .split(" script:")
            .next(),
        Some("CUSTOM no")
    );
    let e = err_text(run(&db, &["EVAL", "return cjson.decode('{')", "0"]));
    assert!(e.starts_with("ERR user_script:1: Expected value"), "{e}");
}

#[test]
fn scripts_are_sandboxed() {
    let db = Db::new();
    let e = err_text(run(&db, &["EVAL", "x = 1", "0"]));
    assert!(e.contains("Attempt to modify a readonly table"), "{e}");
    let e = err_text(run(&db, &["EVAL", "return undefined_thing", "0"]));
    assert!(
        e.contains("Script attempted to access nonexistent global variable 'undefined_thing'"),
        "{e}"
    );
    for lib in [
        "io", "require", "dofile", "loadfile", "debug", "package", "setfenv",
    ] {
        let e = err_text(run(&db, &["EVAL", &format!("return {lib}"), "0"]));
        assert!(e.contains("nonexistent global"), "{lib}: {e}");
    }
    let e = err_text(run(&db, &["EVAL", "string.foo = 1", "0"]));
    assert!(e.contains("readonly table"), "{e}");
    let e = err_text(run(&db, &["EVAL", "os.exit()", "0"]));
    assert!(
        e.contains("nonexistent") || e.contains("attempt to call"),
        "{e}"
    );
    assert_eq!(
        run(&db, &["EVAL", "return type(os.clock())", "0"]),
        bulk("number")
    );
    // Locals are fine, and nothing leaks between scripts.
    assert_eq!(
        run(&db, &["EVAL", "local x = 5 return x", "0"]),
        Frame::Integer(5)
    );
}

#[test]
fn script_libraries() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["EVAL", "return redis.sha1hex('')", "0"]),
        bulk("da39a3ee5e6b4b0d3255bfef95601890afd80709")
    );
    assert_eq!(
        run(&db, &["EVAL", "return cjson.encode({1, 2, 'x'})", "0"]),
        bulk("[1,2,\"x\"]")
    );
    assert_eq!(
        run(&db, &["EVAL", "return cjson.encode({a=1})", "0"]),
        bulk("{\"a\":1}")
    );
    assert_eq!(
        run(
            &db,
            &["EVAL", "return cjson.decode('{\"a\":[1,2]}').a[2]", "0"]
        ),
        Frame::Integer(2)
    );
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "return cjson.decode('[null]')[1] == cjson.null",
                "0"
            ]
        ),
        Frame::Integer(1)
    );
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "return {cmsgpack.unpack(cmsgpack.pack(1, 'two', {3}))}",
                "0"
            ]
        ),
        Frame::Array(vec![
            Frame::Integer(1),
            bulk("two"),
            Frame::Array(vec![Frame::Integer(3)])
        ])
    );
    assert_eq!(
        run(&db, &["EVAL", "return bit.band(12, 10)", "0"]),
        Frame::Integer(8)
    );
    assert_eq!(
        run(&db, &["EVAL", "return bit.tohex(255)", "0"]),
        bulk("000000ff")
    );
    assert_eq!(
        run(
            &db,
            &[
                "EVAL",
                "return struct.unpack('>H', struct.pack('>H', 513))",
                "0"
            ]
        ),
        Frame::Integer(513)
    );
}

#[test]
fn evalsha_and_the_script_cache() {
    let db = Db::new();
    let sha = "e0e1f9fabfc9d4800c877a703b823ac0578ff8db";
    assert_eq!(run(&db, &["SCRIPT", "LOAD", "return 1"]), bulk(sha));
    assert_eq!(run(&db, &["EVALSHA", sha, "0"]), Frame::Integer(1));
    assert_eq!(
        run(&db, &["EVALSHA", &sha.to_uppercase(), "0"]),
        Frame::Integer(1)
    );
    assert_eq!(run(&db, &["SCRIPT", "EXISTS", sha, "ffff"]), ints(&[1, 0]));
    assert_eq!(
        err_text(run(&db, &["EVALSHA", "ffff", "0"])),
        "NOSCRIPT No matching script. Please use EVAL."
    );
    // EVAL caches its script too.
    run(&db, &["EVAL", "return 2", "0"]);
    let two = crate::script::libs::sha1_hex(b"return 2");
    assert_eq!(run(&db, &["EVALSHA", &two, "0"]), Frame::Integer(2));
    assert_eq!(run(&db, &["SCRIPT", "FLUSH"]), Frame::ok());
    assert_eq!(run(&db, &["SCRIPT", "EXISTS", sha, &two]), ints(&[0, 0]));
    assert_eq!(run(&db, &["SCRIPT", "FLUSH", "ASYNC"]), Frame::ok());
    assert_eq!(
        err_text(run(&db, &["SCRIPT", "KILL"])),
        "NOTBUSY No scripts in execution right now."
    );
    // Scripts loaded by EVAL are evicted past the cache size; SCRIPT LOAD
    // ones never are.
    run(&db, &["SCRIPT", "LOAD", "return 1"]);
    for i in 0..crate::script::EVAL_CACHE + 10 {
        run(&db, &["EVAL", &format!("return {i}"), "0"]);
    }
    let first = crate::script::libs::sha1_hex(b"return 0");
    assert_eq!(run(&db, &["SCRIPT", "EXISTS", sha, &first]), ints(&[1, 0]));
}

#[test]
fn read_only_scripts_and_flags() {
    let db = Db::new();
    let e = err_text(run(
        &db,
        &["EVAL_RO", "return redis.call('SET', 'k', 'v')", "0"],
    ));
    assert!(
        e.starts_with("ERR Write commands are not allowed from read-only scripts"),
        "{e}"
    );
    run(&db, &["SET", "k", "v"]);
    assert_eq!(
        run(&db, &["EVAL_RO", "return redis.call('GET', 'k')", "0"]),
        bulk("v")
    );
    let e = err_text(run(
        &db,
        &[
            "EVAL",
            "#!lua flags=no-writes\nreturn redis.call('DEL', 'k')",
            "0",
        ],
    ));
    assert!(
        e.contains("Write commands are not allowed from read-only scripts"),
        "{e}"
    );
    let e = err_text(run(&db, &["EVAL", "#!lua flags=bogus\nreturn 1", "0"]));
    assert!(e.contains("Unexpected flag in script shebang"), "{e}");
    let e = err_text(run(&db, &["EVAL", "#!python\nreturn 1", "0"]));
    assert!(
        e.contains("Unexpected engine in script shebang: #!python"),
        "{e}"
    );
}

#[test]
fn scripts_run_in_the_callers_database_and_restore_it() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["SELECT", "3"]);
    run_as(&db, &mut c, &["SET", "k", "three"]);
    assert_eq!(
        run_as(
            &db,
            &mut c,
            &[
                "EVAL",
                "redis.call('SELECT', 5) redis.call('SET', 'k', 'five') return 1",
                "0"
            ]
        ),
        Frame::Integer(1)
    );
    // The script's SELECT doesn't stick.
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), bulk("three"));
    run_as(&db, &mut c, &["SELECT", "5"]);
    assert_eq!(run_as(&db, &mut c, &["GET", "k"]), bulk("five"));
}

#[test]
fn scripts_work_inside_transactions() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["MULTI"]);
    assert_eq!(
        run_as(
            &db,
            &mut c,
            &["EVAL", "return redis.call('INCR', 'n')", "0"]
        ),
        Frame::Simple("QUEUED".into())
    );
    run_as(&db, &mut c, &["INCR", "n"]);
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), ints(&[1, 2]));
}

/// Two keys, the first in a lower stripe than the second.
fn keys_in_order() -> (String, String) {
    use crate::db::stripe_of;
    let lo = (0..1000)
        .map(|i| format!("lo{i}"))
        .find(|k| stripe_of(k.as_bytes()) < crate::db::STRIPES / 8)
        .unwrap();
    let hi = (0..1000)
        .map(|i| format!("hi{i}"))
        .find(|k| stripe_of(k.as_bytes()) > crate::db::STRIPES * 7 / 8)
        .unwrap();
    (lo, hi)
}

fn needs_exclusive(db: &Db, body: &str) -> Option<bool> {
    db.scripting()
        .needs_exclusive(&crate::script::libs::sha1_hex(body.as_bytes()))
}

#[test]
fn scripts_reaching_past_their_keys_move_to_the_exclusive_path() {
    let db = Db::new();
    let (lo, hi) = keys_in_order();
    // The hash is seeded per process: the declared key must not share
    // `other`'s stripe, or reading `other` wouldn't reach past it.
    let a = (0..1000)
        .map(|i| format!("a{i}"))
        .find(|k| crate::db::stripe_of(k.as_bytes()) != crate::db::stripe_of(b"other"))
        .unwrap();
    run(&db, &["SET", "other", "o"]);
    run(&db, &["SET", &a, "x"]);
    // Declared keys only: stays shared.
    let plain = "return redis.call('INCR', KEYS[1])";
    assert_eq!(run(&db, &["EVAL", plain, "1", "n"]), Frame::Integer(1));
    assert_eq!(needs_exclusive(&db, plain), Some(false));
    // Reads an undeclared key before writing: reruns exclusively.
    let reads = "return redis.call('GET', KEYS[1]) .. redis.call('GET', 'other')";
    assert_eq!(run(&db, &["EVAL", reads, "1", &a]), bulk("xo"));
    assert_eq!(needs_exclusive(&db, reads), Some(true));
    assert_eq!(run(&db, &["EVAL", reads, "1", &a]), bulk("xo"));
    // Writes, then an undeclared key above every held stripe: taken in order.
    let writes = "redis.call('INCR', KEYS[1]) redis.call('INCR', ARGV[1]) \
                  return redis.call('GET', KEYS[1]) .. redis.call('GET', ARGV[1])";
    assert_eq!(run(&db, &["EVAL", writes, "1", &lo, &hi]), bulk("11"));
    assert_eq!(needs_exclusive(&db, writes), Some(true));
    assert_eq!(run(&db, &["EVAL", writes, "1", &lo, &hi]), bulk("22"));
    // A redis.call the script catches with pcall can't keep it going.
    let caught = "pcall(redis.call, 'SET', 'other', 'p') return redis.call('INCR', KEYS[1])";
    assert_eq!(run(&db, &["EVAL", caught, "1", "c"]), Frame::Integer(1));
    assert_eq!(run(&db, &["GET", "other"]), bulk("p"));
    assert_eq!(run(&db, &["GET", "c"]), bulk("1"));
    // SELECT and keyspace-wide commands need the whole keyspace.
    let select = "redis.call('SELECT', 2) return redis.call('SET', KEYS[1], 's')";
    assert_eq!(run(&db, &["EVAL", select, "1", "s"]), Frame::ok());
    assert_eq!(needs_exclusive(&db, select), Some(true));
    let dbsize = "redis.call('SET', KEYS[1], 'd') return redis.call('DBSIZE')";
    assert_eq!(run(&db, &["EVAL", dbsize, "1", "d"]), Frame::Integer(7));
    // A write to a big value (too costly to save first) too.
    for i in 0..200 {
        run(&db, &["RPUSH", "big", &i.to_string()]);
    }
    let push = "return redis.call('RPUSH', KEYS[1], 'x')";
    assert_eq!(run(&db, &["EVAL", push, "1", "big"]), Frame::Integer(201));
    assert_eq!(needs_exclusive(&db, push), Some(true));
    // Read-only and no-writes scripts behave as before.
    let e = err_text(run(
        &db,
        &["EVAL_RO", "return redis.call('SET', KEYS[1], 1)", "1", "r"],
    ));
    assert!(
        e.starts_with("ERR Write commands are not allowed from read-only scripts"),
        "{e}"
    );
    assert_eq!(run(&db, &["EXISTS", "r"]), Frame::Integer(0));
}

/// A script that has written and then needs a stripe it can't take
/// without risking a deadlock puts its writes back and reruns with the
/// keyspace held exclusively: nobody sees half of it.
#[test]
fn a_script_moving_after_a_write_leaves_nothing_behind() {
    use crate::db::stripe_of;
    let db = Db::new();
    let (lo, hi) = keys_in_order();
    run(&db, &["SET", &hi, "old"]);
    let body = format!(
        "redis.call('SET', KEYS[1], 'new') redis.call('SET', '{lo}', 'x') \
         return redis.call('GET', KEYS[1])"
    );
    let sha = crate::script::libs::sha1_hex(body.as_bytes());
    let shared = db.shared();
    let held = shared
        .store(0)
        .unwrap()
        .lock_stripes(crate::db::StripeMask::of(stripe_of(lo.as_bytes())));
    let (db2, h) = (db.clone(), hi.clone());
    let script = std::thread::spawn(move || run(&db2, &["EVAL", &body, "1", &h]));
    // It writes `hi`, fails to take `lo`'s stripe, marks itself...
    while db.scripting().needs_exclusive(&sha) != Some(true) {
        std::thread::yield_now();
    }
    // ...and once it lets go of `hi`'s stripe, `hi` is as it was.
    {
        let mut view = shared
            .store(0)
            .unwrap()
            .lock_stripes(crate::db::StripeMask::of(stripe_of(hi.as_bytes())));
        let entry = view.get(hi.as_bytes()).unwrap();
        assert!(matches!(&entry.value, Value::Str(v) if &v[..] == b"old"));
    }
    assert!(!script.is_finished());
    drop(held);
    drop(shared);
    assert_eq!(script.join().unwrap(), bulk("new"));
    assert_eq!(run(&db, &["GET", &lo]), bulk("x"));
    assert_eq!(run(&db, &["GET", &hi]), bulk("new"));
}

/// Scripts lock only their keys' stripes: one waiting for a busy stripe
/// holds its Lua state, and a script on other keys still runs.
#[test]
fn scripts_on_different_keys_run_at_the_same_time() {
    use crate::db::stripe_of;
    let db = Db::new();
    let s = |k: &str| stripe_of(k.as_bytes());
    let c = (0..1000)
        .map(|i| format!("c{i}"))
        .find(|k| s(k) != s("a"))
        .unwrap();
    let b = (0..1000)
        .map(|i| format!("b{i}"))
        .find(|k| s(k) != s("a") && s(k) != s(&c))
        .unwrap();
    let shared = db.shared();
    let held = shared
        .store(0)
        .unwrap()
        .lock_stripes(crate::db::StripeMask::of(s(&c)));
    let (db2, c2) = (db.clone(), c.clone());
    let waiting = std::thread::spawn(move || {
        run(
            &db2,
            &[
                "EVAL",
                "redis.call('SET', KEYS[1], 1) return redis.call('INCR', KEYS[2])",
                "2",
                "a",
                &c2,
            ],
        )
    });
    std::thread::sleep(std::time::Duration::from_millis(50));
    let (tx, rx) = std::sync::mpsc::channel();
    let (db3, b3) = (db.clone(), b.clone());
    std::thread::spawn(move || {
        tx.send(run(
            &db3,
            &["EVAL", "return redis.call('INCR', KEYS[1])", "1", &b3],
        ))
        .unwrap();
    });
    let other = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("a script on other keys runs");
    assert_eq!(other, Frame::Integer(1));
    assert!(!waiting.is_finished());
    drop(held);
    drop(shared);
    assert_eq!(waiting.join().unwrap(), Frame::Integer(1));
    assert_eq!(run(&db, &["GET", "a"]), bulk("1"));
}

/// A script's write on the shared path aborts another client's EXEC.
#[test]
fn script_writes_invalidate_watches() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    run_as(&db, &mut c, &["WATCH", "w"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["SET", "w", "mine"]);
    let body = "return redis.call('SET', KEYS[1], 'script')";
    assert_eq!(run(&db, &["EVAL", body, "1", "w"]), Frame::ok());
    assert_eq!(needs_exclusive(&db, body), Some(false));
    assert_eq!(run_as(&db, &mut c, &["EXEC"]), Frame::NullArray);
    assert_eq!(run(&db, &["GET", "w"]), bulk("script"));
}

fn text(f: Frame) -> String {
    match f {
        Frame::Bulk(b) => String::from_utf8(b).unwrap(),
        other => panic!("not a bulk string: {other:?}"),
    }
}

#[test]
fn config_get_and_set() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["CONFIG", "GET", "maxmemory*"]),
        Frame::Array(vec![
            bulk("maxmemory"),
            bulk("0"),
            bulk("maxmemory-policy"),
            bulk("noeviction"),
            bulk("maxmemory-samples"),
            bulk("5"),
        ])
    );
    assert_eq!(
        run(
            &db,
            &[
                "CONFIG",
                "SET",
                "maxmemory",
                "10mb",
                "maxmemory-policy",
                "allkeys-lru"
            ]
        ),
        Frame::ok()
    );
    assert_eq!(db.persistence().live.maxmemory(), 10 * 1024 * 1024);
    assert_eq!(
        run(&db, &["CONFIG", "GET", "maxmemory-policy"]),
        Frame::Array(vec![bulk("maxmemory-policy"), bulk("allkeys-lru")])
    );
    // Nothing applies when one pair is bad.
    assert_eq!(
        err_text(run(
            &db,
            &["CONFIG", "SET", "timeout", "5", "maxmemory", "lots"]
        )),
        "ERR CONFIG SET failed (possibly related to argument 'maxmemory') - argument must be a memory value"
    );
    assert_eq!(db.persistence().live.timeout(), 0);
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "maxmemory-samples", "0"])),
        "ERR CONFIG SET failed (possibly related to argument 'maxmemory-samples') - argument must be between 1 and 64 inclusive"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "timeout", "x"])),
        "ERR CONFIG SET failed (possibly related to argument 'timeout') - argument couldn't be parsed into an integer"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "port", "1"])),
        "ERR CONFIG SET failed (possibly related to argument 'port') - can't set immutable config"
    );
    assert_eq!(
        err_text(run(
            &db,
            &[
                "CONFIG",
                "SET",
                "lua-time-limit",
                "1",
                "busy-reply-threshold",
                "2"
            ]
        )),
        "ERR CONFIG SET failed (possibly related to argument 'busy-reply-threshold') - duplicate parameter"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "foo", "1"])),
        "ERR Unknown option or number of arguments for CONFIG SET - 'foo'"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "timeout", "1", "hz"])),
        "ERR Unknown option or number of arguments for CONFIG SET - 'timeout'"
    );
    assert_eq!(
        run(&db, &["CONFIG", "SET", "save", "60 100 10 5"]),
        Frame::ok()
    );
    assert_eq!(
        run(&db, &["CONFIG", "GET", "save"]),
        Frame::Array(vec![bulk("save"), bulk("60 100 10 5")])
    );
    assert_eq!(
        run(&db, &["CONFIG", "SET", "requirepass", "pw"]),
        Frame::ok()
    );
    assert!(db.persistence().live.has_password());
    assert_eq!(run(&db, &["CONFIG", "SET", "requirepass", ""]), Frame::ok());
    assert!(!db.persistence().live.has_password());
    assert_eq!(
        err_text(run(&db, &["CONFIG", "GET"])),
        "ERR wrong number of arguments for 'config|get' command"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "REWRITE"])),
        "ERR The server is running without a config file"
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "BOGUS"])),
        "ERR unknown subcommand 'BOGUS'. Try CONFIG HELP."
    );
    crate::evict::set_lfu(false);
}

#[test]
fn config_unixsocket_get_and_rewrite() {
    let dir = std::env::temp_dir().join(format!("nameokv-unixconf-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("k.conf");
    std::fs::write(&conf, "port 0\nunixsocket /run/k/k.sock\n").unwrap();
    let db = Db::with_config(crate::config::Config {
        port: 0,
        unixsocket: Some("/run/k/k.sock".into()),
        unixsocketperm: 0o770,
        unixsocketgroup: Some("valkey".into()),
        config_file: Some(conf.clone()),
        ..crate::config::Config::in_memory()
    });
    assert_eq!(
        run(&db, &["CONFIG", "GET", "unixsocket*"]),
        Frame::Array(vec![
            bulk("unixsocket"),
            bulk("/run/k/k.sock"),
            bulk("unixsocketgroup"),
            bulk("valkey"),
            bulk("unixsocketperm"),
            bulk("770"),
        ])
    );
    assert_eq!(
        err_text(run(&db, &["CONFIG", "SET", "unixsocketperm", "700"])),
        "ERR CONFIG SET failed (possibly related to argument 'unixsocketperm') - can't set immutable config"
    );
    assert_eq!(run(&db, &["CONFIG", "REWRITE"]), Frame::ok());
    let text = std::fs::read_to_string(&conf).unwrap();
    assert!(
        text.starts_with("port 0\nunixsocket /run/k/k.sock\n")
            && text.contains("\nunixsocketperm 770\n")
            && text.contains("\nunixsocketgroup valkey\n"),
        "{text}"
    );
    let reread = crate::conffile::load(Some(&conf), &[]).unwrap().config;
    assert_eq!(
        (
            reread.unixsocket,
            reread.unixsocketperm,
            reread.unixsocketgroup
        ),
        (Some("/run/k/k.sock".into()), 0o770, Some("valkey".into()))
    );
    std::fs::remove_dir_all(&dir).unwrap();

    // Without a socket: empty and 0, as in the reference server.
    assert_eq!(
        run(&Db::new(), &["CONFIG", "GET", "unixsocket*"]),
        Frame::Array(vec![
            bulk("unixsocket"),
            bulk(""),
            bulk("unixsocketgroup"),
            bulk(""),
            bulk("unixsocketperm"),
            bulk("0"),
        ])
    );
}

#[test]
fn info_sections_and_resetstat() {
    let db = Db::new();
    run(&db, &["SET", "k", "v"]);
    run(&db, &["GET", "k"]);
    run(&db, &["GET", "nope"]);
    run(&db, &["GET"]);
    let all = text(run(&db, &["INFO"]));
    for header in [
        "# Server",
        "# Clients",
        "# Memory",
        "# Persistence",
        "# Stats",
        "# Replication",
        "# CPU",
        "# Errorstats",
        "# Keyspace",
    ] {
        assert!(all.contains(header), "{header} missing");
    }
    assert!(!all.contains("# Commandstats"));
    assert!(
        all.contains("keyspace_hits:1\r\n") && all.contains("keyspace_misses:1\r\n"),
        "{all}"
    );
    assert!(all.contains("db0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n"));
    assert!(all.contains("errorstat_ERR:count=1\r\n"), "{all}");
    let cmds = text(run(&db, &["INFO", "commandstats"]));
    assert!(cmds.starts_with("# Commandstats\r\n"));
    assert!(cmds.contains("cmdstat_get:calls=2,"), "{cmds}");
    assert!(
        cmds.contains("cmdstat_get:") && cmds.contains("rejected_calls=1,failed_calls=0"),
        "{cmds}"
    );
    // Several sections come out in the usual order.
    let two = text(run(&db, &["INFO", "keyspace", "server"]));
    assert!(two.starts_with("# Server") && two.contains("\r\n\r\n# Keyspace"));
    assert_eq!(text(run(&db, &["INFO", "bogus"])), "");
    assert_eq!(run(&db, &["CONFIG", "RESETSTAT"]), Frame::ok());
    let after = text(run(&db, &["INFO", "stats", "commandstats"]));
    assert!(
        after.contains("keyspace_hits:0\r\n") && !after.contains("cmdstat_get"),
        "{after}"
    );
}

/// `cmdstat_<name>`'s calls, rejected and failed calls; zeros if absent.
fn calls_of(db: &Db, name: &str) -> (u64, u64, u64) {
    let all = text(run(db, &["INFO", "commandstats"]));
    let prefix = format!("cmdstat_{name}:");
    let Some(line) = all.lines().find_map(|l| l.strip_prefix(&prefix)) else {
        return (0, 0, 0);
    };
    let field = |f: &str| {
        line.split(',')
            .find_map(|kv| kv.strip_prefix(f)?.strip_prefix('='))
            .expect("the field is there")
            .parse()
            .unwrap()
    };
    (
        field("calls"),
        field("rejected_calls"),
        field("failed_calls"),
    )
}

fn error_counts(db: &Db) -> String {
    text(run(db, &["INFO", "errorstats"]))
        .lines()
        .filter_map(|l| l.strip_prefix("errorstat_"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// As Redis 8.6 counts them, on the shared path and on the exclusive one
/// (`DBSIZE`).
#[test]
fn commands_inside_exec_are_counted() {
    for exclusive in [false, true] {
        let db = Db::new();
        let (mut c, _inbox) = Client::new(db.hub().clone());
        run(&db, &["SET", "str", "x"]);
        run(&db, &["CONFIG", "RESETSTAT"]);
        run_as(&db, &mut c, &["MULTI"]);
        run_as(&db, &mut c, &["MSET", "a", "1", "b", "2"]);
        run_as(&db, &mut c, &["SETEX", "k", "10", "v"]);
        run_as(&db, &mut c, &["GET", "a"]);
        run_as(&db, &mut c, &["GET", "b"]);
        run_as(&db, &mut c, &["LPUSH", "str", "1"]);
        if exclusive {
            run_as(&db, &mut c, &["DBSIZE"]);
        }
        // Queued only: nothing ran yet.
        assert_eq!(calls_of(&db, "mset"), (0, 0, 0));
        run_as(&db, &mut c, &["EXEC"]);
        assert_eq!(calls_of(&db, "mset"), (1, 0, 0));
        assert_eq!(calls_of(&db, "setex"), (1, 0, 0), "under its own name");
        assert_eq!(calls_of(&db, "set"), (0, 0, 0));
        assert_eq!(calls_of(&db, "get"), (2, 0, 0));
        assert_eq!(calls_of(&db, "lpush"), (1, 0, 1));
        assert_eq!(calls_of(&db, "dbsize"), (u64::from(exclusive), 0, 0));
        assert_eq!(calls_of(&db, "exec"), (1, 0, 0));
        assert_eq!(error_counts(&db), "WRONGTYPE:count=1");
    }
}

/// A transaction given up by `EXEC` failed; the command refused while
/// queuing was rejected, and isn't in the slow log (logging it used to
/// drop the connection).
#[test]
fn a_command_refused_inside_multi() {
    let db = Db::new();
    let (mut c, _inbox) = Client::new(db.hub().clone());
    run(&db, &["CONFIG", "SET", "slowlog-log-slower-than", "0"]);
    run_as(&db, &mut c, &["MULTI"]);
    run_as(&db, &mut c, &["GET"]);
    run(&db, &["SLOWLOG", "RESET"]);
    run_as(&db, &mut c, &["EXEC"]);
    assert_eq!(calls_of(&db, "get"), (0, 1, 0));
    assert_eq!(calls_of(&db, "exec"), (1, 0, 1));
    assert_eq!(error_counts(&db), "ERR:count=1 EXECABORT:count=1");
}

/// Commands a script calls are counted, and their errors once, whether
/// the script fails with one, catches it or replies with it.
#[test]
fn commands_inside_scripts_are_counted() {
    let count = |script: &str, keys: &[&str]| {
        let db = Db::new();
        run(&db, &["SET", "str", "x"]);
        run(&db, &["CONFIG", "RESETSTAT"]);
        let n = keys.len().to_string();
        let mut cmd = vec!["EVAL", script, &n];
        cmd.extend(keys);
        run(&db, &cmd);
        db
    };
    let db = count(
        "redis.call('SETEX', 'k', 10, 'v') return redis.call('GET', 'k')",
        &["k"],
    );
    assert_eq!(calls_of(&db, "setex"), (1, 0, 0));
    assert_eq!(calls_of(&db, "get"), (1, 0, 0));
    assert_eq!(calls_of(&db, "eval"), (1, 0, 0));

    for (script, eval_failed) in [
        ("return redis.call('LPUSH', 'str', 1)", 1),
        ("return redis.pcall('LPUSH', 'str', 1)", 1),
        ("redis.pcall('LPUSH', 'str', 1) return 1", 0),
    ] {
        let db = count(script, &["str"]);
        assert_eq!(calls_of(&db, "lpush"), (1, 0, 1), "{script}");
        assert_eq!(calls_of(&db, "eval"), (1, 0, eval_failed), "{script}");
        assert_eq!(error_counts(&db), "WRONGTYPE:count=1", "{script}");
    }

    // Refused before it ran.
    let db = count("return redis.pcall('GET')", &[]);
    assert_eq!(calls_of(&db, "get"), (0, 1, 0));
    assert_eq!(error_counts(&db), "ERR:count=1");
    // The script's own error.
    let db = count("return redis.error_reply('MY error')", &[]);
    assert_eq!(error_counts(&db), "MY:count=1");

    // Starting over on the exclusive path counts the SET once.
    let db = count(
        "redis.call('SET', 'a', 1) redis.call('DBSIZE') return 1",
        &["a"],
    );
    assert_eq!(calls_of(&db, "set"), (1, 0, 0));
    assert_eq!(calls_of(&db, "dbsize"), (1, 0, 0));
}

#[test]
fn slowlog_records_slow_commands() {
    let db = Db::new();
    assert_eq!(
        run(&db, &["CONFIG", "SET", "slowlog-log-slower-than", "0"]),
        Frame::ok()
    );
    run(&db, &["SET", "k", "v"]);
    assert_eq!(run(&db, &["SLOWLOG", "LEN"]), Frame::Integer(2));
    // Newest first: SLOWLOG LEN itself, then the SET.
    let Frame::Array(entries) = run(&db, &["SLOWLOG", "GET", "2"]) else {
        panic!()
    };
    let Frame::Array(entry) = &entries[1] else {
        panic!()
    };
    assert_eq!(
        entry[3],
        Frame::Array(vec![bulk("SET"), bulk("k"), bulk("v")])
    );
    assert_eq!(
        run(&db, &["CONFIG", "SET", "slowlog-max-len", "1"]),
        Frame::ok()
    );
    // Everything is slow; only the newest entry stays.
    assert_eq!(run(&db, &["SLOWLOG", "LEN"]), Frame::Integer(1));
    assert_eq!(run(&db, &["SLOWLOG", "RESET"]), Frame::ok());
    assert_eq!(
        run(&db, &["CONFIG", "SET", "slowlog-log-slower-than", "-1"]),
        Frame::ok()
    );
    run(&db, &["SET", "k", "v"]);
    // Only SLOWLOG RESET itself (logged after it ran) is left.
    assert_eq!(run(&db, &["SLOWLOG", "LEN"]), Frame::Integer(1));
}

#[test]
fn command_introspection() {
    let db = Db::new();
    let Frame::Integer(n) = run(&db, &["COMMAND", "COUNT"]) else {
        panic!()
    };
    assert!(n > 100);
    let Frame::Array(info) = run(&db, &["COMMAND", "INFO", "get", "nosuch"]) else {
        panic!()
    };
    assert_eq!(info[1], Frame::NullArray);
    let Frame::Array(get) = &info[0] else {
        panic!()
    };
    assert_eq!(get[0], bulk("get"));
    assert_eq!(get[1], Frame::Integer(2));
    assert_eq!(
        run(&db, &["COMMAND", "GETKEYS", "MSET", "a", "1", "b", "2"]),
        Frame::Array(vec![bulk("a"), bulk("b")])
    );
    assert_eq!(
        err_text(run(&db, &["COMMAND", "GETKEYS", "PING"])),
        "ERR The command has no key arguments"
    );
    assert_eq!(
        run(
            &db,
            &["COMMAND", "LIST", "FILTERBY", "PATTERN", "client|set*"]
        ),
        Frame::Array(vec![bulk("client|setinfo"), bulk("client|setname")])
    );
    let Frame::Array(t) = run(&db, &["TIME"]) else {
        panic!()
    };
    assert_eq!(t.len(), 2);
}

#[test]
fn client_subcommands() {
    let db = Db::new();
    let hub = db.hub().clone();
    let (mut me, _a) =
        Client::connection(hub.clone(), "1.1.1.1:1".into(), "2.2.2.2:6379".into(), 5);
    let (other, _b) = Client::connection(hub.clone(), "1.1.1.1:2".into(), "2.2.2.2:6379".into(), 6);
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "SETNAME", "app"]),
        Frame::ok()
    );
    assert_eq!(run_as(&db, &mut me, &["CLIENT", "GETNAME"]), bulk("app"));
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "SETINFO", "LIB-NAME", "py"]),
        Frame::ok()
    );
    assert!(run_as(&db, &mut me, &["CLIENT", "SETINFO", "LIB-VER", "1 2"]).is_error());
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "NO-TOUCH", "on"]),
        Frame::ok()
    );
    let mine = text(run_as(&db, &mut me, &["CLIENT", "INFO"]));
    assert!(
        mine.contains(" name=app ") && mine.contains(" flags=T ") && mine.contains(" lib-name=py "),
        "{mine}"
    );
    assert!(mine.contains(" cmd=client|info "), "{mine}");
    let list = text(run_as(&db, &mut me, &["CLIENT", "LIST"]));
    assert_eq!(list.lines().count(), 2, "{list}");
    let id = other.id.to_string();
    let one = text(run_as(&db, &mut me, &["CLIENT", "LIST", "ID", &id]));
    assert!(
        one.starts_with(&format!("id={id} addr=1.1.1.1:2 ")),
        "{one}"
    );
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "KILL", "ADDR", "1.1.1.1:2"]),
        Frame::Integer(1)
    );
    assert!(other.info.is_killed());
    assert_eq!(
        err_text(run_as(&db, &mut me, &["CLIENT", "KILL", "9.9.9.9:9"])),
        "ERR No such client"
    );
    // SKIPME defaults to yes.
    let my_id = me.id.to_string();
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "KILL", "ID", &my_id]),
        Frame::Integer(0)
    );
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "PAUSE", "1000", "WRITE"]),
        Frame::ok()
    );
    assert_eq!(hub.clients.paused(), Some(crate::clients::PauseMode::Write));
    assert_eq!(run_as(&db, &mut me, &["CLIENT", "UNPAUSE"]), Frame::ok());
    assert_eq!(hub.clients.paused(), None);
    assert_eq!(
        err_text(run_as(&db, &mut me, &["CLIENT", "PAUSE", "1000", "SOME"])),
        "ERR CLIENT PAUSE mode must be WRITE or ALL"
    );
    assert_eq!(
        run_as(&db, &mut me, &["CLIENT", "UNBLOCK", &id]),
        Frame::Integer(0)
    );
    assert_eq!(
        err_text(run_as(&db, &mut me, &["CLIENT", "NOPE"])),
        "ERR unknown subcommand 'NOPE'. Try CLIENT HELP."
    );
    drop(other);
    assert_eq!(hub.clients.all().len(), 1);
}

#[test]
fn sorted_set_lex_ranges_and_store() {
    let db = Db::new();
    run(&db, &["ZADD", "z", "0", "a", "0", "b", "0", "c", "0", "d"]);
    assert_eq!(
        run(&db, &["ZRANGEBYLEX", "z", "[b", "(d"]),
        bulks(&["b", "c"])
    );
    assert_eq!(
        run(&db, &["ZREVRANGEBYLEX", "z", "+", "-", "LIMIT", "1", "2"]),
        bulks(&["c", "b"])
    );
    assert_eq!(
        run(&db, &["ZRANGE", "z", "(a", "+", "BYLEX", "LIMIT", "0", "2"]),
        bulks(&["b", "c"])
    );
    assert_eq!(run(&db, &["ZLEXCOUNT", "z", "-", "+"]), Frame::Integer(4));
    assert_eq!(
        run(&db, &["ZRANGEBYLEX", "z", "a", "c"]),
        Frame::error("ERR min or max not valid string range item")
    );
    assert!(run(&db, &["ZRANGE", "z", "-", "+", "BYLEX", "WITHSCORES"]).is_error());
    assert_eq!(
        run(&db, &["ZRANGESTORE", "dst", "z", "1", "2"]),
        Frame::Integer(2)
    );
    assert_eq!(run(&db, &["ZRANGE", "dst", "0", "-1"]), bulks(&["b", "c"]));
    assert_eq!(
        run(&db, &["ZRANGESTORE", "dst", "z", "5", "9"]),
        Frame::Integer(0)
    );
    assert_eq!(run(&db, &["EXISTS", "dst"]), Frame::Integer(0));
    assert_eq!(
        run(&db, &["ZREMRANGEBYLEX", "z", "-", "[b"]),
        Frame::Integer(2)
    );
    assert_eq!(run(&db, &["ZRANGE", "z", "0", "-1"]), bulks(&["c", "d"]));
}

#[test]
fn sorted_set_algebra() {
    let db = Db::new();
    run(&db, &["ZADD", "a", "1", "x", "2", "y"]);
    run(&db, &["ZADD", "b", "10", "y", "20", "z"]);
    run(&db, &["SADD", "s", "x", "w"]);
    assert_eq!(
        run(&db, &["ZUNION", "2", "a", "b", "WITHSCORES"]),
        bulks(&["x", "1", "y", "12", "z", "20"])
    );
    assert_eq!(
        run(
            &db,
            &[
                "ZINTER",
                "2",
                "a",
                "b",
                "WEIGHTS",
                "2",
                "1",
                "AGGREGATE",
                "MAX",
                "WITHSCORES"
            ]
        ),
        bulks(&["y", "10"])
    );
    assert_eq!(run(&db, &["ZDIFF", "2", "a", "b"]), bulks(&["x"]));
    // Plain sets count with score 1.
    assert_eq!(
        run(&db, &["ZINTER", "2", "a", "s", "WITHSCORES"]),
        bulks(&["x", "2"])
    );
    assert_eq!(
        run(&db, &["ZUNIONSTORE", "u", "2", "a", "b"]),
        Frame::Integer(3)
    );
    assert_eq!(
        run(&db, &["ZINTERSTORE", "u", "2", "a", "nokey"]),
        Frame::Integer(0)
    );
    assert_eq!(run(&db, &["EXISTS", "u"]), Frame::Integer(0));
    assert_eq!(run(&db, &["ZINTERCARD", "2", "a", "b"]), Frame::Integer(1));
    assert_eq!(
        run(&db, &["ZUNION", "0", "a"]),
        Frame::error("ERR at least 1 input key is needed for 'zunion' command")
    );
    assert_eq!(
        run(&db, &["ZUNION", "2", "a", "b", "WEIGHTS", "1"]),
        syntax_error()
    );
    assert_eq!(
        run(&db, &["SINTERCARD", "2", "s", "s", "LIMIT", "1"]),
        Frame::Integer(1)
    );
}

#[test]
fn random_members_and_fields() {
    let db = Db::new();
    run(&db, &["ZADD", "z", "1", "a", "2", "b", "3", "c"]);
    run(&db, &["HSET", "h", "f1", "v1", "f2", "v2"]);
    let len = |f: Frame| match f {
        Frame::Array(v) => v.len(),
        other => panic!("{other:?}"),
    };
    // A count at least the size gives everything, last first.
    assert_eq!(
        run(&db, &["ZRANDMEMBER", "z", "10"]),
        bulks(&["c", "b", "a"])
    );
    assert_eq!(len(run(&db, &["ZRANDMEMBER", "z", "-7", "WITHSCORES"])), 14);
    assert_eq!(len(run(&db, &["ZRANDMEMBER", "z", "2"])), 2);
    assert_eq!(len(run(&db, &["HRANDFIELD", "h", "-5", "WITHVALUES"])), 10);
    assert_eq!(run(&db, &["HRANDFIELD", "nokey"]), Frame::Null);
    assert_eq!(run(&db, &["HRANDFIELD", "h", "1", "foo"]), syntax_error());
}

#[test]
fn hgetdel_and_hgetex() {
    let db = Db::new();
    run(&db, &["HSET", "h", "a", "1", "b", "2", "c", "3"]);
    assert_eq!(
        run(&db, &["HGETDEL", "h", "FIELDS", "2", "a", "x"]),
        Frame::Array(vec![bulk("1"), Frame::Null])
    );
    assert_eq!(
        run(&db, &["HGETEX", "h", "PERSIST", "FIELDS", "1", "b"]),
        Frame::Array(vec![bulk("2")])
    );
    // An expiry that has passed deletes after reading.
    assert_eq!(
        run(&db, &["HGETEX", "h", "PX", "0", "FIELDS", "1", "b"]),
        Frame::Array(vec![bulk("2")])
    );
    assert_eq!(run(&db, &["HLEN", "h"]), Frame::Integer(1));
    assert_eq!(
        run(&db, &["HGETEX", "h", "EX", "100", "FIELDS", "1", "c"]),
        Frame::Array(vec![bulk("3")])
    );
    assert_eq!(
        run(&db, &["HGETDEL", "h", "FIELDS", "1", "c"]),
        Frame::Array(vec![bulk("3")])
    );
    assert_eq!(run(&db, &["EXISTS", "h"]), Frame::Integer(0));
    assert_eq!(
        run(&db, &["HGETDEL", "h", "FIELDS", "2", "a"]),
        Frame::error("ERR The `numfields` parameter must match the number of arguments")
    );
}

/// The hash tests again with every hash a table instead of packed.
#[test]
fn hash_commands_on_tables() {
    crate::limits::set(crate::limits::none());
    let db = Db::new();
    run(&db, &["HSET", "h", "f", "v"]);
    assert_eq!(run(&db, &["OBJECT", "ENCODING", "h"]), bulk("hashtable"));
    hashes();
    hsetex_without_field_ttls();
    hash_field_ttls();
    random_members_and_fields();
    hgetdel_and_hgetex();
    scan_family();
}

/// The set tests again with sets as packed strings, then as tables.
#[test]
fn set_commands_in_every_encoding() {
    crate::limits::set(crate::limits::Limits {
        set_intset_entries: 0,
        ..Default::default()
    });
    let db = Db::new();
    run(&db, &["SADD", "s", "1"]);
    assert_eq!(run(&db, &["OBJECT", "ENCODING", "s"]), bulk("listpack"));
    sets();
    scan_family();
    crate::limits::set(crate::limits::none());
    let db = Db::new();
    run(&db, &["SADD", "s", "1"]);
    assert_eq!(run(&db, &["OBJECT", "ENCODING", "s"]), bulk("hashtable"));
    sets();
    scan_family();
    sorted_set_algebra();
}

/// The sorted-set tests again with every sorted set a tree.
#[test]
fn sorted_set_commands_on_trees() {
    crate::limits::set(crate::limits::none());
    let db = Db::new();
    run(&db, &["ZADD", "z", "1", "a"]);
    assert_eq!(run(&db, &["OBJECT", "ENCODING", "z"]), bulk("skiplist"));
    sorted_sets();
    sorted_set_algebra();
    sorted_set_lex_ranges_and_store();
    zset_range_removal();
    random_members_and_fields();
    scan_family();
}

#[test]
fn zset_dump_restore_keeps_the_encoding() {
    let db = Db::new();
    run(
        &db,
        &[
            "ZADD",
            "small",
            "1",
            "a",
            "-2.5",
            "b",
            "inf",
            "c",
            "-inf",
            "d",
            "0.1",
            "e",
            "1e300",
            "f",
            "9007199254740993",
            "g",
            "3",
            "h",
        ],
    );
    for i in 0..200 {
        run(&db, &["ZADD", "big", &format!("{i}.25"), &format!("m{i}")]);
    }
    for (key, encoding, rdb_type) in [("small", "listpack", 17u8), ("big", "skiplist", 5)] {
        let Frame::Bulk(payload) = run(&db, &["DUMP", key]) else {
            panic!("no payload");
        };
        assert_eq!(payload[0], rdb_type, "{key}");
        let copy = format!("{key}-copy");
        let (mut client, _inbox) = Client::new(db.hub().clone());
        let restore = Frame::Array(vec![
            bulk("RESTORE"),
            bulk(&copy),
            bulk("0"),
            Frame::Bulk(payload),
        ]);
        let Outcome::Reply(reply) = execute(restore, &db, &mut client) else {
            panic!("no reply");
        };
        assert_eq!(reply, Frame::ok());
        assert_eq!(
            run(&db, &["ZRANGE", &copy, "0", "-1", "WITHSCORES"]),
            run(&db, &["ZRANGE", key, "0", "-1", "WITHSCORES"])
        );
        assert_eq!(run(&db, &["OBJECT", "ENCODING", &copy]), bulk(encoding));
    }
}

#[test]
fn set_encodings() {
    let db = Db::new();
    let enc = |k: &str| run(&db, &["OBJECT", "ENCODING", k]);
    run(
        &db,
        &[
            "CONFIG",
            "SET",
            "set-max-listpack-entries",
            "4",
            "set-max-intset-entries",
            "3",
        ],
    );
    run(&db, &["SADD", "i", "3", "1", "2"]);
    assert_eq!(enc("i"), bulk("intset"));
    // Intsets come back sorted, as upstream.
    assert_eq!(run(&db, &["SMEMBERS", "i"]), bulks(&["1", "2", "3"]));
    run(&db, &["SADD", "i", "x"]);
    assert_eq!(enc("i"), bulk("listpack"));
    run(&db, &["SADD", "i", "y"]);
    assert_eq!(enc("i"), bulk("hashtable"));
    assert_eq!(
        sorted(run(&db, &["SMEMBERS", "i"])),
        bulks(&["1", "2", "3", "x", "y"])
    );
    // A small result of a big set's algebra is compact again.
    run(&db, &["SADD", "small", "2", "x"]);
    assert_eq!(
        run(&db, &["SINTERSTORE", "dst", "i", "small"]),
        Frame::Integer(2)
    );
    assert_eq!(enc("dst"), bulk("listpack"));
    assert_eq!(
        run(&db, &["CONFIG", "GET", "set-max-intset-entries"]),
        bulks(&["set-max-intset-entries", "3"])
    );
}

#[test]
fn set_dump_restore_keeps_the_encoding() {
    let db = Db::new();
    run(&db, &["SADD", "ints", "-5", "70000", "5000000000"]);
    run(&db, &["SADD", "strs", "a", "b", "17"]);
    for i in 0..200 {
        run(&db, &["SADD", "big", &format!("m{i}")]);
    }
    for (key, encoding, rdb_type) in [
        ("ints", "intset", 11u8),
        ("strs", "listpack", 20),
        ("big", "hashtable", 2),
    ] {
        let Frame::Bulk(payload) = run(&db, &["DUMP", key]) else {
            panic!("no payload");
        };
        assert_eq!(payload[0], rdb_type, "{key}");
        let copy = format!("{key}-copy");
        let (mut client, _inbox) = Client::new(db.hub().clone());
        let restore = Frame::Array(vec![
            bulk("RESTORE"),
            bulk(&copy),
            bulk("0"),
            Frame::Bulk(payload),
        ]);
        let Outcome::Reply(reply) = execute(restore, &db, &mut client) else {
            panic!("no reply");
        };
        assert_eq!(reply, Frame::ok());
        assert_eq!(
            sorted(run(&db, &["SMEMBERS", &copy])),
            sorted(run(&db, &["SMEMBERS", key]))
        );
        assert_eq!(run(&db, &["OBJECT", "ENCODING", &copy]), bulk(encoding));
    }
}

#[test]
fn hash_encoding_follows_the_limits() {
    let db = Db::new();
    let enc = |k: &str| run(&db, &["OBJECT", "ENCODING", k]);
    assert_eq!(
        run(&db, &["CONFIG", "GET", "hash-max-*-entries"]),
        bulks(&[
            "hash-max-listpack-entries",
            "512",
            "hash-max-ziplist-entries",
            "512"
        ])
    );
    assert_eq!(
        run(
            &db,
            &[
                "CONFIG",
                "SET",
                "hash-max-listpack-entries",
                "2",
                "hash-max-ziplist-value",
                "8"
            ]
        ),
        Frame::ok()
    );
    assert_eq!(
        run(&db, &["CONFIG", "GET", "hash-max-listpack-value"]),
        bulks(&["hash-max-listpack-value", "8"])
    );
    assert!(run(&db, &["CONFIG", "SET", "hash-max-listpack-value", "-1"]).is_error());

    // Entries.
    run(&db, &["HSET", "a", "f1", "1", "f2", "2"]);
    assert_eq!(enc("a"), bulk("listpack"));
    run(&db, &["HSET", "a", "f3", "3"]);
    assert_eq!(enc("a"), bulk("hashtable"));
    run(&db, &["HDEL", "a", "f3", "f2"]);
    assert_eq!(enc("a"), bulk("hashtable"), "never converts back");
    // Value length, also when HINCRBYFLOAT makes a value longer.
    run(&db, &["HSET", "b", "f", "1"]);
    assert_eq!(run(&db, &["HINCRBYFLOAT", "b", "f", "0.5"]), bulk("1.5"));
    assert_eq!(enc("b"), bulk("listpack"));
    assert_eq!(
        run(&db, &["HINCRBYFLOAT", "b", "f", "0.123456789"]),
        bulk("1.623456789")
    );
    assert_eq!(enc("b"), bulk("hashtable"));
    assert_eq!(run(&db, &["HGET", "b", "f"]), bulk("1.623456789"));
    // Field length.
    run(&db, &["HSET", "c", "12345678", "v"]);
    assert_eq!(enc("c"), bulk("listpack"));
    run(&db, &["HSET", "c", "123456789", "v"]);
    assert_eq!(enc("c"), bulk("hashtable"));
    assert_eq!(run(&db, &["HLEN", "c"]), Frame::Integer(2));

    // New limits apply from a hash's next write on.
    run(&db, &["HSET", "d", "f", "v"]);
    run(&db, &["CONFIG", "SET", "hash-max-listpack-entries", "0"]);
    assert_eq!(enc("d"), bulk("listpack"));
    run(&db, &["HSET", "d", "g", "v"]);
    assert_eq!(enc("d"), bulk("hashtable"));
}

#[test]
fn hash_dump_restore_keeps_the_encoding() {
    let db = Db::new();
    run(&db, &["HSET", "small", "f", "v", "n", "42", "neg", "-7"]);
    for i in 0..600 {
        run(&db, &["HSET", "big", &format!("f{i}"), &i.to_string()]);
    }
    for (key, encoding, rdb_type) in [("small", "listpack", 16u8), ("big", "hashtable", 4)] {
        let Frame::Bulk(payload) = run(&db, &["DUMP", key]) else {
            panic!("no payload");
        };
        assert_eq!(payload[0], rdb_type, "{key}");
        let copy = format!("{key}-copy");
        let (mut client, _inbox) = Client::new(db.hub().clone());
        let restore = Frame::Array(vec![
            bulk("RESTORE"),
            bulk(&copy),
            bulk("0"),
            Frame::Bulk(payload),
        ]);
        let reply = match execute(restore, &db, &mut client) {
            Outcome::Reply(f) => f,
            _ => panic!("no reply"),
        };
        assert_eq!(reply, Frame::ok());
        assert_eq!(
            sorted(run(&db, &["HGETALL", &copy])),
            sorted(run(&db, &["HGETALL", key]))
        );
        assert_eq!(run(&db, &["OBJECT", "ENCODING", &copy]), bulk(encoding));
    }
}

#[test]
fn bitmaps() {
    let db = Db::new();
    assert_eq!(run(&db, &["SETBIT", "b", "7", "1"]), Frame::Integer(0));
    assert_eq!(run(&db, &["SETBIT", "b", "7", "1"]), Frame::Integer(1));
    assert_eq!(run(&db, &["GET", "b"]), bulk("\x01"));
    assert_eq!(run(&db, &["GETBIT", "b", "7"]), Frame::Integer(1));
    assert_eq!(run(&db, &["GETBIT", "b", "100"]), Frame::Integer(0));
    run(&db, &["SET", "s", "foobar"]);
    assert_eq!(run(&db, &["BITCOUNT", "s"]), Frame::Integer(26));
    assert_eq!(run(&db, &["BITCOUNT", "s", "1", "1"]), Frame::Integer(6));
    assert_eq!(
        run(&db, &["BITCOUNT", "s", "5", "30", "BIT"]),
        Frame::Integer(17)
    );
    assert_eq!(run(&db, &["BITPOS", "s", "1", "2"]), Frame::Integer(17));
    assert_eq!(run(&db, &["BITPOS", "nokey", "0"]), Frame::Integer(0));
    assert_eq!(run(&db, &["BITOP", "NOT", "n", "b"]), Frame::Integer(1));
    assert_eq!(run(&db, &["GET", "n"]), Frame::bulk(vec![0xfe]));
    assert_eq!(
        run(&db, &["BITOP", "ONE", "o", "b", "n"]),
        Frame::Integer(1)
    );
    assert_eq!(run(&db, &["GET", "o"]), Frame::bulk(vec![0xff]));
    assert!(run(&db, &["BITOP", "DIFF", "d", "b"]).is_error());
    assert_eq!(
        run(
            &db,
            &[
                "BITFIELD", "f", "SET", "u8", "0", "255", "INCRBY", "u8", "0", "1", "OVERFLOW",
                "FAIL", "INCRBY", "u8", "0", "-1", "GET", "i8", "0"
            ]
        ),
        Frame::Array(vec![
            Frame::Integer(0),
            Frame::Integer(0),
            Frame::Null,
            Frame::Integer(0)
        ])
    );
    assert_eq!(
        run(
            &db,
            &[
                "BITFIELD", "f", "OVERFLOW", "SAT", "INCRBY", "i4", "#1", "100"
            ]
        ),
        Frame::Array(vec![Frame::Integer(7)])
    );
    assert!(run(&db, &["BITFIELD_RO", "f", "SET", "u8", "0", "1"]).is_error());
    assert!(run(&db, &["BITFIELD", "f", "GET", "u64", "0"]).is_error());
}

#[test]
fn hyperloglog() {
    let db = Db::new();
    assert_eq!(run(&db, &["PFADD", "h"]), Frame::Integer(1));
    assert_eq!(run(&db, &["PFADD", "h", "a", "b", "c"]), Frame::Integer(1));
    assert_eq!(run(&db, &["PFADD", "h", "a"]), Frame::Integer(0));
    assert_eq!(run(&db, &["PFCOUNT", "h"]), Frame::Integer(3));
    run(&db, &["PFADD", "g", "c", "d"]);
    assert_eq!(run(&db, &["PFCOUNT", "h", "g", "nokey"]), Frame::Integer(4));
    assert_eq!(run(&db, &["PFMERGE", "m", "h", "g"]), Frame::ok());
    assert_eq!(run(&db, &["PFCOUNT", "m"]), Frame::Integer(4));
    run(&db, &["SET", "s", "plain"]);
    assert_eq!(
        run(&db, &["PFADD", "s", "x"]),
        Frame::error(crate::hll::NOT_HLL)
    );
    assert_eq!(run(&db, &["TYPE", "m"]), Frame::Simple("string".into()));
}

#[test]
fn dump_and_restore() {
    let db = Db::new();
    run(&db, &["RPUSH", "l", "a", "b"]);
    let Frame::Bulk(payload) = run(&db, &["DUMP", "l"]) else {
        panic!("no payload");
    };
    let restore = |parts: &[&[u8]]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.to_vec())).collect());
        match exec(&db, frame) {
            Outcome::Reply(f) => f,
            _ => panic!("unexpected outcome"),
        }
    };
    assert_eq!(restore(&[b"RESTORE", b"l2", b"0", &payload]), Frame::ok());
    assert_eq!(run(&db, &["LRANGE", "l2", "0", "-1"]), bulks(&["a", "b"]));
    assert_eq!(
        restore(&[b"RESTORE", b"l2", b"0", &payload]),
        Frame::error("BUSYKEY Target key name already exists.")
    );
    assert_eq!(
        restore(&[b"RESTORE", b"l2", b"5000", &payload, b"REPLACE"]),
        Frame::ok()
    );
    assert!(matches!(run(&db, &["PTTL", "l2"]), Frame::Integer(n) if n > 4000));
    let mut broken = payload.clone();
    *broken.last_mut().unwrap() ^= 1;
    assert_eq!(
        restore(&[b"RESTORE", b"l3", b"0", &broken]),
        Frame::error("ERR DUMP payload version or checksum are wrong")
    );
    // A payload from the reference server (RDB 13, listpack encoding).
    let reference: &[u8] = &[
        0x12, 0x01, 0x02, 0x0d, 0x0d, 0x00, 0x00, 0x00, 0x02, 0x00, 0x81, 0x61, 0x02, 0x81, 0x62,
        0x02, 0xff, 0x0d, 0x00, 0xca, 0x42, 0x83, 0x3a, 0x14, 0xf4, 0xcc, 0x71,
    ];
    assert_eq!(restore(&[b"RESTORE", b"l4", b"0", reference]), Frame::ok());
    assert_eq!(run(&db, &["LRANGE", "l4", "0", "-1"]), bulks(&["a", "b"]));
    assert_eq!(run(&db, &["DUMP", "nokey"]), Frame::Null);
    assert_eq!(run(&db, &["WAIT", "0", "0"]), Frame::Integer(0));
}

#[test]
fn group_reads_log_their_effects() {
    let db = Db::new();
    run(&db, &["XGROUP", "CREATE", "s", "g", "$", "MKSTREAM"]);
    run(&db, &["XADD", "s", "1-1", "f", "v"]);
    run(&db, &["XADD", "s", "2-1", "f", "v"]);
    let reply = run(&db, &["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"]);
    assert!(!reply.is_error());
    let effects = aof_entries(b"XREADGROUP", &[b"XREADGROUP".to_vec()], &reply);
    let words = |e: &Vec<Vec<u8>>| -> Vec<String> {
        e.iter()
            .map(|w| String::from_utf8_lossy(w).into())
            .collect()
    };
    // One forced claim per entry handed out, then the group's position.
    assert_eq!(effects.len(), 3);
    let claim = words(&effects[0]);
    assert_eq!(&claim[..6], ["XCLAIM", "s", "g", "c", "0", "1-1"]);
    assert_eq!(
        &claim[8..],
        ["RETRYCOUNT", "1", "FORCE", "JUSTID", "LASTID", "0-0"]
    );
    assert_eq!(
        words(&effects[2]),
        ["XGROUP", "SETID", "s", "g", "2-1", "ENTRIESREAD", "2"]
    );
    // Reading the history again changes nothing a replica must see.
    let reply = run(&db, &["XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", "0"]);
    assert!(aof_entries(b"XREADGROUP", &[b"XREADGROUP".to_vec()], &reply).is_empty());
    // Replaying the effects on a fresh database gives the same group.
    let replica = Db::new();
    run(&replica, &["XADD", "s", "1-1", "f", "v"]);
    run(&replica, &["XADD", "s", "2-1", "f", "v"]);
    run(&replica, &["XGROUP", "CREATE", "s", "g", "0"]);
    for e in &effects {
        let parts = words(e);
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        assert!(!run(&replica, &parts).is_error());
    }
    let pending = |db: &Db| run(db, &["XPENDING", "s", "g"]);
    assert_eq!(pending(&replica), pending(&db));
    let groups = |db: &Db| run(db, &["XINFO", "GROUPS", "s"]);
    assert_eq!(groups(&replica), groups(&db));
}

/// A subscriber to every keyspace event, with `flags` set on `db`.
struct Events {
    _client: Client,
    inbox: crate::pubsub::Inbox,
}

impl Events {
    fn new(db: &Db, flags: &str) -> Events {
        let set = ["CONFIG", "SET", "notify-keyspace-events", flags];
        assert_eq!(run(db, &set), Frame::ok());
        let (mut client, inbox) = Client::new(db.hub().clone());
        client.psubscribe(b"__key*__:*");
        Events {
            _client: client,
            inbox,
        }
    }

    /// `db:event key` of every `__keyevent@` message since the last call.
    fn take(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(msg) = self.inbox.try_recv() {
            let text = String::from_utf8_lossy(&msg).into_owned();
            let parts: Vec<&str> = text.split("\r\n").collect();
            if let Some(event) = parts[6].strip_prefix("__keyevent@") {
                out.push(format!("{} {}", event.replace("__", ""), parts[8]));
            }
        }
        out
    }
}

#[test]
fn keyspace_events_are_off_until_asked_for() {
    let db = Db::new();
    let mut ev = Events::new(&db, "");
    run(&db, &["SET", "k", "1"]);
    assert!(ev.inbox.try_recv().is_none());
    // A class without K or E publishes nothing.
    run(&db, &["CONFIG", "SET", "notify-keyspace-events", "A"]);
    run(&db, &["SET", "k", "1"]);
    assert!(ev.inbox.try_recv().is_none());
    run(&db, &["CONFIG", "SET", "notify-keyspace-events", "KE$"]);
    run(&db, &["SET", "k", "1"]);
    assert_eq!(
        String::from_utf8_lossy(&ev.inbox.try_recv().unwrap()),
        "*4\r\n$8\r\npmessage\r\n$10\r\n__key*__:*\r\n$16\r\n__keyspace@0__:k\r\n$3\r\nset\r\n"
    );
    assert_eq!(ev.take(), ["0:set k"]);
    let e = run(&db, &["CONFIG", "SET", "notify-keyspace-events", "Kq"]);
    assert!(e.is_error(), "{e:?}");
    let get = run(&db, &["CONFIG", "GET", "notify-keyspace-events"]);
    assert_eq!(
        get,
        Frame::Array(vec![bulk("notify-keyspace-events"), bulk("$KE")])
    );
}

#[test]
fn keyspace_events_of_expiry_and_eviction() {
    let db = Db::new();
    let mut ev = Events::new(&db, "Exeg");
    let past = std::time::Duration::from_millis(5);
    // Found by a read, by the sweeper, by DEL, and in another database.
    for key in ["read", "swept", "deleted"] {
        run(&db, &["SET", key, "1", "PX", "1"]);
    }
    {
        let (mut client, _inbox) = Client::new(db.hub().clone());
        run_as(&db, &mut client, &["SELECT", "3"]);
        run_as(&db, &mut client, &["SET", "far", "1", "PX", "1"]);
    }
    ev.take();
    std::thread::sleep(past);
    assert_eq!(run(&db, &["GET", "read"]), Frame::Null);
    assert_eq!(ev.take(), ["0:expired read"]);
    assert_eq!(run(&db, &["DEL", "deleted"]), Frame::Integer(0));
    assert_eq!(ev.take(), ["0:expired deleted"]);
    {
        let _events = db.notify_scope(0);
        db.lock().sweep_expired(100);
    }
    assert_eq!(ev.take(), ["0:expired swept", "3:expired far"]);
    // An expired key in a transaction that only reads.
    run(&db, &["SET", "k", "1", "PX", "1"]);
    std::thread::sleep(past);
    let (mut client, _inbox) = Client::new(db.hub().clone());
    ev.take();
    run_as(&db, &mut client, &["MULTI"]);
    run_as(&db, &mut client, &["GET", "k"]);
    run_as(&db, &mut client, &["EXEC"]);
    assert_eq!(ev.take(), ["0:expired k"]);

    // Evicted keys are `evicted`, not `del`.
    run(&db, &["SET", "a", "1"]);
    run(&db, &["SET", "b", "1"]);
    db.persistence()
        .live
        .set_maxmemory_policy(crate::evict::Policy::AllKeysRandom);
    assert!(super::memory::make_room(&mut db.lock(), &db, |ks| !ks.is_empty()));
    let mut evicted = ev.take();
    evicted.sort();
    assert_eq!(evicted, ["0:evicted a", "0:evicted b"]);
    // And the next DEL is heard again.
    run(&db, &["SET", "a", "1"]);
    run(&db, &["DEL", "a"]);
    assert_eq!(ev.take(), ["0:del a"]);
}

#[test]
fn keyspace_events_of_blocked_clients_and_transactions() {
    let db = Db::new();
    let mut ev = Events::new(&db, "EA");
    // A push that a blocked client takes at once: both happened.
    let (mut blocked, _inbox) = Client::new(db.hub().clone());
    let blpop = Frame::Array(["BLPOP", "q", "0"].map(bulk).to_vec());
    assert!(matches!(
        execute(blpop, &db, &mut blocked),
        Outcome::Block(_)
    ));
    run(&db, &["RPUSH", "q", "x"]);
    assert_eq!(ev.take(), ["0:rpush q", "0:lpop q", "0:del q"]);

    // A transaction that doesn't run publishes nothing.
    let (mut client, _inbox) = Client::new(db.hub().clone());
    run_as(&db, &mut client, &["WATCH", "w"]);
    run(&db, &["SET", "w", "1"]);
    ev.take();
    run_as(&db, &mut client, &["MULTI"]);
    run_as(&db, &mut client, &["SET", "w", "2"]);
    assert_eq!(run_as(&db, &mut client, &["EXEC"]), Frame::NullArray);
    assert!(ev.take().is_empty());
}

/// A script that starts over on the exclusive path publishes its events
/// once, and a script's `PUBLISH` keeps its place among them.
#[test]
fn keyspace_events_of_scripts() {
    let db = Db::new();
    let mut ev = Events::new(&db, "E$gx");
    // Too big to take back: the second write moves the run.
    let big = "x".repeat(100_000);
    run(&db, &["SET", "big", &big]);
    run(&db, &["SET", "gone", "1", "PX", "1"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    ev.take();
    let script = "redis.call('GET', KEYS[3]) redis.call('SET', KEYS[1], 1) \
                  redis.call('APPEND', KEYS[2], 'y')";
    run(&db, &["EVAL", script, "3", "a", "big", "gone"]);
    assert_eq!(ev.take(), ["0:expired gone", "0:set a", "0:append big"]);

    let script = "redis.call('SET', KEYS[1], 1) redis.call('PUBLISH', '__keyevent@9__:mine', 'p') \
                  redis.call('DEL', KEYS[1])";
    run(&db, &["EVAL", script, "1", "a"]);
    assert_eq!(ev.take(), ["0:set a", "9:mine p", "0:del a"]);
}

/// Events of one key go out in the order its changes happened, also when
/// threads run each other's commands (`Store::with_stripe`).
#[test]
fn keyspace_events_keep_each_keys_order() {
    let db = Db::new();
    let mut ev = Events::new(&db, "Egn");
    std::thread::scope(|s| {
        for t in 0..8 {
            let db = &db;
            s.spawn(move || {
                for i in 0..1000 {
                    if (i + t) % 2 == 0 {
                        run(db, &["SETNX", "hot", "1"]);
                    } else {
                        run(db, &["DEL", "hot"]);
                    }
                }
            });
        }
    });
    let seen = ev.take();
    assert!(!seen.is_empty());
    for (i, e) in seen.iter().enumerate() {
        let want = if i % 2 == 0 { "0:new hot" } else { "0:del hot" };
        assert_eq!(e, want, "event {i} of {}", seen.len());
    }
}

/// Hits and misses count per command inside `EXEC` and scripts too.
#[test]
fn reads_in_transactions_and_scripts_count() {
    let db = Db::new();
    run(&db, &["SET", "k", "1"]);
    let stats = || {
        let (hits, misses, _) = db.lock().read_stats();
        (hits, misses)
    };
    assert_eq!(stats(), (0, 0));
    let (mut client, _inbox) = Client::new(db.hub().clone());
    for cmd in [&["MULTI"][..], &["GET", "k"], &["GET", "no"], &["EXEC"]] {
        run_as(&db, &mut client, cmd);
    }
    assert_eq!(stats(), (1, 1));
    let script = "redis.call('GET', KEYS[1]) redis.call('SET', KEYS[1], 2)";
    run(&db, &["EVAL", script, "1", "k"]);
    assert_eq!(stats(), (2, 1));
    run(&db, &["INCR", "k"]);
    assert_eq!(stats(), (2, 1));
}

#[test]
fn moving_an_element_onto_its_own_key_keeps_the_ttl() {
    let db = Db::new();
    run(&db, &["RPUSH", "l", "a"]);
    run(&db, &["EXPIRE", "l", "100"]);
    assert_eq!(run(&db, &["RPOPLPUSH", "l", "l"]), bulk("a"));
    assert_eq!(run(&db, &["TTL", "l"]), Frame::Integer(100));
    run(&db, &["SADD", "s", "a"]);
    run(&db, &["EXPIRE", "s", "100"]);
    assert_eq!(run(&db, &["SMOVE", "s", "s", "a"]), Frame::Integer(1));
    assert_eq!(run(&db, &["SMOVE", "s", "s", "b"]), Frame::Integer(0));
    assert_eq!(run(&db, &["TTL", "s"]), Frame::Integer(100));
}

#[test]
fn redis_84_string_commands() {
    let db = Db::new();
    let int = Frame::Integer;
    run(&db, &["SET", "a", "hello"]);
    assert_eq!(run(&db, &["DIGEST", "a"]), bulk("9555e8555c62dcfd"));
    assert_eq!(run(&db, &["DIGEST", "nokey"]), Frame::Null);
    run(&db, &["RPUSH", "l", "x"]);
    assert!(err_text(run(&db, &["DIGEST", "l"])).starts_with("WRONGTYPE"));

    // DELEX: any type without a condition, strings with one.
    assert_eq!(
        run(&db, &["DELEX", "a", "IFDEQ", "9555E8555C62DCFD"]),
        int(1)
    );
    assert_eq!(
        err_text(run(&db, &["DELEX", "l", "IFEQ", "x"])),
        "ERR Key should be of string type if conditions are specified"
    );
    assert_eq!(run(&db, &["DELEX", "l"]), int(1));
    assert_eq!(run(&db, &["DELEX", "l"]), int(0));
    run(&db, &["SET", "a", "v"]);
    assert_eq!(
        err_text(run(&db, &["DELEX", "a", "IFDNE", "123"])),
        "ERR must be exactly 16 hexadecimal characters"
    );
    assert_eq!(run(&db, &["DELEX", "nokey", "IFDNE", "123"]), int(0));

    // SET's conditions combine with NX/XX; IFNE sets a missing key.
    assert_eq!(run(&db, &["SET", "a", "w", "IFEQ", "x"]), Frame::Null);
    assert_eq!(run(&db, &["SET", "a", "w", "IFEQ", "v", "GET"]), bulk("v"));
    assert_eq!(run(&db, &["SET", "m", "1", "IFNE", "x"]), Frame::ok());
    assert_eq!(run(&db, &["SET", "m2", "1", "IFEQ", "x"]), Frame::Null);
    assert_eq!(
        err_text(run(&db, &["SET", "a", "v", "IFEQ", "w", "IFNE", "x"])),
        "ERR syntax error"
    );

    // MSETEX: all or nothing, one expiry for every key.
    assert_eq!(
        run(&db, &["MSETEX", "2", "p", "1", "q", "2", "PX", "50000"]),
        int(1)
    );
    assert!(matches!(run(&db, &["PTTL", "q"]), Frame::Integer(n) if n > 49000));
    assert_eq!(run(&db, &["MSETEX", "2", "p", "1", "r", "2", "NX"]), int(0));
    assert_eq!(run(&db, &["EXISTS", "r"]), int(0));
    assert_eq!(run(&db, &["MSETEX", "1", "p", "9", "KEEPTTL"]), int(1));
    assert!(matches!(run(&db, &["PTTL", "p"]), Frame::Integer(n) if n > 49000));
    assert_eq!(
        err_text(run(&db, &["MSETEX", "2", "p", "1"])),
        "ERR wrong number of key-value pairs"
    );
    assert_eq!(
        run(
            &db,
            &[
                "COMMAND", "GETKEYS", "MSETEX", "2", "p", "1", "q", "2", "EX", "5"
            ]
        ),
        bulks(&["p", "q"])
    );

    // LCS, the example of the reference documentation.
    run(&db, &["SADD", "q2", "x"]);
    run(&db, &["MSET", "key1", "ohmytext", "key2", "mynewtext"]);
    assert_eq!(run(&db, &["LCS", "key1", "key2"]), bulk("mytext"));
    assert_eq!(run(&db, &["LCS", "key1", "key2", "LEN"]), int(6));
    let range = |a: i64, b: i64| Frame::Array(vec![int(a), int(b)]);
    assert_eq!(
        run(
            &db,
            &[
                "LCS",
                "key1",
                "key2",
                "IDX",
                "MINMATCHLEN",
                "4",
                "WITHMATCHLEN"
            ]
        ),
        Frame::Array(vec![
            bulk("matches"),
            Frame::Array(vec![Frame::Array(vec![range(4, 7), range(5, 8), int(4)])]),
            bulk("len"),
            int(6),
        ])
    );
    assert_eq!(
        err_text(run(&db, &["LCS", "key1", "q2"])),
        "ERR The specified keys must contain string values"
    );
    assert_eq!(run(&db, &["LCS", "nokey", "nokey2"]), bulk(""));
}

#[test]
fn sort_family() {
    let db = Db::new();
    let bulks = |v: &[&str]| Frame::Array(v.iter().map(|s| bulk(s)).collect());
    run(&db, &["RPUSH", "ids", "3", "1", "2"]);
    assert_eq!(run(&db, &["SORT", "ids"]), bulks(&["1", "2", "3"]));
    assert_eq!(
        run(&db, &["SORT", "ids", "DESC", "LIMIT", "0", "2"]),
        bulks(&["3", "2"])
    );
    run(&db, &["MSET", "w_1", "30", "w_2", "10", "w_3", "20"]);
    run(&db, &["HSET", "o_1", "n", "a"]);
    run(&db, &["HSET", "o_2", "n", "b"]);
    assert_eq!(
        run(
            &db,
            &["SORT", "ids", "BY", "w_*", "GET", "#", "GET", "o_*->n"]
        ),
        Frame::Array(vec![
            bulk("2"),
            bulk("b"),
            bulk("3"),
            Frame::Null,
            bulk("1"),
            bulk("a")
        ])
    );
    assert_eq!(
        run(&db, &["SORT", "ids", "BY", "nosort"]),
        bulks(&["3", "1", "2"])
    );
    run(&db, &["RPUSH", "words", "b", "a"]);
    assert_eq!(
        run(&db, &["SORT", "words"]),
        Frame::error("ERR One or more scores can't be converted into double")
    );
    assert_eq!(run(&db, &["SORT", "words", "ALPHA"]), bulks(&["a", "b"]));
    assert_eq!(
        run(&db, &["SORT", "ids", "BY", "w_*", "STORE", "out"]),
        Frame::Integer(3)
    );
    assert_eq!(
        run(&db, &["LRANGE", "out", "0", "-1"]),
        bulks(&["2", "3", "1"])
    );
    assert_eq!(
        run(&db, &["SORT_RO", "ids", "STORE", "out"]),
        syntax_error()
    );
    run(&db, &["SET", "str", "x"]);
    assert_eq!(run(&db, &["SORT", "str"]), wrong_type());
}

#[test]
fn precomputed_command_lists_name_real_commands() {
    // CONNECTION and RELATIVE_EXPIRY come from these lists: a misspelled
    // name would send that command down the wrong path without an error.
    for name in CONNECTION_COMMANDS.iter().chain(RELATIVE_EXPIRY_COMMANDS) {
        let i = introspect::command_index(name)
            .unwrap_or_else(|| panic!("{} is not a command", String::from_utf8_lossy(name)));
        assert_eq!(introspect::upper_name(i), *name);
    }
    let get = introspect::command_index(b"get").unwrap();
    assert_eq!(command_flags(get) & (CONNECTION | RELATIVE_EXPIRY), 0);
    let set = introspect::command_index(b"SET").unwrap();
    assert_ne!(command_flags(set) & RELATIVE_EXPIRY, 0);
    let exec = introspect::command_index(b"exec").unwrap();
    assert_ne!(command_flags(exec) & CONNECTION, 0);
}

#[test]
fn slot_at_matches_slot() {
    let args = |v: &[&str]| v.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    for a in [
        args(&["GET", "k"]),
        args(&["client", "list"]),
        args(&["CLIENT"]),
        args(&["config", "get", "x"]),
    ] {
        let i = introspect::command_index(&a[0]).unwrap();
        assert_eq!(
            introspect::slot_at(i, &a),
            introspect::slot(&a[0], &a),
            "{:?}",
            a[0]
        );
    }
    // An unknown subcommand isn't counted (it used to be filtered after slot()).
    let a = args(&["CLIENT", "nosuch"]);
    let i = introspect::command_index(&a[0]).unwrap();
    assert_eq!(introspect::slot_at(i, &a), None);
}

#[test]
fn acl_sees_the_stream_keys_that_are_read() {
    for line in [
        "XREAD STREAMS a 0",
        "XREAD COUNT 1 BLOCK 1 STREAMS a b 0 0",
        "XREADGROUP GROUP streams c STREAMS a >",
        "XREADGROUP GROUP g streams NOACK STREAMS a b > >",
        "XREADGROUP GROUP streams streams COUNT 2 STREAMS streams >",
    ] {
        let a: Vec<Vec<u8>> = line.split(' ').map(|w| w.as_bytes().to_vec()).collect();
        assert!(super::acl::stream_keys_agree(&a), "{line}");
    }
}
