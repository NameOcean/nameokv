use std::path::PathBuf;

use super::*;
use crate::db::{Entry, Keyspace, Store, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("nameokv-aof-{tag}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

fn get(ks: &mut Keyspace, key: &str) -> Option<String> {
    match &ks.db(0).get(key.as_bytes())?.value {
        Value::Str(v) => Some(String::from_utf8_lossy(v).into_owned()),
        other => Some(format!("{other:?}")),
    }
}

#[test]
fn creates_logs_and_reloads() {
    let tmp = TempDir::new("basic");
    let mut seed = Store::default();
    seed.set(
        b"seed".to_vec(),
        Entry::new(Value::Str(b"from-rdb".to_vec().into())),
    );

    let aof = Aof::open_or_create(
        &tmp.0,
        "appendonly.aof",
        Fsync::Always,
        &Keyspace::from(seed),
    )
    .unwrap();
    aof.feed(0, &cmd(&["SET", "a", "1"]));
    aof.feed(0, &cmd(&["INCR", "a"]));
    aof.feed(0, &cmd(&["RPUSH", "l", "x", "y"]));
    aof.flush().unwrap();

    let manifest = fs::read_to_string(tmp.0.join("appendonly.aof.manifest")).unwrap();
    assert_eq!(
        manifest,
        "file appendonly.aof.1.base.rdb seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n"
    );

    let (mut store, report) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(report.commands, 4, "SELECT 0 plus three writes");
    assert_eq!(get(&mut store, "seed").as_deref(), Some("from-rdb"));
    assert_eq!(get(&mut store, "a").as_deref(), Some("2"));
    assert_eq!(store.len(), 3);
}

#[test]
fn recovers_from_a_torn_final_write() {
    let tmp = TempDir::new("torn");
    let aof = Aof::open_or_create(
        &tmp.0,
        "appendonly.aof",
        Fsync::Always,
        &Keyspace::default(),
    )
    .unwrap();
    aof.feed(0, &cmd(&["SET", "ok", "1"]));
    aof.flush().unwrap();
    drop(aof);

    let incr = tmp.0.join("appendonly.aof.1.incr.aof");
    let good_len = fs::metadata(&incr).unwrap().len();
    let mut f = OpenOptions::new().append(true).open(&incr).unwrap();
    f.write_all(b"*3\r\n$3\r\nSET\r\n$4\r\nlost").unwrap();
    drop(f);

    let (mut store, report) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut store, "ok").as_deref(), Some("1"));
    assert!(report.truncated.is_some());
    assert_eq!(fs::metadata(&incr).unwrap().len(), good_len);
}

#[test]
fn rejects_corruption_and_unknown_commands() {
    let tmp = TempDir::new("bad");
    Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::No, &Keyspace::default()).unwrap();
    let incr = tmp.0.join("appendonly.aof.1.incr.aof");

    fs::write(&incr, b"*2\r\n$6\r\nGEOADD\r\n$1\r\ns\r\n").unwrap();
    let err = load(&tmp.0, "appendonly.aof", 16).unwrap_err();
    assert!(err.contains("unsupported command"), "{err}");

    fs::write(&incr, b"garbage\r\n").unwrap();
    assert!(load(&tmp.0, "appendonly.aof", 16).is_err());
}

#[test]
fn accepts_reference_server_extras() {
    let tmp = TempDir::new("extras");
    Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::No, &Keyspace::default()).unwrap();
    let incr = tmp.0.join("appendonly.aof.1.incr.aof");
    let mut body = b"#TS:1700000000\r\n".to_vec();
    for c in [
        cmd(&["SELECT", "0"]),
        cmd(&["MULTI"]),
        cmd(&["SET", "k", "v"]),
        cmd(&["EXEC"]),
        cmd(&["PEXPIREAT", "k", "99999999999999"]),
    ] {
        encode_command(&mut body, &c);
    }
    fs::write(&incr, body).unwrap();
    let (mut store, _) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut store, "k").as_deref(), Some("v"));
    assert!(store.db(0).get(b"k").unwrap().expires_at().is_some());
}

#[test]
fn rewrite_compacts_and_keeps_new_writes() {
    let tmp = TempDir::new("rewrite");
    let aof = Aof::open_or_create(
        &tmp.0,
        "appendonly.aof",
        Fsync::Always,
        &Keyspace::default(),
    )
    .unwrap();
    let mut store = Store::default();
    for i in 0..100 {
        aof.feed(0, &cmd(&["SET", "counter", &i.to_string()]));
    }
    aof.flush().unwrap();
    store.set(
        b"counter".to_vec(),
        Entry::new(Value::Str(b"99".to_vec().into())),
    );

    aof.start_rewrite(&Keyspace::from(store.clone())).unwrap();
    // A write that lands while the rewrite runs must survive it.
    aof.feed(0, &cmd(&["SET", "during", "rewrite"]));
    aof.flush().unwrap();
    while aof.rewrite_in_progress.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(aof.last_rewrite_ok.load(Ordering::Acquire));

    let manifest = fs::read_to_string(tmp.0.join("appendonly.aof.manifest")).unwrap();
    assert_eq!(
        manifest,
        "file appendonly.aof.2.base.rdb seq 2 type b\nfile appendonly.aof.2.incr.aof seq 2 type i\n"
    );
    let mut files: Vec<_> = fs::read_dir(&tmp.0)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    files.sort();
    assert_eq!(
        files,
        [
            "appendonly.aof.2.base.rdb",
            "appendonly.aof.2.incr.aof",
            "appendonly.aof.manifest"
        ]
    );

    let (mut loaded, report) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(
        report.commands, 2,
        "SELECT 0 plus the write during the rewrite"
    );
    assert_eq!(get(&mut loaded, "counter").as_deref(), Some("99"));
    assert_eq!(get(&mut loaded, "during").as_deref(), Some("rewrite"));
}

#[test]
fn logs_and_replays_database_switches() {
    let tmp = TempDir::new("dbs");
    let aof = Aof::open_or_create(
        &tmp.0,
        "appendonly.aof",
        Fsync::Always,
        &Keyspace::default(),
    )
    .unwrap();
    aof.feed(0, &cmd(&["SET", "k", "zero"]));
    aof.feed(3, &cmd(&["SET", "k", "three"]));
    aof.feed(3, &cmd(&["SET", "j", "three"]));
    aof.feed(0, &cmd(&["DEL", "j"]));
    aof.flush().unwrap();
    let incr = fs::read(tmp.0.join("appendonly.aof.1.incr.aof")).unwrap();
    let selects = incr.windows(6).filter(|w| w == b"SELECT").count();
    assert_eq!(selects, 3, "one SELECT per switch");

    let (mut ks, _) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut ks, "k").as_deref(), Some("zero"));
    assert_eq!(ks.db(3).len(), 2);
    let err = load(&tmp.0, "appendonly.aof", 2).unwrap_err();
    assert!(err.contains("--databases"), "{err}");
}

/// Concurrent writers: replaying the log must give exactly the live state,
/// which only holds if commands are logged in execution order.
#[test]
fn log_order_matches_execution_order() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("order");
    let db = Db::with_config(Config {
        dir: tmp.0.clone(),
        appendonly: true,
        appendfsync: Fsync::No,
        ..Config::in_memory()
    });
    crate::persist::load_on_startup(&db).unwrap();

    let threads: Vec<_> = (0..8u8)
        .map(|t| {
            let db = db.clone();
            std::thread::spawn(move || {
                let (mut client, _inbox) = Client::new(db.hub().clone());
                for _ in 0..500 {
                    let frame = Frame::Array(vec![
                        Frame::bulk("APPEND"),
                        Frame::bulk("k"),
                        Frame::bulk(vec![b'a' + t]),
                    ]);
                    assert!(matches!(
                        cmd::execute(frame, &db, &mut client),
                        Outcome::Reply(Frame::Integer(_))
                    ));
                    db.persistence().aof().unwrap().flush().unwrap();
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let live = get(&mut db.lock(), "k").unwrap();
    assert_eq!(live.len(), 4000);
    let (mut replayed, _) = load(&db.persistence().config.aof_dir(), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(get(&mut replayed, "k").unwrap(), live);
}

#[test]
fn transactions_replay_whole_or_not_at_all() {
    let tmp = TempDir::new("txn");
    Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::No, &Keyspace::default()).unwrap();
    let incr = tmp.0.join("appendonly.aof.1.incr.aof");
    let mut body = Vec::new();
    for c in [
        cmd(&["SET", "before", "1"]),
        cmd(&["MULTI"]),
        cmd(&["SET", "t1", "1"]),
        cmd(&["SET", "t2", "2"]),
        cmd(&["EXEC"]),
    ] {
        encode_command(&mut body, &c);
    }
    let complete_len = body.len() as u64;
    // A second transaction whose EXEC never reached the disk.
    for c in [cmd(&["MULTI"]), cmd(&["SET", "lost", "1"])] {
        encode_command(&mut body, &c);
    }
    fs::write(&incr, &body).unwrap();

    let (mut ks, report) = load(&tmp.0, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut ks, "t2").as_deref(), Some("2"));
    assert_eq!(get(&mut ks, "lost"), None);
    assert!(report.truncated.is_some());
    assert_eq!(fs::metadata(&incr).unwrap().len(), complete_len);

    // EXEC without MULTI is corruption.
    let mut bad = Vec::new();
    encode_command(&mut bad, &cmd(&["EXEC"]));
    fs::write(&incr, &bad).unwrap();
    assert!(load(&tmp.0, "appendonly.aof", 16).is_err());
}

/// EXEC is logged as MULTI ... EXEC; a read-only transaction isn't logged.
#[test]
fn exec_is_logged_as_a_unit() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("execlog");
    let db = Db::with_config(Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    });
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    for c in [
        &["MULTI"][..],
        &["GET", "x"],
        &["EXEC"],
        &["MULTI"],
        &["SET", "x", "1"],
        &["GET", "x"],
        &["EXEC"],
    ] {
        run(c);
    }
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    let names: Vec<&str> = text
        .split("\r\n")
        .collect::<Vec<_>>()
        .windows(3)
        .filter(|w| w[0].starts_with('*'))
        .map(|w| w[2])
        .collect();
    assert_eq!(names, ["SELECT", "MULTI", "SET", "EXEC"]);
}

/// A served blocking pop is logged as the plain pop that ran, in the
/// waiter's database, and never as the blocking command.
#[test]
fn served_waiters_log_the_plain_pop() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("blocklog");
    let db = Db::with_config(Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    });
    crate::persist::load_on_startup(&db).unwrap();
    let frame =
        |parts: &[&str]| Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
    let (mut waiter, _i1) = Client::new(db.hub().clone());
    let (mut pusher, _i2) = Client::new(db.hub().clone());
    cmd::execute(frame(&["SELECT", "3"]), &db, &mut waiter);
    let Outcome::Block(mut wait) = cmd::execute(frame(&["BLPOP", "q", "0"]), &db, &mut waiter)
    else {
        panic!("should block");
    };
    cmd::execute(frame(&["SELECT", "3"]), &db, &mut pusher);
    cmd::execute(frame(&["RPUSH", "q", "a", "b"]), &db, &mut pusher);
    assert_eq!(
        wait.rx.try_recv().unwrap(),
        Frame::Array(vec![Frame::bulk(b"q"), Frame::bulk(b"a")])
    );
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    assert!(!text.contains("BLPOP"), "{text:?}");
    assert!(
        text.ends_with("*2\r\n$4\r\nLPOP\r\n$1\r\nq\r\n"),
        "{text:?}"
    );
    drop(db);
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(
        ks.db(3).get(b"q").map(|e| e.value.type_name()),
        Some("list")
    );
    assert_eq!(ks.len(), 1);
}

/// Scripts are logged as the writes they made, wrapped in MULTI/EXEC, and
/// never as EVAL; scripts that only read log nothing, and a script inside a
/// transaction doesn't open a second MULTI.
#[test]
fn scripts_are_logged_as_their_effects() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("scriptlog");
    let config = Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    };
    let db = Db::with_config(config.clone());
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    run(&["EVAL", "return redis.call('GET', 'a')", "0"]);
    run(&[
        "EVAL",
        "redis.call('SET', 'a', '1') redis.call('INCR', 'a') return 1",
        "0",
    ]);
    run(&["EVAL", "return redis.call('INCR', 'nope', 'x')", "0"]); // fails, writes nothing
    run(&["MULTI"]);
    run(&["EVAL", "return redis.call('RPUSH', 'l', 'x')", "0"]);
    run(&["SET", "b", "2"]);
    run(&["EXEC"]);
    run(&[
        "EVAL",
        "redis.call('SET', 'c', '3') error('after a write')",
        "0",
    ]);
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    let names: Vec<&str> = text
        .split("\r\n")
        .collect::<Vec<_>>()
        .windows(3)
        .filter(|w| w[0].starts_with('*'))
        .map(|w| w[2])
        .collect();
    assert_eq!(
        names,
        [
            "SELECT", "MULTI", "SET", "INCR", "EXEC", // first writing script
            "MULTI", "RPUSH", "SET", "EXEC", // the transaction
            "MULTI", "SET", "EXEC", // a script's writes stay even if it fails later
        ]
    );
    drop(db);
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(get(&mut ks, "a").as_deref(), Some("2"));
    assert_eq!(get(&mut ks, "b").as_deref(), Some("2"));
    assert_eq!(get(&mut ks, "c").as_deref(), Some("3"));
}

/// The same with scripts that declare their keys (run in parallel, with
/// the keyspace held shared), including one that moves to the exclusive
/// path after a write: only the run that counted is logged.
#[test]
fn shared_path_scripts_are_logged_as_their_effects() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("sharedscriptlog");
    let config = Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    };
    let db = Db::with_config(config.clone());
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    let rate = "local v = redis.call('INCR', KEYS[1]) \
                if v == 1 then redis.call('EXPIRE', KEYS[1], 60) end return v";
    assert_eq!(run(&["EVAL", rate, "1", "r"]), Frame::Integer(1));
    assert_eq!(run(&["EVAL", rate, "1", "r"]), Frame::Integer(2));
    run(&["EVAL", "return redis.call('GET', KEYS[1])", "1", "r"]);
    // Writes, then reaches an undeclared key.
    run(&[
        "EVAL",
        "redis.call('SET', KEYS[1], 'k') return redis.call('SET', 'u', 'v')",
        "1",
        "k",
    ]);
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    let names: Vec<&str> = text
        .split("\r\n")
        .collect::<Vec<_>>()
        .windows(3)
        .filter(|w| w[0].starts_with('*'))
        .map(|w| w[2])
        .collect();
    assert_eq!(
        names,
        [
            "SELECT",
            "MULTI",
            "INCR",
            "PEXPIREAT",
            "EXEC", // first call
            "MULTI",
            "INCR",
            "EXEC", // second
            "MULTI",
            "SET",
            "SET",
            "EXEC", // the one that moved, once
        ]
    );
    drop(db);
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(get(&mut ks, "r").as_deref(), Some("2"));
    assert!(ks.db(0).get(b"r").unwrap().expires_at().is_some());
    assert_eq!(get(&mut ks, "k").as_deref(), Some("k"));
    assert_eq!(get(&mut ks, "u").as_deref(), Some("v"));
}

/// `EXPIRE` options: only what changed is logged, without the condition,
/// on every path a command can run on.
#[test]
fn logs_conditional_expiries() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("expireoptions");
    let config = Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    };
    let db = Db::with_config(config.clone());
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    let (at, later) = ("4102444800000", "4102444805000");
    run(&["SET", "k", "v"]);
    let unmet: &[&[&str]] = &[
        &["PEXPIREAT", "k", later, "NX"],
        &["EXPIRE", "k", "10", "GT"],
        &["PEXPIREAT", "k", later, "LT"],
        &["EXPIRE", "missing", "10"],
    ];
    assert_eq!(run(&["PEXPIREAT", "k", at, "NX"]), Frame::Integer(1));
    for c in unmet {
        assert_eq!(run(c), Frame::Integer(0), "{c:?}");
    }
    // EXEC with the keyspace shared, then exclusively (DBSIZE).
    for whole in [false, true] {
        run(&["MULTI"]);
        for c in unmet {
            run(c);
        }
        if whole {
            run(&["DBSIZE"]);
        }
        run(&["PEXPIREAT", "k", at, "XX"]);
        run(&["EXEC"]);
    }
    // Scripts, on the shared and on the exclusive path.
    for script in [
        "return redis.call('EXPIRE', KEYS[1], 10, 'NX')",
        "redis.call('DBSIZE') return redis.call('EXPIRE', KEYS[1], 10, 'NX')",
    ] {
        assert_eq!(run(&["EVAL", script, "1", "k"]), Frame::Integer(0));
    }
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    for option in ["NX", "XX", "GT", "LT"] {
        assert!(!text.contains(&format!("\r\n{option}\r\n")), "{text}");
    }
    assert_eq!(text.matches("PEXPIREAT").count(), 3, "{text}");
    assert!(!text.contains(later) && !text.contains("missing"), "{text}");
    drop(db);
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    let deadline = ks.db(0).get(b"k").unwrap().expires_at().unwrap();
    assert_eq!(
        crate::clock::instant_to_unix_ms(deadline).to_string(),
        at,
        "the deadline survives a replay"
    );
}

#[test]
fn logs_field_deadlines_as_absolute_effects() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::{Db, Value};
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("fieldttl");
    let config = Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    };
    let db = Db::with_config(config.clone());
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    run(&[
        "HSET", "h", "a", "1", "b", "2", "c", "3", "d", "4", "EX", "x",
    ]);
    // Only b gets one: a's NX fails later, z doesn't exist.
    run(&["HEXPIRE", "h", "1000", "FIELDS", "2", "b", "z"]);
    run(&["HEXPIRE", "h", "2000", "NX", "FIELDS", "2", "a", "b"]);
    // Nothing changes: not logged.
    run(&["HEXPIRE", "h", "10", "NX", "FIELDS", "1", "b"]);
    run(&["HPERSIST", "h", "FIELDS", "1", "c"]);
    // A past deadline is logged as the HDEL it did.
    run(&["HPEXPIRE", "h", "0", "FIELDS", "1", "d"]);
    // HSETEX and HGETEX: a relative deadline becomes PXAT; a field named
    // EX is no option.
    run(&["HSETEX", "h", "PX", "3000000", "FIELDS", "1", "EX", "v"]);
    run(&["HGETEX", "h", "EX", "4000", "FIELDS", "1", "c"]);
    run(&["HSETEX", "t", "EX", "1", "FIELDS", "1", "f", "v"]);
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    assert_eq!(text.matches("HPEXPIREAT").count(), 2, "{text}");
    assert!(
        !text.contains("HEXPIRE\r\n") && !text.contains("NX"),
        "{text}"
    );
    assert!(
        !text.contains("HPERSIST") && !text.contains("\r\nz\r\n"),
        "{text}"
    );
    assert!(text.contains("HDEL\r\n$1\r\nh\r\n$1\r\nd\r\n"), "{text}");
    assert_eq!(text.matches("PXAT").count(), 3, "{text}");
    let deadlines = |ks: &mut crate::db::Keyspace| match &ks.db(0).get(b"h").unwrap().value {
        Value::Hash(h) => ["a", "b", "c", "d", "EX"].map(|f| h.ttl(f.as_bytes())),
        other => panic!("{other:?}"),
    };
    let want = deadlines(&mut db.lock());
    assert!(want[..2].iter().all(Option::is_some) && want[3].is_none());
    drop(db);
    // Wait past t's one-second deadline: replay drops it.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(deadlines(&mut ks), want, "the deadlines survive a replay");
    assert!(ks.db(0).get(b"t").is_none());
}

#[test]
fn upgrades_a_single_file_aof() {
    // Plain commands, as written by servers before 7.0.
    let tmp = TempDir::new("legacy");
    let aof_dir = tmp.0.join("appendonlydir");
    fs::write(
        tmp.0.join("appendonly.aof"),
        "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$4\r\nINCR\r\n$1\r\na\r\n",
    )
    .unwrap();
    assert!(upgrade_legacy(&tmp.0, &aof_dir, "appendonly.aof").unwrap());
    assert!(!tmp.0.join("appendonly.aof").exists());
    // Already upgraded: nothing more to do.
    assert!(!upgrade_legacy(&tmp.0, &aof_dir, "appendonly.aof").unwrap());

    let (mut ks, report) = load(&aof_dir, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut ks, "a").as_deref(), Some("2"));
    assert_eq!(report.commands, 2);

    // New writes go to an incremental file after the old base.
    let aof = Aof::open_or_create(&aof_dir, "appendonly.aof", Fsync::Always, &ks).unwrap();
    aof.feed(0, &cmd(&["SET", "b", "x"]));
    aof.flush().unwrap();
    let (mut ks, _) = load(&aof_dir, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut ks, "a").as_deref(), Some("2"));
    assert_eq!(get(&mut ks, "b").as_deref(), Some("x"));

    // With an RDB preamble (aof-use-rdb-preamble yes).
    let tmp = TempDir::new("legacy-rdb");
    let mut seed = Store::default();
    seed.set(b"k".to_vec(), Entry::new(Value::Str(b"v".to_vec().into())));
    let mut bytes = Vec::new();
    crate::rdb::write(&Keyspace::from(seed), &mut bytes).unwrap();
    bytes.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nm\r\n$1\r\nn\r\n");
    fs::write(tmp.0.join("appendonly.aof"), bytes).unwrap();
    let aof_dir = tmp.0.join("appendonlydir");
    assert!(upgrade_legacy(&tmp.0, &aof_dir, "appendonly.aof").unwrap());
    let (mut ks, _) = load(&aof_dir, "appendonly.aof", 16).unwrap().unwrap();
    assert_eq!(get(&mut ks, "k").as_deref(), Some("v"));
    assert_eq!(get(&mut ks, "m").as_deref(), Some("n"));
}

#[test]
fn logs_conditional_string_writes() {
    use crate::cmd::{self, Outcome};
    use crate::config::Config;
    use crate::db::Db;
    use crate::pubsub::Client;
    use nameokv_protocol::Frame;

    let tmp = TempDir::new("strings84");
    let config = Config {
        dir: tmp.0.clone(),
        appendonly: true,
        ..Config::in_memory()
    };
    let db = Db::with_config(config);
    crate::persist::load_on_startup(&db).unwrap();
    let (mut client, _inbox) = Client::new(db.hub().clone());
    let mut run = |parts: &[&str]| {
        let frame = Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect());
        match cmd::execute(frame, &db, &mut client) {
            Outcome::Reply(f) => f,
            other => panic!("{other:?}"),
        }
    };
    let one = Frame::Integer(1);
    let zero = Frame::Integer(0);
    assert_eq!(run(&["MSETEX", "2", "a", "1", "b", "2", "EX", "100"]), one);
    assert_eq!(run(&["MSETEX", "2", "a", "x", "new", "y", "NX"]), zero);
    assert_eq!(run(&["SET", "a", "2", "IFEQ", "1", "KEEPTTL"]), Frame::ok());
    assert_eq!(run(&["SET", "a", "3", "IFEQ", "1"]), Frame::Null);
    assert_eq!(run(&["DELEX", "b", "IFEQ", "nope"]), zero);
    assert_eq!(run(&["DELEX", "b", "IFNE", "nope"]), one);
    // A repeated expiry counts once, with its last value.
    assert_eq!(
        run(&["SET", "c", "v", "EX", "abc", "EX", "200"]),
        Frame::ok()
    );
    db.persistence().aof().unwrap().flush().unwrap();
    let text =
        String::from_utf8(fs::read(tmp.0.join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap())
            .unwrap();
    assert!(
        !text.contains("\r\nnew\r\n") && !text.contains("nope\r\n$"),
        "{text}"
    );
    assert!(
        !text.contains("\r\nEX\r\n") && !text.contains("abc"),
        "{text}"
    );
    assert_eq!(text.matches("PXAT").count(), 2, "{text}");
    drop(db);
    let (mut ks, _) = load(&tmp.0.join("appendonlydir"), "appendonly.aof", 16)
        .unwrap()
        .unwrap();
    assert_eq!(get(&mut ks, "a").as_deref(), Some("2"));
    assert!(
        ks.db(0).get(b"a").unwrap().expires_at().is_some(),
        "KEEPTTL"
    );
    assert!(ks.db(0).get(b"b").is_none());
    assert!(ks.db(0).get(b"c").unwrap().expires_at().is_some());
}
