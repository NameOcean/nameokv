use std::path::PathBuf;

use super::*;
use crate::db::{Entry, Value};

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

fn get(store: &mut Store, key: &str) -> Option<String> {
    match &store.get(key.as_bytes())?.value {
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
        Entry::new(Value::Str(b"from-rdb".to_vec())),
    );

    let aof = Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::Always, &seed).unwrap();
    aof.feed(&cmd(&["SET", "a", "1"]));
    aof.feed(&cmd(&["INCR", "a"]));
    aof.feed(&cmd(&["RPUSH", "l", "x", "y"]));
    aof.flush().unwrap();

    let manifest = fs::read_to_string(tmp.0.join("appendonly.aof.manifest")).unwrap();
    assert_eq!(
        manifest,
        "file appendonly.aof.1.base.rdb seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n"
    );

    let (mut store, report) = load(&tmp.0, "appendonly.aof").unwrap().unwrap();
    assert_eq!(report.commands, 3);
    assert_eq!(get(&mut store, "seed").as_deref(), Some("from-rdb"));
    assert_eq!(get(&mut store, "a").as_deref(), Some("2"));
    assert_eq!(store.len(), 3);
}

#[test]
fn recovers_from_a_torn_final_write() {
    let tmp = TempDir::new("torn");
    let aof =
        Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::Always, &Store::default()).unwrap();
    aof.feed(&cmd(&["SET", "ok", "1"]));
    aof.flush().unwrap();
    drop(aof);

    let incr = tmp.0.join("appendonly.aof.1.incr.aof");
    let good_len = fs::metadata(&incr).unwrap().len();
    let mut f = OpenOptions::new().append(true).open(&incr).unwrap();
    f.write_all(b"*3\r\n$3\r\nSET\r\n$4\r\nlost").unwrap();
    drop(f);

    let (mut store, report) = load(&tmp.0, "appendonly.aof").unwrap().unwrap();
    assert_eq!(get(&mut store, "ok").as_deref(), Some("1"));
    assert!(report.truncated.is_some());
    assert_eq!(fs::metadata(&incr).unwrap().len(), good_len);
}

#[test]
fn rejects_corruption_and_unknown_commands() {
    let tmp = TempDir::new("bad");
    Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::No, &Store::default()).unwrap();
    let incr = tmp.0.join("appendonly.aof.1.incr.aof");

    fs::write(&incr, b"*2\r\n$4\r\nXADD\r\n$1\r\ns\r\n").unwrap();
    let err = load(&tmp.0, "appendonly.aof").unwrap_err();
    assert!(err.contains("unsupported command"), "{err}");

    fs::write(&incr, b"garbage\r\n").unwrap();
    assert!(load(&tmp.0, "appendonly.aof").is_err());
}

#[test]
fn accepts_reference_server_extras() {
    let tmp = TempDir::new("extras");
    Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::No, &Store::default()).unwrap();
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
    let (mut store, _) = load(&tmp.0, "appendonly.aof").unwrap().unwrap();
    assert_eq!(get(&mut store, "k").as_deref(), Some("v"));
    assert!(store.get(b"k").unwrap().expires_at().is_some());
}

#[test]
fn rewrite_compacts_and_keeps_new_writes() {
    let tmp = TempDir::new("rewrite");
    let aof =
        Aof::open_or_create(&tmp.0, "appendonly.aof", Fsync::Always, &Store::default()).unwrap();
    let mut store = Store::default();
    for i in 0..100 {
        aof.feed(&cmd(&["SET", "counter", &i.to_string()]));
    }
    aof.flush().unwrap();
    store.set(b"counter".to_vec(), Entry::new(Value::Str(b"99".to_vec())));

    aof.start_rewrite(&store).unwrap();
    // A write that lands while the rewrite runs must survive it.
    aof.feed(&cmd(&["SET", "during", "rewrite"]));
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

    let (mut loaded, report) = load(&tmp.0, "appendonly.aof").unwrap().unwrap();
    assert_eq!(report.commands, 1);
    assert_eq!(get(&mut loaded, "counter").as_deref(), Some("99"));
    assert_eq!(get(&mut loaded, "during").as_deref(), Some("rewrite"));
}
