//! Graceful upgrade under load: the server binary is started, clients keep
//! writing over persistent connections, new connections, transactions and
//! blocking pops, and `SIGUSR2` makes it hand over to a new process (the
//! same binary) several times. No client may see an error or a closed
//! connection, and every acknowledged write must be there afterwards,
//! also after a restart from the files.
#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, PartialEq)]
enum Reply {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

struct Conn {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Conn {
    fn open(port: u16) -> std::io::Result<Conn> {
        let s = TcpStream::connect(("127.0.0.1", port))?;
        s.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Conn {
            reader: BufReader::new(s.try_clone()?),
            writer: s,
        })
    }

    /// Closes with a reset, so thousands of short connections don't use
    /// up the local ports (TIME_WAIT).
    fn close_without_time_wait(self) {
        use std::os::fd::AsRawFd;
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        // SAFETY: a valid socket and a correctly sized option.
        unsafe {
            libc::setsockopt(
                self.writer.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                (&linger as *const libc::linger).cast(),
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            );
        }
    }

    fn send(&mut self, args: &[&str]) -> std::io::Result<()> {
        let mut out = format!("*{}\r\n", args.len());
        for a in args {
            out.push_str(&format!("${}\r\n{a}\r\n", a.len()));
        }
        self.writer.write_all(out.as_bytes())
    }

    fn read(&mut self) -> std::io::Result<Reply> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let line = line.trim_end_matches("\r\n");
        let (kind, rest) = line.split_at(1);
        Ok(match kind {
            "+" => Reply::Simple(rest.into()),
            "-" => Reply::Error(rest.into()),
            ":" => Reply::Int(rest.parse().unwrap()),
            "$" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    Reply::Bulk(None)
                } else {
                    let mut buf = vec![0u8; n as usize + 2];
                    std::io::Read::read_exact(&mut self.reader, &mut buf)?;
                    buf.truncate(n as usize);
                    Reply::Bulk(Some(buf))
                }
            }
            "*" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    Reply::Array(None)
                } else {
                    let mut items = Vec::new();
                    for _ in 0..n {
                        items.push(self.read()?);
                    }
                    Reply::Array(Some(items))
                }
            }
            _ => panic!("unexpected reply line {line:?}"),
        })
    }

    fn call(&mut self, args: &[&str]) -> std::io::Result<Reply> {
        self.send(args)?;
        self.read()
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn info_field(port: u16, field: &str) -> Option<String> {
    let mut c = Conn::open(port).ok()?;
    let Reply::Bulk(Some(text)) = c.call(&["INFO", "server"]).ok()? else {
        return None;
    };
    String::from_utf8(text).ok()?.lines().find_map(|l| {
        l.strip_prefix(&format!("{field}:"))
            .map(|v| v.trim().to_string())
    })
}

fn pid_of(port: u16) -> i32 {
    info_field(port, "process_id").unwrap().parse().unwrap()
}

/// Kills whatever process serves the port when the test ends.
struct Server {
    port: u16,
    dir: PathBuf,
    first: Child,
    _serial: Option<std::sync::MutexGuard<'static, ()>>,
}

#[cfg(target_os = "macos")]
static MACOS_ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

impl Server {
    fn start(dir: &Path, extra: &[&str]) -> Server {
        // On macOS a handed-over socket now and then reads end-of-file at
        // once when other processes open and close unix sockets at the
        // same moment (seen only with these tests running side by side,
        // never one at a time, and never in 300 parallel runs on Linux),
        // so there they run one at a time.
        #[cfg(target_os = "macos")]
        let serial = Some(
            MACOS_ONE_AT_A_TIME
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        #[cfg(not(target_os = "macos"))]
        let serial = None;
        // Tests run side by side: a port found free may be taken by
        // another test's server before ours binds it. Only a server that
        // answers with our child's pid is ours.
        for _ in 0..10 {
            let port = free_port();
            let log = std::fs::File::create(dir.join("server.log")).unwrap();
            let mut first = Command::new(env!("CARGO_BIN_EXE_nameokv-server"))
                .args(["--port", &port.to_string(), "--dir"])
                .arg(dir)
                .args(["--connection-threads", "4"])
                .args(extra)
                .stdout(Stdio::null())
                .stderr(log)
                .spawn()
                .unwrap();
            let start = Instant::now();
            loop {
                if first.try_wait().unwrap().is_some() {
                    break;
                }
                if info_field(port, "process_id").is_some_and(|p| p == first.id().to_string()) {
                    return Server {
                        port,
                        dir: dir.to_path_buf(),
                        first,
                        _serial: serial,
                    };
                }
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "server didn't start"
                );
                thread::sleep(Duration::from_millis(20));
            }
        }
        panic!("no free port for the server");
    }

    /// Upgrades in place and waits until another process serves.
    fn upgrade(&self) {
        let before = pid_of(self.port);
        // SAFETY: plain kill(2).
        assert_eq!(unsafe { libc::kill(before, libc::SIGUSR2) }, 0);
        let start = Instant::now();
        loop {
            if let Some(pid) = info_field(self.port, "process_id") {
                if pid.parse::<i32>().unwrap() != before {
                    break;
                }
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "no upgrade; log:\n{}",
                self.log()
            );
            thread::sleep(Duration::from_millis(20));
        }
        // The old process exits once it has handed everything over.
        let start = Instant::now();
        // SAFETY: signal 0 only checks that the process exists.
        while unsafe { libc::kill(before, 0) } == 0 {
            // The first process is our child: reap it.
            if before as u32 == self.first.id() {
                let _ = unsafe { libc::waitpid(before, std::ptr::null_mut(), libc::WNOHANG) };
            }
            assert!(
                start.elapsed() < Duration::from_secs(40),
                "old process stays"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Stops the server the regular way (it saves) and waits for it.
    fn stop(&self) {
        let pid = pid_of(self.port);
        // SAFETY: plain kill(2).
        unsafe { libc::kill(pid, libc::SIGTERM) };
        let start = Instant::now();
        while unsafe { libc::kill(pid, 0) } == 0 {
            if pid as u32 == self.first.id() {
                let _ = unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
            }
            assert!(start.elapsed() < Duration::from_secs(30));
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("server.log")).unwrap_or_default()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(pid) = info_field(self.port, "process_id") {
            // SAFETY: plain kill(2).
            unsafe { libc::kill(pid.parse().unwrap(), libc::SIGKILL) };
        }
        let _ = self.first.kill();
        let _ = self.first.wait();
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nameokv-upgrade-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// What the load threads saw.
#[derive(Default)]
struct Tally {
    /// Per persistent writer: the last `INCR` acknowledged.
    counters: Vec<(String, i64)>,
    /// Keys set and acknowledged by new connections.
    fresh_keys: Vec<String>,
    /// `EXEC`s acknowledged (each adds one to `tx:n`).
    txs: i64,
    /// Elements pushed and popped back through `BLPOP`.
    pushed: i64,
    popped: i64,
}

fn run_load(port: u16, upgrades: usize, server: &Server) -> Tally {
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    // Persistent connections, pipelining a little.
    for t in 0..6 {
        let stop = Arc::clone(&stop);
        writers.push(thread::spawn(move || {
            let key = format!("counter:{t}");
            let mut c = Conn::open(port).unwrap();
            assert_eq!(
                c.call(&["SELECT", "3"]).unwrap(),
                Reply::Simple("OK".into())
            );
            let mut last = 0;
            while !stop.load(Ordering::Relaxed) {
                c.send(&["INCR", &key]).unwrap();
                c.send(&["SET", &format!("{key}:v{last}"), "x"]).unwrap();
                match c.read().expect("persistent connection broke") {
                    Reply::Int(n) => {
                        assert_eq!(n, last + 1);
                        last = n;
                    }
                    other => panic!("INCR: {other:?}"),
                }
                assert_eq!(c.read().unwrap(), Reply::Simple("OK".into()));
            }
            (key, last)
        }));
    }
    // A new connection for each write: none may be refused.
    let fresh = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut keys = Vec::new();
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                let mut c = match Conn::open(port) {
                    Ok(c) => c,
                    // Out of local ports (TIME_WAIT): the client's problem.
                    Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => {
                        thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    Err(e) => panic!("connection refused: {e}"),
                };
                let key = format!("fresh:{i}");
                assert_eq!(
                    c.call(&["SET", &key, "1"]).expect("fresh connection broke"),
                    Reply::Simple("OK".into())
                );
                keys.push(key);
                i += 1;
                c.close_without_time_wait();
                thread::sleep(Duration::from_millis(1));
            }
            keys
        })
    };
    // WATCH / MULTI / EXEC, the way queue libraries use it.
    let txs = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut c = Conn::open(port).unwrap();
            let mut done = 0i64;
            while !stop.load(Ordering::Relaxed) {
                c.send(&["WATCH", "tx:n"]).unwrap();
                c.send(&["MULTI"]).unwrap();
                c.send(&["INCR", "tx:n"]).unwrap();
                c.send(&["EXEC"]).unwrap();
                assert_eq!(c.read().unwrap(), Reply::Simple("OK".into()));
                assert_eq!(c.read().unwrap(), Reply::Simple("OK".into()));
                assert_eq!(c.read().unwrap(), Reply::Simple("QUEUED".into()));
                match c.read().expect("transaction connection broke") {
                    Reply::Array(Some(r)) if r.len() == 1 => done += 1,
                    other => panic!("EXEC: {other:?}"),
                }
            }
            done
        })
    };
    // A consumer blocked in BLPOP and a producer.
    let consumer = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut c = Conn::open(port).unwrap();
            let mut popped = 0i64;
            loop {
                match c.call(&["BLPOP", "jobs", "1"]).expect("consumer broke") {
                    Reply::Array(Some(_)) => popped += 1,
                    Reply::Array(None) => {
                        if stop.load(Ordering::Relaxed) {
                            return popped;
                        }
                    }
                    other => panic!("BLPOP: {other:?}"),
                }
            }
        })
    };
    let producer = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            let mut c = Conn::open(port).unwrap();
            let mut pushed = 0i64;
            while !stop.load(Ordering::Relaxed) {
                match c.call(&["RPUSH", "jobs", "j"]).expect("producer broke") {
                    Reply::Int(_) => pushed += 1,
                    other => panic!("RPUSH: {other:?}"),
                }
                thread::sleep(Duration::from_millis(2));
            }
            pushed
        })
    };

    thread::sleep(Duration::from_millis(300));
    for _ in 0..upgrades {
        server.upgrade();
        thread::sleep(Duration::from_millis(300));
    }
    stop.store(true, Ordering::Relaxed);
    let counters = writers.into_iter().map(|w| w.join().unwrap()).collect();
    let fresh_keys = fresh.join().unwrap();
    let txs = txs.join().unwrap();
    let pushed = producer.join().unwrap();
    let popped = consumer.join().unwrap();
    Tally {
        counters,
        fresh_keys,
        txs,
        pushed,
        popped,
    }
}

fn check(port: u16, tally: &Tally) {
    let mut c = Conn::open(port).unwrap();
    c.call(&["SELECT", "3"]).unwrap();
    for (key, last) in &tally.counters {
        assert!(*last > 0, "{key} made no progress");
        assert_eq!(
            c.call(&["GET", key]).unwrap(),
            Reply::Bulk(Some(last.to_string().into_bytes())),
            "{key}"
        );
        assert_eq!(
            c.call(&["EXISTS", &format!("{key}:v{}", last - 1)])
                .unwrap(),
            Reply::Int(1)
        );
    }
    c.call(&["SELECT", "0"]).unwrap();
    for key in &tally.fresh_keys {
        assert_eq!(c.call(&["EXISTS", key]).unwrap(), Reply::Int(1), "{key}");
    }
    assert_eq!(
        c.call(&["GET", "tx:n"]).unwrap(),
        Reply::Bulk(Some(tally.txs.to_string().into_bytes()))
    );
    let left = match c.call(&["LLEN", "jobs"]).unwrap() {
        Reply::Int(n) => n,
        other => panic!("LLEN: {other:?}"),
    };
    assert_eq!(
        tally.popped + left,
        tally.pushed,
        "a job was lost or doubled"
    );
}

fn upgrade_under_load(name: &str, extra: &[&str]) {
    let dir = temp_dir(name);
    let server = Server::start(&dir, extra);
    let port = server.port;
    let tally = run_load(port, 3, &server);
    check(port, &tally);
    let log = server.log();
    assert_eq!(log.matches("upgrade: handed").count(), 3, "{log}");
    assert!(!log.contains("given up"), "{log}");
    // From the files alone, too.
    server.stop();
    drop(server);
    let again = Server::start(&dir, extra);
    check(again.port, &tally);
    drop(again);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn upgrade_with_snapshots() {
    upgrade_under_load("rdb", &["--save", "3600 1"]);
}

#[test]
fn upgrade_with_aof() {
    upgrade_under_load("aof", &["--save", "", "--appendonly", "yes"]);
}

#[test]
fn upgrade_without_persistence_keeps_the_data() {
    let dir = temp_dir("none");
    let server = Server::start(&dir, &["--save", ""]);
    let tally = run_load(server.port, 2, &server);
    check(server.port, &tally);
    // Nothing is left behind in the data directory.
    let files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|f| f != "server.log")
        .collect();
    assert!(files.is_empty(), "{files:?}");
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_upgrade_keeps_serving() {
    let dir = temp_dir("fail");
    let server = Server::start(&dir, &["--save", ""]);
    let mut c = Conn::open(server.port).unwrap();
    c.call(&["SET", "k", "v"]).unwrap();
    let pid = pid_of(server.port);
    // The new process can't start: its config directory is gone.
    std::fs::remove_dir_all(&dir).unwrap();
    // SAFETY: plain kill(2).
    unsafe { libc::kill(pid, libc::SIGUSR2) };
    thread::sleep(Duration::from_millis(500));
    assert_eq!(pid_of(server.port), pid);
    assert_eq!(
        c.call(&["SET", "k", "w"]).unwrap(),
        Reply::Simple("OK".into())
    );
    assert_eq!(
        c.call(&["GET", "k"]).unwrap(),
        Reply::Bulk(Some(b"w".to_vec()))
    );
    drop(server);
}

#[test]
fn unix_socket_clients_go_over_too() {
    use std::os::unix::net::UnixStream;
    fn roundtrip(s: &mut UnixStream, reader: &mut BufReader<UnixStream>, cmd: &str) -> String {
        s.write_all(cmd.as_bytes()).unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if line.starts_with('$') {
            reader.read_line(&mut line).unwrap();
        }
        line
    }
    let dir = temp_dir("unix");
    let sock = dir.join("kv.sock");
    let server = Server::start(
        &dir,
        &["--save", "", "--unixsocket", sock.to_str().unwrap()],
    );
    let mut s = UnixStream::connect(&sock).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    assert_eq!(roundtrip(&mut s, &mut r, "SELECT 2\r\n"), "+OK\r\n");
    assert_eq!(
        roundtrip(&mut s, &mut r, "CLIENT SETNAME over\r\n"),
        "+OK\r\n"
    );
    assert_eq!(roundtrip(&mut s, &mut r, "SET k v\r\n"), "+OK\r\n");
    let before = pid_of(server.port);
    server.upgrade();
    assert_ne!(pid_of(server.port), before);
    // The same connection, in the same database, with its name.
    assert_eq!(
        roundtrip(&mut s, &mut r, "CLIENT GETNAME\r\n"),
        "$4\r\nover\r\n"
    );
    assert_eq!(roundtrip(&mut s, &mut r, "EXISTS k\r\n"), ":1\r\n");
    // The socket file is still there for new clients.
    assert!(UnixStream::connect(&sock).is_ok());
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn acl_users_last_and_go_over() {
    let dir = temp_dir("acl");
    let file = dir.join("users.acl");
    std::fs::write(&file, "user default on nopass ~* &* +@all\n").unwrap();
    let extra = ["--aclfile", file.to_str().unwrap()];
    let server = Server::start(&dir, &extra);
    let ok = Reply::Simple("OK".into());
    let whoami = |c: &mut Conn| c.call(&["ACL", "WHOAMI"]);
    let bulk = |s: &str| Reply::Bulk(Some(s.as_bytes().to_vec()));

    let mut admin = Conn::open(server.port).unwrap();
    for user in ["bob", "gone"] {
        let rules = ["on", ">pw", "~bob:*", "+get", "+set", "+acl|whoami"];
        let call = [&["ACL", "SETUSER", user][..], &rules].concat();
        assert_eq!(admin.call(&call).unwrap(), ok);
        if user == "bob" {
            assert_eq!(admin.call(&["ACL", "SAVE"]).unwrap(), ok);
        }
    }
    let saved = std::fs::read_to_string(&file).unwrap();
    assert!(saved.contains("user bob on") && !saved.contains(">pw"));

    let mut bob = Conn::open(server.port).unwrap();
    assert_eq!(bob.call(&["AUTH", "bob", "pw"]).unwrap(), ok);
    let mut gone = Conn::open(server.port).unwrap();
    assert_eq!(gone.call(&["AUTH", "gone", "pw"]).unwrap(), ok);

    server.upgrade();

    // The saved user's connection goes on, with the same permissions; the
    // one whose user the new process doesn't know is closed.
    assert_eq!(whoami(&mut bob).unwrap(), bulk("bob"));
    assert_eq!(bob.call(&["SET", "bob:1", "x"]).unwrap(), ok);
    let denied = Reply::Error("NOPERM No permissions to access a key".into());
    assert_eq!(bob.call(&["SET", "other", "x"]).unwrap(), denied);
    assert_eq!(whoami(&mut admin).unwrap(), bulk("default"));
    assert!(whoami(&mut gone).is_err());

    // Deleting a user closes their connections.
    let reply = admin.call(&["ACL", "DELUSER", "bob"]).unwrap();
    assert_eq!(reply, Reply::Int(1));
    assert!(whoami(&mut bob).is_err());
    // The file still has them.
    assert_eq!(admin.call(&["ACL", "LOAD"]).unwrap(), ok);
    let mut bob = Conn::open(server.port).unwrap();
    assert_eq!(bob.call(&["AUTH", "bob", "pw"]).unwrap(), ok);

    // A broken file changes nothing.
    std::fs::write(&file, "user bob on +nosuch\n").unwrap();
    assert!(matches!(
        admin.call(&["ACL", "LOAD"]).unwrap(),
        Reply::Error(_)
    ));
    assert_eq!(whoami(&mut bob).unwrap(), bulk("bob"));
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The Lua script cache goes over: `EVALSHA` works on open and on new
/// connections, in `MULTI` too, and no `SCRIPT LOAD` or `SCRIPT FLUSH`
/// answered around the upgrade is undone by it.
#[test]
fn cached_scripts_go_over() {
    let dir = temp_dir("scripts");
    let server = Server::start(&dir, &["--save", ""]);
    let bulk = |s: &str| Reply::Bulk(Some(s.as_bytes().to_vec()));
    let load = |c: &mut Conn, body: &str| match c.call(&["SCRIPT", "LOAD", body]) {
        Ok(Reply::Bulk(Some(sha))) => String::from_utf8(sha).unwrap(),
        other => panic!("SCRIPT LOAD: {other:?}"),
    };
    let mut c = Conn::open(server.port).unwrap();
    let flushed = load(&mut c, "return 'flushed'");
    assert_eq!(
        c.call(&["SCRIPT", "FLUSH"]).unwrap(),
        Reply::Simple("OK".into())
    );
    let get = load(&mut c, "return redis.call('GET', KEYS[1])");
    let reads = "#!lua flags=no-writes\nreturn redis.call('SET', KEYS[1], 'x')";
    let reads = load(&mut c, reads);
    // Only seen by EVAL: its SHA1 comes from the script itself.
    let evaled = "return redis.sha1hex(ARGV[1])";
    let Reply::Bulk(Some(sha)) = c.call(&["EVAL", evaled, "0", evaled]).unwrap() else {
        panic!("EVAL");
    };
    let evaled = String::from_utf8(sha).unwrap();
    c.call(&["SET", "k", "v"]).unwrap();

    // Another client loads scripts all along.
    let stop = Arc::new(AtomicBool::new(false));
    let loader = {
        let (stop, port) = (Arc::clone(&stop), server.port);
        thread::spawn(move || {
            let mut c = Conn::open(port).unwrap();
            let mut shas = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let body = format!("return {}", shas.len());
                shas.push(load(&mut c, &body));
                let last = shas.last().unwrap();
                let n = shas.len() as i64 - 1;
                assert_eq!(c.call(&["EVALSHA", last, "0"]).unwrap(), Reply::Int(n));
                thread::sleep(Duration::from_micros(200));
            }
            shas
        })
    };
    // Twice: the second time from a process that never compiled some.
    for _ in 0..2 {
        server.upgrade();
    }
    stop.store(true, Ordering::Relaxed);
    let shas = loader.join().unwrap();

    let mut new = Conn::open(server.port).unwrap();
    for c in [&mut c, &mut new] {
        assert_eq!(c.call(&["EVALSHA", &get, "1", "k"]).unwrap(), bulk("v"));
        assert_eq!(
            c.call(&["EVALSHA", &evaled, "0", ""]).unwrap(),
            bulk("da39a3ee5e6b4b0d3255bfef95601890afd80709")
        );
        // The script's flags came along.
        let Reply::Error(e) = c.call(&["EVALSHA", &reads, "1", "k"]).unwrap() else {
            panic!("a no-writes script wrote");
        };
        assert!(e.contains("read-only"), "{e}");
        assert_eq!(
            c.call(&["SCRIPT", "EXISTS", &flushed]).unwrap(),
            Reply::Array(Some(vec![Reply::Int(0)]))
        );
        c.call(&["MULTI"]).unwrap();
        c.call(&["EVALSHA", &get, "1", "k"]).unwrap();
        assert_eq!(
            c.call(&["EXEC"]).unwrap(),
            Reply::Array(Some(vec![bulk("v")]))
        );
    }
    assert!(shas.len() > 100, "{}", shas.len());
    for (n, sha) in shas.iter().enumerate() {
        assert_eq!(
            new.call(&["EVALSHA", sha, "0"]).unwrap(),
            Reply::Int(n as i64),
            "script {n} of {}",
            shas.len()
        );
    }
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A TLS session can't go to another process: its clients are closed
/// properly between commands and find the new process when they connect
/// again. Plain connections go over as ever.
#[test]
fn tls_clients_reconnect() {
    use common::{Ca, TlsClient};
    let dir = temp_dir("tls");
    Ca::new(&dir, "ca").issue("server");
    let file = |name: &str| dir.join(name).display().to_string();
    let (cert, key) = (file("server.crt"), file("server.key"));
    let tls_port = free_port();
    let extra = [
        "--tls-port",
        &tls_port.to_string(),
        "--tls-cert-file",
        &cert,
        "--tls-key-file",
        &key,
        "--tls-auth-clients",
        "no",
    ];
    let server = Server::start(&dir, &extra);
    let open = || TlsClient::open(tls_port, &dir, "ca", None, rustls::ALL_VERSIONS).unwrap();
    let mut tls = open();
    let mut blocked = open();
    blocked.send(b"BLPOP list 0\r\n").unwrap();
    let mut plain = Conn::open(server.port).unwrap();
    assert_eq!(tls.call("SET k v").unwrap(), "+OK");
    server.upgrade();
    assert!(tls.closed_cleanly());
    assert!(blocked.closed_cleanly());
    assert_eq!(
        plain.call(&["GET", "k"]).unwrap(),
        Reply::Bulk(Some(b"v".to_vec()))
    );
    // Nobody waits for the element any more, so it stays.
    assert_eq!(plain.call(&["RPUSH", "list", "a"]).unwrap(), Reply::Int(1));
    assert_eq!(open().call("LLEN list").unwrap(), ":1");
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
