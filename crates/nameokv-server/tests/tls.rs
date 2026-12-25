//! TLS connections: both protocol versions, client certificates, new
//! certificates while running, and clients that don't speak TLS.

mod common;

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{Ca, TlsClient};
use nameokv_server::config::Config;
use nameokv_server::{Db, Listener, serve_all};
use rustls::version::{TLS12, TLS13};

struct Setup {
    dir: PathBuf,
    port: u16,
}

impl Drop for Setup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Setup {
    /// A TLS server on a thread of its own, with a certificate from `ca`.
    fn new(name: &str, settings: &[(&str, &str)]) -> Setup {
        let dir = std::env::temp_dir().join(format!("nameokv-tls-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ca = Ca::new(&dir, "ca");
        for cert in ["server", "client"] {
            ca.issue(cert);
        }
        let mut cfg = Config::default();
        for (file, setting) in [
            ("server.crt", "tls-cert-file"),
            ("server.key", "tls-key-file"),
        ] {
            cfg.tls.set(setting, &path(&dir, file)).unwrap();
        }
        cfg.tls
            .set("tls-ca-cert-file", &path(&dir, "ca.crt"))
            .unwrap();
        for (setting, value) in settings {
            cfg.tls.set(setting, value).unwrap();
        }
        let tls = cfg.tls.build().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap().port()).unwrap();
                let db = Db::with_config(cfg);
                db.persistence().live.tls().install(tls);
                // As the real server: connections on threads of their own.
                serve_all(vec![Listener::Tls(listener)], db, 2)
                    .await
                    .unwrap();
            });
        });
        Setup {
            dir,
            port: rx.recv().unwrap(),
        }
    }

    fn open(&self, ca: &str, cert: Option<&str>) -> std::io::Result<TlsClient> {
        TlsClient::open(self.port, &self.dir, ca, cert, &[&TLS13, &TLS12])
    }
}

fn path(dir: &Path, file: &str) -> String {
    dir.join(file).display().to_string()
}

#[test]
fn commands_in_both_versions() {
    let s = Setup::new("versions", &[("tls-auth-clients", "no")]);
    for version in [&TLS12, &TLS13] {
        let mut c = TlsClient::open(s.port, &s.dir, "ca", None, &[version]).unwrap();
        // Larger than any buffer on the way, there and back, pipelined.
        let big = vec![b'x'; 3 << 20];
        let mut request = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", big.len()).into_bytes();
        request.extend_from_slice(&big);
        request.extend_from_slice(b"\r\nGET k\r\nPING\r\n");
        c.send(&request).unwrap();
        assert_eq!(c.line().unwrap(), "+OK");
        assert_eq!(c.line().unwrap(), format!("${}", big.len()));
        let mut got = vec![0; big.len() + 2];
        c.0.read_exact(&mut got).unwrap();
        assert!(got.starts_with(&big));
        assert_eq!(c.line().unwrap(), "+PONG");
        // A message nobody is reading a reply for goes out at once too.
        let mut sub = s.open("ca", None).unwrap();
        assert_eq!(sub.call("SUBSCRIBE news").unwrap(), "*3");
        for _ in 0..5 {
            sub.line().unwrap();
        }
        assert_eq!(c.call("PUBLISH news hello").unwrap(), ":1");
        assert_eq!(sub.line().unwrap(), "*3");
        // The end of the connection is part of the protocol.
        assert_eq!(c.call("QUIT").unwrap(), "+OK");
        assert!(c.closed_cleanly());
    }
}

#[test]
fn client_certificates() {
    // Needed by default.
    let s = Setup::new("clients", &[]);
    Ca::new(&s.dir, "stranger").issue("wrong");
    assert!(s.open("ca", None).is_err());
    assert!(s.open("ca", Some("wrong")).is_err());
    let mut c = s.open("ca", Some("client")).unwrap();
    assert_eq!(
        c.call("CONFIG SET tls-auth-clients optional").unwrap(),
        "+OK"
    );
    assert!(s.open("ca", None).is_ok());
    assert!(s.open("ca", Some("wrong")).is_err());
    assert_eq!(c.call("CONFIG SET tls-auth-clients no").unwrap(), "+OK");
    assert!(s.open("ca", None).is_ok());
}

#[test]
fn new_certificates_while_running() {
    let s = Setup::new("reload", &[("tls-auth-clients", "no")]);
    Ca::new(&s.dir, "ca2").issue("server2");
    let mut c = s.open("ca", None).unwrap();
    let (crt, key) = (path(&s.dir, "server2.crt"), path(&s.dir, "server2.key"));
    // Half a change doesn't work, and changes nothing.
    let refused = c.call(&format!("CONFIG SET tls-cert-file {crt}")).unwrap();
    assert!(refused.starts_with("-ERR CONFIG SET failed"), "{refused}");
    let refused = c.call("CONFIG SET tls-cert-file /nope tls-key-file /nope");
    assert!(refused.unwrap().starts_with("-ERR"));
    assert!(s.open("ca", None).is_ok());
    let both = format!("CONFIG SET tls-cert-file {crt} tls-key-file {key}");
    assert_eq!(c.call(&both).unwrap(), "+OK");
    assert!(s.open("ca", None).is_err());
    assert!(s.open("ca2", None).is_ok());
    // The files replaced in place (as certbot does): the same setting
    // again reads them again.
    Ca::new(&s.dir, "ca3").issue("server2");
    assert!(s.open("ca2", None).is_ok());
    assert_eq!(c.call(&both).unwrap(), "+OK");
    assert!(s.open("ca3", None).is_ok());
    // The connection from before goes on.
    assert_eq!(c.call("PING").unwrap(), "+PONG");
}

#[test]
fn clients_without_tls_are_closed() {
    let s = Setup::new("plain", &[("tls-auth-clients", "no")]);
    // One that says nothing holds up nobody.
    let _silent = std::net::TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    let mut plain = std::net::TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    plain.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let mut got = Vec::new();
    let _ = plain.read_to_end(&mut got);
    assert!(!got.starts_with(b"+PONG"));
    assert!(s.open("ca", None).is_ok());
}
