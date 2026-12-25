//! Certificates and a small blocking TLS client for the tests.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};

/// An authority, and certificates it signed, as files in a directory.
pub struct Ca {
    dir: PathBuf,
    issuer: Issuer<'static, KeyPair>,
}

impl Ca {
    /// Writes `<name>.crt`.
    pub fn new(dir: &Path, name: &str) -> Ca {
        let mut params = CertificateParams::new(vec![]).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        std::fs::write(dir.join(format!("{name}.crt")), cert.pem()).unwrap();
        Ca {
            dir: dir.to_path_buf(),
            issuer: Issuer::new(params, key),
        }
    }

    /// Writes `<name>.crt` and `<name>.key`, valid for `localhost`.
    pub fn issue(&self, name: &str) {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        std::fs::write(self.dir.join(format!("{name}.crt")), cert.pem()).unwrap();
        std::fs::write(self.dir.join(format!("{name}.key")), key.serialize_pem()).unwrap();
    }
}

type Stream = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

pub struct TlsClient(pub BufReader<Stream>);

impl TlsClient {
    /// Connects, trusting `<ca>.crt` in `dir` and showing the certificate
    /// `cert` if there is one. `versions`: the TLS versions offered.
    pub fn open(
        port: u16,
        dir: &Path,
        ca: &str,
        cert: Option<&str>,
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> std::io::Result<TlsClient> {
        let mut roots = rustls::RootCertStore::empty();
        let file = |name: &str, ext: &str| dir.join(format!("{name}.{ext}"));
        roots
            .add(CertificateDer::from_pem_file(file(ca, "crt")).unwrap())
            .unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots);
        let config = match cert {
            None => builder.with_no_client_auth(),
            Some(name) => builder
                .with_client_auth_cert(
                    vec![CertificateDer::from_pem_file(file(name, "crt")).unwrap()],
                    PrivateKeyDer::from_pem_file(file(name, "key")).unwrap(),
                )
                .unwrap(),
        };
        let name = ServerName::try_from("localhost").unwrap();
        let session = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let socket = TcpStream::connect(("127.0.0.1", port))?;
        socket.set_read_timeout(Some(Duration::from_secs(20)))?;
        let mut client = TlsClient(BufReader::new(Stream::new(session, socket)));
        // The handshake runs with the first bytes; a refused client
        // certificate only shows in the answer.
        client.call("PING").map(|pong| {
            assert_eq!(pong, "+PONG");
            client
        })
    }

    pub fn send(&mut self, raw: &[u8]) -> std::io::Result<()> {
        self.0.get_mut().write_all(raw)?;
        self.0.get_mut().flush()
    }

    pub fn line(&mut self) -> std::io::Result<String> {
        let mut line = String::new();
        if self.0.read_line(&mut line)? == 0 {
            return Err(std::io::ErrorKind::ConnectionAborted.into());
        }
        Ok(line.trim_end().to_string())
    }

    /// An inline command and the first line of its reply.
    pub fn call(&mut self, command: &str) -> std::io::Result<String> {
        self.send(format!("{command}\r\n").as_bytes())?;
        self.line()
    }

    /// Whether the server ended the session properly (not just the socket,
    /// which reads as an `UnexpectedEof` error).
    pub fn closed_cleanly(&mut self) -> bool {
        matches!(self.0.read(&mut [0; 16]), Ok(0))
    }
}
