//! TLS for client connections: the `tls-*` settings and the certificates
//! they name. The handshake and the traffic are in `server.rs`.
//!
//! The library is rustls, so only TLS 1.2 and 1.3 with modern cipher
//! suites exist; what the reference server's settings could turn on
//! beyond that is refused instead of quietly ignored.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;

/// The settings here, except `tls-port`: all can change while the server
/// runs, and setting one reads the files again.
pub const NAMES: &[&str] = &[
    "tls-auth-clients",
    "tls-ca-cert-dir",
    "tls-ca-cert-file",
    "tls-cert-file",
    "tls-ciphersuites",
    "tls-key-file",
    "tls-protocols",
];

/// Whether clients must show a certificate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuthClients {
    #[default]
    Yes,
    No,
    /// Checked if one is shown.
    Optional,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub ca_cert_file: Option<PathBuf>,
    pub ca_cert_dir: Option<PathBuf>,
    pub auth_clients: AuthClients,
    /// As given; empty: TLS 1.2 and 1.3.
    pub protocols: String,
    /// TLS 1.3 suites as given, `:` between them; empty: all.
    pub ciphersuites: String,
}

impl Settings {
    /// Sets one of [`NAMES`]. The files are only read by [`Self::build`].
    pub fn set(&mut self, name: &str, raw: &str) -> Result<(), String> {
        let path = (!raw.is_empty()).then(|| PathBuf::from(raw));
        match name {
            "tls-cert-file" => self.cert_file = path,
            "tls-key-file" => self.key_file = path,
            "tls-ca-cert-file" => self.ca_cert_file = path,
            "tls-ca-cert-dir" => self.ca_cert_dir = path,
            "tls-auth-clients" => {
                self.auth_clients = match raw.to_ascii_lowercase().as_str() {
                    "yes" => AuthClients::Yes,
                    "no" => AuthClients::No,
                    "optional" => AuthClients::Optional,
                    _ => {
                        return Err(
                            "argument(s) must be one of the following: no, yes, optional".into(),
                        );
                    }
                }
            }
            "tls-protocols" => {
                versions(raw)?;
                self.protocols = raw.into();
            }
            "tls-ciphersuites" => {
                provider(raw)?;
                self.ciphersuites = raw.into();
            }
            _ => return Err(format!("unknown TLS setting {name}")),
        }
        Ok(())
    }

    /// The value of one of [`NAMES`], as `CONFIG GET` shows it.
    pub fn get(&self, name: &str) -> String {
        let path = |p: &Option<PathBuf>| {
            p.as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default()
        };
        match name {
            "tls-cert-file" => path(&self.cert_file),
            "tls-key-file" => path(&self.key_file),
            "tls-ca-cert-file" => path(&self.ca_cert_file),
            "tls-ca-cert-dir" => path(&self.ca_cert_dir),
            "tls-auth-clients" => match self.auth_clients {
                AuthClients::Yes => "yes",
                AuthClients::No => "no",
                AuthClients::Optional => "optional",
            }
            .into(),
            "tls-protocols" => self.protocols.clone(),
            "tls-ciphersuites" => self.ciphersuites.clone(),
            _ => String::new(),
        }
    }

    /// Reads the certificates and makes what a handshake needs.
    pub fn build(&self) -> Result<Arc<ServerConfig>, String> {
        let (Some(cert_file), Some(key_file)) = (&self.cert_file, &self.key_file) else {
            return Err("tls-cert-file and tls-key-file must both be set for TLS".into());
        };
        let certs = certificates("tls-cert-file", cert_file)?;
        let key = PrivateKeyDer::from_pem_file(key_file).map_err(|e| {
            format!(
                "tls-key-file {}: no usable private key ({e}; encrypted keys are not supported)",
                key_file.display()
            )
        })?;
        let provider = Arc::new(provider(&self.ciphersuites)?);
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&versions(&self.protocols)?)
            .map_err(|e| format!("tls-protocols: {e}"))?;
        let builder = if self.auth_clients == AuthClients::No {
            builder.with_no_client_auth()
        } else {
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(self.roots()?), provider);
            let verifier = match self.auth_clients {
                AuthClients::Optional => verifier.allow_unauthenticated(),
                _ => verifier,
            };
            builder.with_client_cert_verifier(
                verifier
                    .build()
                    .map_err(|e| format!("tls-ca-cert-file: {e}"))?,
            )
        };
        builder
            .with_single_cert(certs, key)
            .map(Arc::new)
            .map_err(|e| {
                format!(
                    "certificate {} with key {}: {e}",
                    cert_file.display(),
                    key_file.display()
                )
            })
    }

    /// The authorities client certificates are checked against.
    fn roots(&self) -> Result<RootCertStore, String> {
        let mut roots = RootCertStore::empty();
        let mut add = |setting: &str, path: &Path| -> Result<(), String> {
            for cert in certificates(setting, path)? {
                roots
                    .add(cert)
                    .map_err(|e| format!("{setting} {}: {e}", path.display()))?;
            }
            Ok(())
        };
        if let Some(path) = &self.ca_cert_file {
            add("tls-ca-cert-file", path)?;
        }
        if let Some(dir) = &self.ca_cert_dir {
            let failed = |e: std::io::Error| format!("tls-ca-cert-dir {}: {e}", dir.display());
            for entry in std::fs::read_dir(dir).map_err(failed)? {
                let path = entry.map_err(failed)?.path();
                // `openssl rehash` puts links next to the files, and other
                // things (keys, revocation lists) may lie there too.
                if path.is_file() && certificates("", &path).is_ok() {
                    add("tls-ca-cert-dir", &path)?;
                }
            }
        }
        if roots.is_empty() {
            return Err(
                "tls-auth-clients needs the authority that signs the clients' certificates: set \
                 tls-ca-cert-file or tls-ca-cert-dir, or tls-auth-clients no to let clients in \
                 without a certificate"
                    .into(),
            );
        }
        Ok(roots)
    }
}

/// The certificates in a PEM file; at least one.
fn certificates(setting: &str, path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| format!("{setting} {}: {e}", path.display()))?;
    if certs.is_empty() {
        return Err(format!(
            "{setting} {}: no certificate in it",
            path.display()
        ));
    }
    Ok(certs)
}

/// The protocol versions of `tls-protocols`.
fn versions(raw: &str) -> Result<Vec<&'static rustls::SupportedProtocolVersion>, String> {
    let mut out = Vec::new();
    for word in raw.split_whitespace() {
        let version = match word.to_ascii_lowercase().as_str() {
            "tlsv1.2" => &rustls::version::TLS12,
            "tlsv1.3" => &rustls::version::TLS13,
            "tlsv1" | "tlsv1.1" => {
                return Err(format!(
                    "{word} is not supported by NameoKV: TLSv1.2 and TLSv1.3 are"
                ));
            }
            _ => {
                return Err(
                    "Invalid tls-protocols specified. Use a combination of TLSv1.2 and \
                            TLSv1.3."
                        .into(),
                );
            }
        };
        if !out.contains(&version) {
            out.push(version);
        }
    }
    if out.is_empty() {
        out = rustls::ALL_VERSIONS.to_vec();
    }
    Ok(out)
}

/// The cryptography, with the TLS 1.3 suites of `tls-ciphersuites` only.
fn provider(ciphersuites: &str) -> Result<CryptoProvider, String> {
    use rustls::CipherSuite as Suite;
    let mut provider = aws_lc_rs::default_provider();
    let mut wanted = Vec::new();
    for name in ciphersuites.split(':').filter(|n| !n.is_empty()) {
        wanted.push(match name.to_ascii_uppercase().as_str() {
            "TLS_AES_128_GCM_SHA256" => Suite::TLS13_AES_128_GCM_SHA256,
            "TLS_AES_256_GCM_SHA384" => Suite::TLS13_AES_256_GCM_SHA384,
            "TLS_CHACHA20_POLY1305_SHA256" => Suite::TLS13_CHACHA20_POLY1305_SHA256,
            _ => {
                return Err(format!(
                    "'{name}' is not a TLS 1.3 cipher suite NameoKV has \
                     (TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384, \
                     TLS_CHACHA20_POLY1305_SHA256)"
                ));
            }
        });
    }
    if !wanted.is_empty() {
        provider
            .cipher_suites
            .retain(|s| s.tls13().is_none() || wanted.contains(&s.suite()));
    }
    Ok(provider)
}

/// The TLS state of a running server.
#[derive(Default)]
pub struct Tls {
    settings: RwLock<Settings>,
    /// What handshakes use; `None` without a `tls-port`.
    config: RwLock<Option<Arc<ServerConfig>>>,
}

impl Tls {
    pub fn new(settings: Settings) -> Tls {
        Tls {
            settings: RwLock::new(settings),
            config: RwLock::new(None),
        }
    }

    pub fn settings(&self) -> Settings {
        self.settings
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn config(&self) -> Option<Arc<ServerConfig>> {
        self.config
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Handshakes from now on use `config`.
    pub fn install(&self, config: Arc<ServerConfig>) {
        *self.config.write().unwrap_or_else(|p| p.into_inner()) = Some(config);
    }

    /// Takes new settings, reading the files again; if they don't work,
    /// nothing changes. Connections already open stay as they are.
    pub fn change(&self, settings: Settings) -> Result<(), String> {
        if self.config().is_some() {
            self.install(settings.build()?);
        }
        *self.settings.write().unwrap_or_else(|p| p.into_inner()) = settings;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_are_checked() {
        let mut s = Settings::default();
        s.set("tls-protocols", "TLSv1.3").unwrap();
        assert_eq!(versions(&s.protocols).unwrap().len(), 1);
        assert!(s.set("tls-protocols", "TLSv1.1 TLSv1.2").is_err());
        assert!(s.set("tls-protocols", "SSLv3").is_err());
        assert_eq!(s.get("tls-protocols"), "TLSv1.3");
        s.set("tls-ciphersuites", "TLS_AES_256_GCM_SHA384").unwrap();
        let tls13 = |p: CryptoProvider| {
            p.cipher_suites
                .iter()
                .filter(|s| s.tls13().is_some())
                .count()
        };
        assert_eq!(tls13(provider(&s.ciphersuites).unwrap()), 1);
        assert_eq!(tls13(provider("").unwrap()), 3);
        assert!(s.set("tls-ciphersuites", "TLS_NOPE").is_err());
        assert!(s.set("tls-auth-clients", "maybe").is_err());
        assert_eq!(s.get("tls-auth-clients"), "yes");
        assert!(s.build().unwrap_err().contains("tls-cert-file"));
    }
}
