//! TLS for every listener and every node-to-node connection: rustls on the `ring`
//! provider, TLS 1.3 only, ALPN `h2`. No OpenSSL.
//!
//! - Public and private listeners: server certificate only; clients prove who they are
//!   with an API token inside the encrypted channel.
//! - Cluster listener: mutual TLS under the cluster CA. A node's certificate carries the
//!   DNS name `node-<id>.driply-cluster`. A node dialing node 2 checks that the server's
//!   certificate names node 2 (so it reached the node it meant to), and the listener
//!   checks that a request claiming to come from node 1 arrives on a connection whose
//!   client certificate names node 1.
//!
//! Certificates and keys are PEM files given in configuration. Tests generate throwaway
//! ones; none are committed.

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The DNS name a node's certificate must carry.
pub fn node_name(id: u64) -> String {
    format!("node-{id}.driply-cluster")
}

/// Paths of one certificate, its key, and the CA that signs peers.
#[derive(Debug, Clone)]
pub struct TlsFiles {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// The same, loaded.
pub struct TlsMaterial {
    pub ca: Vec<CertificateDer<'static>>,
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

impl Clone for TlsMaterial {
    fn clone(&self) -> Self {
        TlsMaterial { ca: self.ca.clone(), chain: self.chain.clone(), key: self.key.clone_key() }
    }
}

fn bad(what: &str, path: &Path, e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{what} {}: {e}", path.display()))
}

fn certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let out: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|e| bad("cannot read certificates from", path, e))?
        .collect::<Result<_, _>>()
        .map_err(|e| bad("bad certificate in", path, e))?;
    if out.is_empty() {
        return Err(bad("no certificate in", path, "empty"));
    }
    Ok(out)
}

impl TlsMaterial {
    pub fn load(files: &TlsFiles) -> io::Result<TlsMaterial> {
        Ok(TlsMaterial {
            ca: certs(&files.ca)?,
            chain: certs(&files.cert)?,
            key: PrivateKeyDer::from_pem_file(&files.key).map_err(|e| bad("cannot read the key in", &files.key, e))?,
        })
    }

    /// From PEM text already in memory.
    pub fn from_pem(ca: &str, cert: &str, key: &str) -> io::Result<TlsMaterial> {
        let parse = |pem: &str| -> io::Result<Vec<CertificateDer<'static>>> {
            CertificateDer::pem_slice_iter(pem.as_bytes())
                .collect::<Result<_, _>>()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
        };
        Ok(TlsMaterial {
            ca: parse(ca)?,
            chain: parse(cert)?,
            key: PrivateKeyDer::from_pem_slice(key.as_bytes())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?,
        })
    }

    fn roots(&self) -> io::Result<Arc<RootCertStore>> {
        let mut roots = RootCertStore::empty();
        for c in &self.ca {
            roots.add(c.clone()).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        }
        Ok(Arc::new(roots))
    }
}

/// rustls on *ring*. rustls 0.23.48 marks this provider deprecated because *ring* has no
/// post-quantum key exchange; the alternative, aws-lc-rs, needs CMake and a C toolchain on
/// Windows. Kept on purpose for the pilot; see docs/server-design.md, decisions for the owner.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, e.to_string())
}

/// A listener that presents `m`'s certificate and asks nothing of clients.
pub fn server_config(m: &TlsMaterial) -> io::Result<Arc<ServerConfig>> {
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_no_client_auth()
        .with_single_cert(m.chain.clone(), m.key.clone_key())
        .map_err(tls_err)?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Arc::new(config))
}

/// The cluster listener: clients must present a certificate signed by the cluster CA.
pub fn server_config_mutual(m: &TlsMaterial) -> io::Result<Arc<ServerConfig>> {
    let verifier =
        rustls::server::WebPkiClientVerifier::builder_with_provider(m.roots()?, provider()).build().map_err(tls_err)?;
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(m.chain.clone(), m.key.clone_key())
        .map_err(tls_err)?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Arc::new(config))
}

/// A client that trusts `m`'s CA, presenting `m`'s certificate when `mutual`.
pub fn client_config(m: &TlsMaterial, mutual: bool) -> io::Result<Arc<ClientConfig>> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_root_certificates(m.roots()?);
    let mut config = if mutual {
        builder.with_client_auth_cert(m.chain.clone(), m.key.clone_key()).map_err(tls_err)?
    } else {
        builder.with_no_client_auth()
    };
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Arc::new(config))
}

/// A client that trusts `ca` and presents no certificate (for API clients and tests).
pub fn client_config_ca_only(ca: &[CertificateDer<'static>]) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for c in ca {
        roots.add(c.clone()).map_err(tls_err)?;
    }
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_err)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(Arc::new(config))
}

/// Whether `cert` (already verified against the cluster CA by the handshake) names node `id`.
pub fn cert_names_node(cert: &CertificateDer<'_>, id: u64) -> bool {
    let Ok(name) = ServerName::try_from(node_name(id)) else { return false };
    match webpki::EndEntityCert::try_from(cert) {
        Ok(ee) => ee.verify_is_valid_for_subject_name(&name).is_ok(),
        Err(_) => false,
    }
}
