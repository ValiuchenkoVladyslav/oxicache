//! TLS for both front ends: one PEM file holding the server's certificate
//! chain and its private key ([`Certificate`]), turned into the
//! [`rustls::ServerConfig`] that [`Options::tls`](crate::Options::tls) takes.
//! Clients are not asked for a certificate; the token is what authenticates
//! them.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::RwLock;
use rustls::ServerConfig;
use rustls::crypto::CryptoProvider;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::error::{Error, Result};

// rustls 0.23.48 deprecates ring for lacking post-quantum key exchange;
// kept until ring is replaced on purpose.
#[allow(deprecated)]
fn provider() -> CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// A certificate chain and private key read from a PEM file, which can be
/// read again while connections are served: a renewed certificate is used by
/// every handshake from then on, and connections that are open stay.
#[derive(Clone, Debug)]
pub struct Certificate {
    pem: PathBuf,
    current: Arc<Current>,
    config: Arc<ServerConfig>,
}

/// What handshakes are answered with.
#[derive(Debug)]
struct Current(RwLock<Arc<CertifiedKey>>);

impl ResolvesServerCert for Current {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.read().clone())
    }
}

impl Certificate {
    /// Read `pem`: the certificate chain (leaf first) and the private key, in
    /// one file.
    pub fn load(pem: &Path) -> Result<Self> {
        let current = Arc::new(Current(RwLock::new(read(pem)?)));
        let config = ServerConfig::builder_with_provider(Arc::new(provider()))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_cert_resolver(current.clone());
        Ok(Self {
            pem: pem.to_path_buf(),
            current,
            config: Arc::new(config),
        })
    }

    /// The configuration that serves it, now and after a
    /// [`reload`](Self::reload). Only TLS 1.3 with rustls's default cipher
    /// suites is offered.
    pub fn config(&self) -> Arc<ServerConfig> {
        self.config.clone()
    }

    /// Read the file again. One that cannot be used changes nothing.
    pub fn reload(&self) -> Result<()> {
        let new = read(&self.pem)?;
        *self.current.0.write() = new;
        Ok(())
    }
}

/// The certificate in `pem` and the key it was issued for.
fn read(pem: &Path) -> Result<Arc<CertifiedKey>> {
    let failed = |source| Error::Pem {
        path: pem.to_path_buf(),
        source,
    };
    let bytes = std::fs::read(pem).map_err(|e| failed(rustls_pki_types::pem::Error::Io(e)))?;
    let chain = CertificateDer::pem_slice_iter(&bytes)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(failed)?;
    let key = PrivateKeyDer::from_pem_slice(&bytes).map_err(failed)?;
    Ok(Arc::new(CertifiedKey::from_der(chain, key, &provider())?))
}

/// The configuration of [`Certificate::load`], for a certificate that is not
/// going to change.
pub fn server_config(pem: &Path) -> Result<Arc<ServerConfig>> {
    Ok(Certificate::load(pem)?.config())
}

/// The fixtures in `testdata/tls`: a CA and a leaf it issued for
/// `localhost`, `127.0.0.1` and `::1`.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use rustls::ClientConfig;
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, ServerName};
    use tokio_rustls::TlsConnector;

    pub const SERVER_PEM: &str =
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
    pub const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

    pub fn server() -> Arc<rustls::ServerConfig> {
        super::server_config(std::path::Path::new(SERVER_PEM)).unwrap()
    }

    /// A connector trusting the fixture CA, and the name to connect as.
    pub fn client() -> (TlsConnector, ServerName<'static>) {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_file(CA_PEM).unwrap())
            .unwrap();
        #[allow(deprecated)] // ring: see `provider`
        let config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        (
            TlsConnector::from(Arc::new(config)),
            ServerName::try_from("localhost").unwrap(),
        )
    }

    #[test]
    fn bad_pem_is_reported_with_its_path() {
        let err = super::server_config(std::path::Path::new(CA_PEM)).unwrap_err();
        assert!(matches!(err, crate::Error::Pem { .. }), "{err}");
        assert!(err.to_string().contains("ca.pem"), "{err}");
        let err = super::server_config(std::path::Path::new("/nonexistent.pem")).unwrap_err();
        assert!(err.to_string().contains("/nonexistent.pem"), "{err}");
    }
}
