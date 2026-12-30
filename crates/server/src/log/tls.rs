//! TLS to the brokers.

use std::path::Path;
use std::sync::Arc;

use rustls::crypto::aws_lc_rs::default_provider;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use super::{Error, Result};

/// Trust the certificates in `ca`, or those the system trusts, and show the one in
/// `cert`, a PEM file with its chain and key, if there is one.
pub fn client(ca: Option<&Path>, cert: Option<&Path>) -> Result<Arc<ClientConfig>> {
    let setup = |what: &str, e: &dyn std::fmt::Display| Error::Setup(format!("{what}: {e}"));
    let read = |path: &Path| {
        std::fs::read(path).map_err(|e| setup(&format!("reading {}", path.display()), &e))
    };
    let mut roots = RootCertStore::empty();
    match ca {
        Some(path) => {
            for cert in CertificateDer::pem_slice_iter(&read(path)?) {
                let cert = cert.map_err(|e| setup("--log-ca", &e))?;
                roots.add(cert).map_err(|e| setup("--log-ca", &e))?;
            }
            if roots.is_empty() {
                return Err(setup("--log-ca", &"no certificate in it"));
            }
        }
        None => {
            // Some that cannot be read are for others to worry about.
            let found = rustls_native_certs::load_native_certs();
            roots.add_parsable_certificates(found.certs);
            if roots.is_empty() {
                return Err(setup(
                    "--log",
                    &"this system trusts no certificate; give a --log-ca",
                ));
            }
        }
    }
    let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| setup("tls", &e))?
        .with_root_certificates(roots);
    let config = match cert {
        Some(path) => {
            let pem = read(path)?;
            let chain = CertificateDer::pem_slice_iter(&pem)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| setup("--log-cert", &e))?;
            let key = PrivateKeyDer::from_pem_slice(&pem).map_err(|e| setup("--log-cert", &e))?;
            config
                .with_client_auth_cert(chain, key)
                .map_err(|e| setup("--log-cert", &e))?
        }
        None => config.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}
