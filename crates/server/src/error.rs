use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("binding {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("binding {}: {source}", path.display())]
    BindUnix {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("the token must be 1 to {max} bytes", max = crate::tcp::MAX_AUTH_FRAME)]
    Token,
    #[error(
        "the token cannot be sent over HTTP: it has a control character, such as a line end, or a \
         space at its start or end"
    )]
    HttpToken,
    #[error(
        "{0:?} is not a name or zone: 1 to {max} letters, digits, '.', '_', '-', ':' and '/'",
        max = oxicache_wire::MAX_LABEL
    )]
    Label(String),
    #[error("reading {}: {source}", path.display())]
    Pem {
        path: PathBuf,
        source: rustls_pki_types::pem::Error,
    },
    #[error("tls: {0}")]
    Tls(#[from] rustls::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
