//! How a server of a cluster is given: where it is, and what it is called.

use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};

use crate::ring::canonical;

/// A server of a cluster: the address to connect to and, optionally, a name
/// of its own. The name alone places its keys on the ring, so clients that
/// reach one server at different addresses (its TCP and its HTTP port, an
/// internal and a public host name) share its keys by giving it the same
/// name.
///
/// Made from an address (`"10.0.0.1:4433"`, a [`SocketAddr`]), which then is
/// the name as well, or from a `(name, address)` pair. A name is hashed as it
/// is, case included; any text will do but the empty one.
///
/// ```ignore
/// Cluster::connect([("cache-0", "10.0.0.1:4433"), ("cache-1", "10.0.0.2:4433")], "s3cret")
/// ```
#[derive(Clone, Debug)]
pub struct NodeAddr {
    name: Option<String>,
    addr: String,
}

impl NodeAddr {
    /// The server's name on the ring and its canonical `host:port`, or why
    /// one of them is refused.
    pub(crate) fn resolve(self) -> Result<(String, String), String> {
        let addr = canonical(&self.addr).map_err(|why| format!("{:?}: {why}", self.addr))?;
        match self.name {
            Some(name) if name.is_empty() => Err(format!("{addr:?}: its name is empty")),
            Some(name) => Ok((name, addr)),
            None => Ok((addr.clone(), addr)),
        }
    }
}

impl<N: Into<String>, A: ToString> From<(N, A)> for NodeAddr {
    fn from((name, addr): (N, A)) -> Self {
        Self {
            name: Some(name.into()),
            addr: addr.to_string(),
        }
    }
}

/// One by one: a blanket `impl<A: ToString>` would overlap the pair's.
macro_rules! from_addr {
    ($($addr:ty),*) => {$(
        impl From<$addr> for NodeAddr {
            fn from(addr: $addr) -> Self {
                Self { name: None, addr: addr.to_string() }
            }
        }
    )*};
}

from_addr!(
    &str,
    &&str,
    String,
    &String,
    Box<str>,
    SocketAddr,
    &SocketAddr,
    SocketAddrV4,
    SocketAddrV6
);
