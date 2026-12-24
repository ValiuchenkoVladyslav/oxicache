//! Servers for the tests of clusters: real ones that are called the same
//! after a restart, and what a scripted one says of itself.
#![allow(dead_code, reason = "no test file uses all of it")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use oxicache_client::{Cluster, Tcp};
use oxicache_server::{Cache, Options, Running, Server};
use oxicache_wire::{self as wire, Identity, Status};
use tokio::sync::watch;

/// The name of the server at every address there was one at.
static NAMES: LazyLock<Mutex<HashMap<SocketAddr, String>>> = LazyLock::new(Mutex::default);

/// A running server; dropping it stops accepting and closes every
/// connection it serves. The cache is small, so an oversized value is
/// refused without allocating much.
pub struct Served {
    pub server: Running,
    pub name: String,
}

pub fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

impl Served {
    pub fn bind(addr: SocketAddr) -> Self {
        Self::bind_with(addr, "a", Options::new(b"t".to_vec()))
    }

    /// A server in `zone`: called as the one before it at `addr` was, or as
    /// no other is.
    pub fn bind_with(addr: SocketAddr, zone: &str, opts: Options) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let was = NAMES.lock().unwrap().get(&addr).cloned();
        let name = was.unwrap_or_else(|| format!("s{}", NEXT.fetch_add(1, Relaxed)));
        Self::bind_as(addr, &name, zone, opts)
    }

    pub fn bind_as(addr: SocketAddr, name: &str, zone: &str, opts: Options) -> Self {
        let cache = Arc::new(Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ));
        let server = Server::bind(addr, cache, opts.identity(name, zone))
            .unwrap()
            .start();
        let addr = server.local_addr();
        NAMES.lock().unwrap().insert(addr, name.into());
        let name = name.into();
        Self { server, name }
    }

    pub fn addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    /// Stop and release the address: the listener is gone when this
    /// returns, so the address can be bound again.
    pub async fn stop(self) -> SocketAddr {
        let addr = self.addr();
        tokio::task::spawn_blocking(move || drop(self))
            .await
            .unwrap();
        addr
    }
}

pub fn serve() -> Served {
    Served::bind(any())
}

/// `n` servers and the addresses they listen on.
pub fn servers(n: usize) -> (Vec<Served>, Vec<SocketAddr>) {
    let servers: Vec<Served> = (0..n).map(|_| serve()).collect();
    let addrs = servers.iter().map(Served::addr).collect();
    (servers, addrs)
}

/// Where the server called `name` is, or was last.
pub fn addr_of(name: &str) -> SocketAddr {
    let names = NAMES.lock().unwrap();
    let real = names.iter().find(|(_, n)| *n == name).map(|(a, _)| *a);
    real.unwrap_or_else(|| name.parse().unwrap())
}

/// A cluster of only the server at `addr`, to look at what that one holds.
pub async fn direct(addr: SocketAddr) -> Cluster {
    Cluster::builder([addr], |_, _| Tcp::new("t"))
        .connect()
        .await
        .unwrap()
}

/// The answer to AUTH of a scripted server at `addr`: it is called that.
pub fn who(addr: SocketAddr) -> Vec<u8> {
    who_is(&addr.to_string(), "a", 1)
}

pub fn who_is(name: &str, zone: &str, instance: u64) -> Vec<u8> {
    let identity = Identity {
        name: name.into(),
        zone: zone.into(),
        instance,
        version: "0".into(),
    };
    let body = identity.encode();
    let mut frame = wire::encode_header(Status::Ok as u8, body.len()).to_vec();
    frame.extend_from_slice(&body);
    frame
}

pub async fn until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("never happened");
}

/// A way to `to` on which every answer takes `delay`.
pub async fn slow(to: SocketAddr, delay: Duration) -> SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let server = tokio::net::TcpStream::connect(to).await.unwrap();
            let (mut from_client, mut to_client) = socket.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut from_client, &mut to_server).await });
            tokio::spawn(async move {
                let mut buf = [0; 4096];
                while let Ok(n @ 1..) = from_server.read(&mut buf).await {
                    tokio::time::sleep(delay).await;
                    if to_client.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// A way to a server.
#[derive(Clone, Copy, PartialEq)]
pub enum Line {
    Up,
    /// Connections are taken, and nothing comes of them.
    Hung,
    /// Every connection is closed at once.
    Cut,
}

/// A way to `to`, and what sets how it is.
pub async fn line(to: SocketAddr) -> (SocketAddr, watch::Sender<Line>) {
    use tokio::net::{TcpListener, TcpStream};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let set = watch::Sender::new(Line::Up);
    let line = set.subscribe();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut line = line.clone();
            tokio::spawn(async move {
                let was = *line.borrow_and_update();
                if was == Line::Up {
                    let mut server = TcpStream::connect(to).await.unwrap();
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => return,
                        _ = line.wait_for(|&l| l != Line::Up) => {}
                    }
                }
                // Not one that hung goes on later.
                let _ = line.wait_for(|&l| l != Line::Hung).await;
            });
        }
    });
    (addr, set)
}
