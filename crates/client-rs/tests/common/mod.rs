//! Servers for the tests: real ones that are called the same after a restart,
//! and scripted ones; and the clients of them.
#![allow(dead_code, reason = "no test file uses all of it")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use oxicache_client::{Builder, Cluster, Error, Failover, ServerName, Tcp, Tls, Zones};
use oxicache_server::{Cache, Options, Running, Server, tls};
use oxicache_wire::{self as wire, Identity, Op, Status};
use parking_lot::Mutex;
use serde::de::IgnoredAny;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

pub const HOUR: Duration = Duration::from_secs(3600);
pub const TICK: Duration = Duration::from_millis(100);

/// The name of the server at every address there was one at.
static NAMES: LazyLock<Mutex<HashMap<SocketAddr, String>>> = LazyLock::new(Mutex::default);

const SERVER_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
pub const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

/// The options of a server that takes the token `t`. It says that it has a log,
/// which it takes to be one of several zones, though it has none.
pub fn opts() -> Options {
    taking("t")
}

/// The same of one that takes another token.
pub fn taking(token: &str) -> Options {
    let mut opts = Options::new(token);
    opts.identity.has_log = true;
    opts
}

/// The same, over TLS.
pub fn tls_opts() -> Options {
    opts().tls(Some(tls::server_config(Path::new(SERVER_PEM)).unwrap()))
}

/// What checks the certificate of [`tls_opts`] against `name`.
pub fn trusting(name: &str) -> Tls {
    Tls::trusting(Path::new(CA_PEM))
        .unwrap()
        .server_name(ServerName::try_from(name.to_string()).unwrap())
}

pub fn cache(mib: usize, shards: usize) -> Arc<Cache> {
    let n = |n| NonZeroUsize::new(n).unwrap();
    Arc::new(Cache::new(n(mib << 20), n(shards)))
}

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
    /// A server in `zone`: called as the one before it at `addr` was, or as
    /// no other is.
    pub fn bind_with(addr: SocketAddr, zone: &str, opts: Options) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let was = NAMES.lock().get(&addr).cloned();
        let name = was.unwrap_or_else(|| format!("s{}", NEXT.fetch_add(1, Relaxed)));
        Self::bind_as(addr, &name, zone, opts)
    }

    pub fn bind_as(addr: SocketAddr, name: &str, zone: &str, opts: Options) -> Self {
        Self::bind(addr, name, zone, opts, cache(1, 1))
    }

    pub fn bind(
        addr: SocketAddr,
        name: &str,
        zone: &str,
        opts: Options,
        cache: Arc<Cache>,
    ) -> Self {
        let server = Server::bind(addr, cache, opts.identity(name, zone))
            .unwrap()
            .start();
        let addr = server.local_addr();
        NAMES.lock().insert(addr, name.into());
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
    serve_at(any(), "a")
}

pub fn serve_at(addr: SocketAddr, zone: &str) -> Served {
    Served::bind_with(addr, zone, opts())
}

pub fn serve_as(addr: SocketAddr, name: &str, zone: &str) -> Served {
    Served::bind_as(addr, name, zone, opts())
}

/// `n` servers and the addresses they listen on.
pub fn servers(n: usize) -> (Vec<Served>, Vec<SocketAddr>) {
    each(&vec!["a"; n])
}

/// A server in each of `zones`, and the addresses they listen on.
pub fn each(zones: &[&str]) -> (Vec<Served>, Vec<SocketAddr>) {
    let servers: Vec<_> = zones.iter().map(|z| serve_at(any(), z)).collect();
    let addrs = servers.iter().map(Served::addr).collect();
    (servers, addrs)
}

/// Where the server called `name` is, or was last.
pub fn addr_of(name: &str) -> SocketAddr {
    let names = NAMES.lock();
    let real = names.iter().find(|(_, n)| *n == name).map(|(a, _)| *a);
    real.unwrap_or_else(|| name.parse().unwrap())
}

/// What the server at `addr` is called.
pub fn name_at(addr: SocketAddr) -> String {
    NAMES.lock()[&addr].clone()
}

/// The builder of servers that all take the token `t`.
pub fn alike(zones: impl Into<Zones>) -> Builder {
    Cluster::builder(zones, |_, _| Tcp::new("t"))
}

/// Zones of these names and servers, in this order.
pub fn zones(of: &[(&str, &[SocketAddr])]) -> Zones {
    of.iter()
        .fold(Zones::new(), |all, (name, addrs)| all.zone(*name, *addrs))
}

/// Drops a server after one failure and tries it again after `retry`.
pub fn after_one(retry: Duration) -> Failover {
    Failover {
        failures: NonZeroU32::MIN,
        retry,
        ..Failover::default()
    }
}

/// The same after a [`TICK`], and goes home once that was up for `wait`.
pub fn home_after(wait: Duration) -> Failover {
    Failover {
        home_after: wait,
        ..after_one(TICK)
    }
}

/// A cluster of only the server at `addr`, to look at what that one holds.
pub async fn direct(addr: SocketAddr) -> Cluster {
    alike([addr]).connect().await.unwrap()
}

/// The first key that `is` true of, found by trying keys in order.
pub fn find_key(is: impl Fn(&str) -> bool) -> String {
    (0..10_000)
        .map(|i| format!("key:{i}"))
        .find(|k| is(k))
        .expect("some key of 10 000 lands on every server")
}

/// Whether `err` is a server's answer with this status.
pub fn refused(err: &Error, with: Status) -> bool {
    matches!(err, Error::Status { status, .. } if *status == with)
}

/// A complete response frame.
pub fn frame(status: Status, body: &[u8]) -> Vec<u8> {
    let mut frame = wire::encode_header(status as u8, body.len()).to_vec();
    frame.extend_from_slice(body);
    frame
}

/// The answer to AUTH of a scripted server at `addr`: it is called that.
pub fn who(addr: SocketAddr) -> Vec<u8> {
    who_is(&addr.to_string(), "a", 1)
}

pub fn who_is(name: &str, zone: &str, instance: u64) -> Vec<u8> {
    who_has(name, zone, instance, true)
}

/// The same of one that has a log, or not.
pub fn who_has(name: &str, zone: &str, instance: u64, has_log: bool) -> Vec<u8> {
    let identity = Identity {
        name: name.into(),
        zone: zone.into(),
        instance,
        has_log,
        version: "0".into(),
    };
    frame(Status::Ok, &identity.encode())
}

/// Answer as an empty server would that is called by its address: a miss to a
/// GET, `Ok` to anything else.
pub async fn answer(socket: &mut TcpStream, op: u8) -> std::io::Result<()> {
    let reply = match Op::from_u8(op) {
        Some(Op::Auth) => who(socket.local_addr()?),
        Some(Op::Get) => frame(Status::NotFound, b""),
        _ => frame(Status::Ok, b""),
    };
    socket.write_all(&reply).await
}

/// The same of the two requests that a cluster opens with, AUTH and PING.
pub async fn greet(socket: &mut TcpStream) {
    for _ in 0..2 {
        let (op, _) = read_request(socket).await.unwrap();
        answer(socket, op).await.unwrap();
    }
}

pub async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind(any()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// A scripted server: `handle` runs on a task of its own for every connection,
/// as long as the test does.
pub async fn scripted<F, Fut>(handle: F) -> SocketAddr
where
    F: Fn(TcpStream) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (listener, addr) = listen().await;
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(handle(socket));
        }
    });
    addr
}

/// A scripted server of that name and zone, and all it was asked but for AUTH and
/// PING: each item's op and key. It answers `Ok`, unless `hangs_up` says to end the
/// connection instead.
pub async fn recorder(
    name: &'static str,
    zone: &'static str,
    has_log: bool,
    hangs_up: impl Fn(Op) -> bool + Clone + Send + 'static,
) -> (SocketAddr, Asked) {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let instance = NEXT.fetch_add(1, Relaxed);
    let asked = Asked::default();
    let record = asked.clone();
    let addr = scripted(move |mut socket| {
        let (record, hangs_up) = (record.clone(), hangs_up.clone());
        async move {
            while let Some((op, body)) = read_request(&mut socket).await {
                let op = Op::from_u8(op).unwrap();
                let one = |&(op, item): &(u8, &[u8])| {
                    let key = String::from_utf8_lossy(wire::key_of(op, item));
                    (Op::from_u8(op).unwrap(), key.into_owned())
                };
                let reply = match op {
                    Op::Auth => who_has(name, zone, instance, has_log),
                    Op::Ping => frame(Status::Ok, b""),
                    _ => {
                        let items: Vec<_> = match op {
                            Op::Batch => wire::frames(&body).unwrap().collect(),
                            _ => vec![(op as u8, &body[..])],
                        };
                        record.lock().extend(items.iter().map(one));
                        if items
                            .iter()
                            .any(|&(op, _)| hangs_up(Op::from_u8(op).unwrap()))
                        {
                            return;
                        }
                        let ok = frame(Status::Ok, b"");
                        match op {
                            Op::Batch => {
                                let mut all = (items.len() as u32).to_le_bytes().to_vec();
                                all.extend(ok.repeat(items.len()));
                                frame(Status::Ok, &all)
                            }
                            _ => ok,
                        }
                    }
                };
                socket.write_all(&reply).await.unwrap();
            }
        }
    })
    .await;
    (addr, asked)
}

/// What a [`recorder`] was asked.
pub type Asked = Arc<Mutex<Vec<(Op, String)>>>;

/// Read one request, its op and its body; `None` once the client has gone.
pub async fn read_request(socket: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0; wire::HEADER_LEN];
    socket.read_exact(&mut header).await.ok()?;
    let (op, len) = wire::decode_header(&header);
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await.ok()?;
    Some((op, body))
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

/// Call until the client is in `zone`.
pub async fn until_in(c: &Cluster, zone: &str) {
    let start = Instant::now();
    while c.get::<i64>("nothing").await.is_err() || c.zone() != zone {
        assert!(start.elapsed() < Duration::from_secs(20), "in {}", c.zone());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Read `key` until there is nothing.
pub async fn until_gone(c: &Cluster, key: &str) {
    let start = Instant::now();
    while c.get::<IgnoredAny>(key).await.unwrap().is_some() {
        assert!(start.elapsed() < Duration::from_secs(10), "{key} is there");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The servers at `addrs`, each behind a way of its own.
pub async fn lines(addrs: &[SocketAddr]) -> (Vec<SocketAddr>, Vec<watch::Sender<Line>>) {
    let (mut vias, mut sets) = (Vec::new(), Vec::new());
    for &addr in addrs {
        let (via, set) = line(addr).await;
        vias.push(via);
        sets.push(set);
    }
    (vias, sets)
}

/// A way to `to` on which every answer takes `delay`.
pub async fn slow(to: SocketAddr, delay: Duration) -> SocketAddr {
    scripted(move |client| async move {
        let server = TcpStream::connect(to).await.unwrap();
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        tokio::spawn(async move { tokio::io::copy(&mut from_client, &mut to_server).await });
        let mut buf = [0; 4096];
        while let Ok(n @ 1..) = from_server.read(&mut buf).await {
            tokio::time::sleep(delay).await;
            if to_client.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    })
    .await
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
    let set = watch::Sender::new(Line::Up);
    let line = set.subscribe();
    let addr = scripted(move |mut client| {
        let mut line = line.clone();
        async move {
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
        }
    })
    .await;
    (addr, set)
}

/// Numbers that are the same in every run of a test.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}
