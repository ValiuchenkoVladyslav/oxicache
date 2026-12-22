//! A cluster whose servers come from SRV records, against a name server
//! that answers what the test tells it to. Every server is `localhost` on a
//! port of its own.
#![cfg(feature = "dns")]

use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oxicache_client::{Cluster, Dns, Error, Failover, Tcp};
use oxicache_server::{Cache, Options, Running, Server};
use oxicache_wire::{self as wire, Op, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::oneshot;

const NAME: &str = "_oxicache._tcp.cache.test";
/// Longer than any test: only a failure makes for a lookup.
const NEVER: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_millis(100);

/// What the name server answers.
#[derive(Clone)]
enum Records {
    /// An SRV record per port, with this TTL in seconds.
    Ports(Vec<u16>, u32),
    NxDomain,
}

/// A name server with one name, and how often it was asked.
#[derive(Clone)]
struct NameServer {
    addr: SocketAddr,
    state: Arc<Mutex<(Records, usize)>>,
}

impl NameServer {
    async fn start(records: Records) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server = Self {
            addr: socket.local_addr().unwrap(),
            state: Arc::new(Mutex::new((records, 0))),
        };
        let state = server.state.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 512];
            loop {
                let (_, from) = socket.recv_from(&mut buf).await.unwrap();
                let reply = {
                    let mut state = state.lock().unwrap();
                    state.1 += 1;
                    respond(&buf, &state.0)
                };
                socket.send_to(&reply, from).await.unwrap();
            }
        });
        server
    }

    async fn of(servers: &[&Running]) -> Self {
        Self::start(ports(servers)).await
    }

    fn set(&self, records: Records) {
        self.state.lock().unwrap().0 = records;
    }

    fn asked(&self) -> usize {
        self.state.lock().unwrap().1
    }

    /// Wait until it was asked `n` more times.
    async fn asked_again(&self, n: usize) {
        let target = self.asked() + n;
        until(|| self.asked() >= target).await;
    }

    fn dns(&self) -> Dns {
        // All on one host, so the port has to be in the name.
        Dns::srv(NAME)
            .nameserver(self.addr)
            .name_by(|host, port| format!("{host}:{port}"))
    }
}

fn ports(servers: &[&Running]) -> Records {
    Records::Ports(
        servers.iter().map(|s| s.local_addr().port()).collect(),
        3600,
    )
}

/// The response to `query`, which asks one question.
fn respond(query: &[u8], records: &Records) -> Vec<u8> {
    let name = query[12..].iter().position(|&b| b == 0).unwrap() + 1;
    let (rcode, ports, ttl) = match records {
        Records::Ports(ports, ttl) => (0, ports.as_slice(), *ttl),
        Records::NxDomain => (3, [].as_slice(), 0),
    };
    let mut r = query[..2].to_vec();
    r.extend([0x81, 0x80 | rcode, 0, 1]);
    r.extend((ports.len() as u16).to_be_bytes());
    r.extend([0; 4]);
    r.extend(&query[12..12 + name + 4]);
    for port in ports {
        // The question's name, SRV, IN.
        r.extend([0xc0, 12, 0, 33, 0, 1]);
        r.extend(ttl.to_be_bytes());
        r.extend(17u16.to_be_bytes());
        // Priority and weight, which nothing reads.
        r.extend([0, 1, 0, 2]);
        r.extend(port.to_be_bytes());
        r.extend(b"\x09LocalHost\0");
    }
    r
}

fn serve() -> Running {
    serve_with("127.0.0.1:0", "t")
}

fn serve_with(addr: &str, token: &str) -> Running {
    let one = NonZeroUsize::new(1).unwrap();
    let cache = Arc::new(Cache::new(NonZeroUsize::new(1 << 20).unwrap(), one));
    let opts = Options::new(token.as_bytes().to_vec());
    Server::bind(addr.parse().unwrap(), cache, opts)
        .unwrap()
        .start()
}

fn name(server: &Running) -> String {
    format!("localhost:{}", server.local_addr().port())
}

fn names(servers: &[&Running]) -> Vec<String> {
    let mut names: Vec<_> = servers.iter().map(|s| name(s)).collect();
    names.sort_unstable();
    names
}

/// Dropping a server joins its threads.
async fn stop(server: Running) {
    tokio::task::spawn_blocking(move || drop(server))
        .await
        .unwrap();
}

/// Wait until `server` is on `c`'s list as one that is down.
async fn joined_down(c: &Cluster, server: &str) {
    until(|| format!("{c:?}").contains(&format!("{server} down"))).await;
}

fn live(c: &Cluster) -> Vec<String> {
    let mut live = c.live();
    live.sort_unstable();
    live
}

async fn until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("never happened");
}

fn key_on(c: &Cluster, name: &str) -> String {
    (0..10_000)
        .map(|i| format!("key:{i}"))
        .find(|k| c.node_for(k) == name)
        .unwrap()
}

#[tokio::test]
async fn the_ring_follows_the_records() {
    let (a, b, c) = (serve(), serve(), serve());
    let ns = NameServer::of(&[&a, &b]).await;
    let dns = ns.dns().refresh(TICK);
    let cluster = Cluster::discover(dns.remove_after(NonZeroU32::new(8).unwrap()), "t")
        .await
        .unwrap();
    assert_eq!(live(&cluster), names(&[&a, &b]));
    // The ring is the one a client given the same names has.
    let listed = {
        let servers = [&a, &b].map(|s| (name(s), s.local_addr()));
        Cluster::connect(servers, "t").await.unwrap()
    };
    for i in 0..200 {
        let key = format!("key:{i}");
        assert_eq!(cluster.node_for(&key), listed.node_for(&key));
        cluster.set(&key, i).await.unwrap();
    }

    // One joins at once; keys that did not move to it are where they were.
    ns.set(ports(&[&a, &b, &c]));
    until(|| cluster.live().len() == 3).await;
    assert_eq!(live(&cluster), names(&[&a, &b, &c]));
    let new = name(&c);
    for i in 0..200 {
        let key = format!("key:{i}");
        let want = (cluster.node_for(&key) != new).then_some(i);
        assert_eq!(cluster.get::<i32>(&key).await.unwrap(), want, "{key}");
    }

    // One that is gone from the records leaves, but not on the first answer.
    ns.set(ports(&[&a, &c]));
    ns.asked_again(1).await;
    assert_eq!(cluster.live().len(), 3);
    until(|| cluster.live().len() == 2).await;
    assert_eq!(live(&cluster), names(&[&a, &c]));
    assert_eq!(cluster.get::<i32>("nothing").await.unwrap(), None);
}

/// A server that moved is followed, and stays itself by its name.
#[tokio::test]
async fn a_named_server_is_followed_to_another_address() {
    let (a, b, c) = (serve(), serve(), serve());
    let ns = NameServer::of(&[&a, &b]).await;
    let fixed = b.local_addr().port();
    let name = move |_: &str, port| if port == fixed { "b" } else { "a" }.to_string();
    let dns = ns.dns().refresh(TICK).name_by(name);
    let cluster = Cluster::discover(dns, "t").await.unwrap();
    assert_eq!(live(&cluster), ["a", "b"]);
    let key = key_on(&cluster, "a");
    cluster.set(&key, 1).await.unwrap();
    ns.set(ports(&[&c, &b]));
    // Cold there: it is another process.
    while cluster.get::<i32>(&key).await.unwrap().is_some() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(cluster.node_for(&key), "a");
    assert_eq!(live(&cluster), ["a", "b"]);
    cluster.set(&key, 2).await.unwrap();
    let direct = Cluster::connect([("a", c.local_addr())], "t")
        .await
        .unwrap();
    assert_eq!(direct.get::<i32>(&key).await.unwrap(), Some(2));
}

#[tokio::test]
async fn a_bad_answer_changes_nothing() {
    let (a, b) = (serve(), serve());
    let ns = NameServer::of(&[&a, &b]).await;
    let dns = ns.dns().refresh(TICK).remove_after(NonZeroU32::MIN);
    let c = Cluster::discover(dns, "t").await.unwrap();
    // The resolver may ask more than once per lookup; either way these are
    // several lookups.
    for bad in [Records::NxDomain, Records::Ports(vec![], 3600)] {
        ns.set(bad);
        ns.asked_again(10).await;
        assert_eq!(live(&c), names(&[&a, &b]));
    }
    // And it is still looking.
    ns.set(ports(&[&a]));
    until(|| live(&c) == names(&[&a])).await;
}

#[tokio::test]
async fn a_first_lookup_that_finds_nothing_is_an_error() {
    let ns = NameServer::start(Records::NxDomain).await;
    for bad in [Records::NxDomain, Records::Ports(vec![], 3600)] {
        ns.set(bad);
        let err = Cluster::discover(ns.dns(), "t").await.unwrap_err();
        assert!(matches!(&err, Error::Io(_)), "{err:?}");
        assert!(err.to_string().contains(NAME), "{err}");
    }
}

/// The lookup is not due for an hour, so it is the failure that brings it.
#[tokio::test]
async fn a_failed_server_is_looked_up_at_once() {
    let (a, b, c) = (serve(), serve(), serve());
    let ns = NameServer::of(&[&a, &b]).await;
    let failover = Failover {
        failures: NonZeroU32::MIN,
        retry: NEVER,
    };
    let dns = ns.dns().refresh(Duration::MAX);
    let cluster = Cluster::builder(dns, |_, _, _| Tcp::new("t"))
        .failover(failover)
        .connect()
        .await
        .unwrap();
    let key = key_on(&cluster, &name(&a));
    ns.set(ports(&[&b, &c]));
    stop(a).await;
    cluster.get::<u8>(&key).await.unwrap_err();
    until(|| cluster.live().len() == 2).await;
    assert_eq!(live(&cluster), names(&[&b, &c]));
}

#[tokio::test]
async fn a_ttl_of_zero_is_not_a_busy_loop() {
    let a = serve();
    let ns = NameServer::start(Records::Ports(vec![a.local_addr().port()], 0)).await;
    let _c = Cluster::discover(ns.dns(), "t").await.unwrap();
    let asked = ns.asked();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(ns.asked(), asked);
}

/// A refused token is final for a connection, but not for a server that DNS
/// still names: it is tried anew at every answer.
#[tokio::test]
async fn a_server_that_refused_the_token_is_let_in_once_it_takes_it() {
    let (a, wrong) = (serve(), serve_with("127.0.0.1:0", "other"));
    let addr = wrong.local_addr();
    let ns = NameServer::of(&[&a]).await;
    let c = Cluster::discover(ns.dns().refresh(TICK), "t")
        .await
        .unwrap();
    let both = names(&[&a, &wrong]);
    ns.set(ports(&[&a, &wrong]));
    let name = name(&wrong);
    joined_down(&c, &name).await;
    stop(wrong).await;
    let _right = serve_with(&addr.to_string(), "t");
    until(|| live(&c) == both).await;
    c.set(key_on(&c, &name), 1u8).await.unwrap();
}

#[tokio::test]
async fn a_server_that_joins_down_starts_out_of_the_ring() {
    let (a, b) = (serve(), serve());
    let ns = NameServer::of(&[&a]).await;
    let c = Cluster::discover(ns.dns().refresh(TICK), "t")
        .await
        .unwrap();
    let down = name(&b);
    let records = ports(&[&a, &b]);
    stop(b).await;
    ns.set(records);
    joined_down(&c, &down).await;
    assert_eq!(live(&c), names(&[&a]));
}

/// A server that authenticates and pings but holds a GET until it is let go.
async fn slow_server(asked: oneshot::Sender<()>, go: oneshot::Receiver<()>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut hold = Some((asked, go));
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut header = [0u8; wire::HEADER_LEN];
        while socket.read_exact(&mut header).await.is_ok() {
            let (op, len) = wire::decode_header(&header);
            socket.read_exact(&mut vec![0u8; len]).await.unwrap();
            let mut status = Status::Ok;
            if op == Op::Get as u8 {
                status = Status::NotFound;
                if let Some((asked, go)) = hold.take() {
                    asked.send(()).unwrap();
                    go.await.unwrap();
                }
            }
            let reply = wire::encode_header(status as u8, 0);
            socket.write_all(&reply).await.unwrap();
        }
    });
    port
}

#[tokio::test]
async fn a_call_under_way_finishes_on_a_server_that_left() {
    let a = serve();
    let (asked, was_asked) = oneshot::channel();
    let (let_go, go) = oneshot::channel();
    let slow = slow_server(asked, go).await;
    let port = a.local_addr().port();
    let ns = NameServer::start(Records::Ports(vec![port, slow], 3600)).await;
    let dns = ns.dns().refresh(TICK).remove_after(NonZeroU32::MIN);
    let c = Cluster::discover(dns, "t").await.unwrap();
    let key = key_on(&c, &format!("localhost:{slow}"));
    let call = tokio::spawn({
        let c = c.clone();
        async move { c.get::<u8>(&key).await }
    });
    was_asked.await.unwrap();
    ns.set(ports(&[&a]));
    until(|| live(&c) == names(&[&a])).await;
    let_go.send(()).unwrap();
    assert_eq!(call.await.unwrap().unwrap(), None);
}

#[tokio::test]
async fn lookups_end_with_the_cluster() {
    let a = serve();
    let ns = NameServer::of(&[&a]).await;
    let c = Cluster::discover(ns.dns().refresh(TICK), "t")
        .await
        .unwrap();
    ns.asked_again(2).await;
    drop(c);
    // One may be under way.
    tokio::time::sleep(TICK).await;
    let asked = ns.asked();
    tokio::time::sleep(TICK * 5).await;
    assert_eq!(ns.asked(), asked);
}
