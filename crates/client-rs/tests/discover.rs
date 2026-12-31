//! A cluster whose servers come from SRV records, against a name server
//! that answers what the test tells it to. Every server is `localhost` on a
//! port of its own.
#![cfg(feature = "dns")]

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use oxicache_client::{Cluster, Dns, Error, Failover, Zones};
use oxicache_server::Options;
use oxicache_wire::{Op, Status};
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;
use tokio::sync::oneshot;

use common::{
    Line, Served, after_one, alike, any, direct, find_key, frame, line, listen, read_request,
    serve, serve_as, serve_at, until, who_is,
};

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
                    let mut state = state.lock();
                    state.1 += 1;
                    respond(&buf, &state.0)
                };
                socket.send_to(&reply, from).await.unwrap();
            }
        });
        server
    }

    async fn of(servers: &[&Served]) -> Self {
        Self::start(ports(servers)).await
    }

    fn set(&self, records: Records) {
        self.state.lock().0 = records;
    }

    fn asked(&self) -> usize {
        self.state.lock().1
    }

    /// Wait until it was asked `n` more times.
    async fn asked_again(&self, n: usize) {
        let target = self.asked() + n;
        until(|| self.asked() >= target).await;
    }

    fn dns(&self) -> Dns {
        Dns::srv(NAME).nameserver(self.addr)
    }
}

fn ports_of(servers: &[&Served]) -> Vec<u16> {
    servers.iter().map(|s| s.addr().port()).collect()
}

fn ports(servers: &[&Served]) -> Records {
    Records::Ports(servers.iter().map(|s| s.addr().port()).collect(), 3600)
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

fn serve_with(addr: SocketAddr, token: &str) -> Served {
    Served::bind_with(addr, "a", Options::new(token.as_bytes().to_vec()))
}

fn names(servers: &[&Served]) -> Vec<String> {
    let mut names: Vec<_> = servers.iter().map(|s| s.name.clone()).collect();
    names.sort_unstable();
    names
}

/// Wait until the server at `addr` is on `c`'s list as one that is down, and
/// never said who it is.
async fn joined_down(c: &Cluster, addr: SocketAddr) {
    let shown = format!("localhost:{} down", addr.port());
    until(|| format!("{c:?}").contains(&shown)).await;
}

fn live(c: &Cluster) -> Vec<String> {
    let mut live = c.live();
    live.sort_unstable();
    live
}

fn key_on(c: &Cluster, name: &str) -> String {
    find_key(|k| c.node_for(k) == name)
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
    // The ring is the one a client given the addresses has.
    let listed = { Cluster::connect([a.addr(), b.addr()], "t").await.unwrap() };
    for i in 0..200 {
        let key = format!("key:{i}");
        assert_eq!(cluster.node_for(&key), listed.node_for(&key));
        cluster.set(&key, i).await.unwrap();
    }

    // One joins at once; keys that did not move to it are where they were.
    ns.set(ports(&[&a, &b, &c]));
    until(|| cluster.live().len() == 3).await;
    assert_eq!(live(&cluster), names(&[&a, &b, &c]));
    let new = &c.name;
    for i in 0..200 {
        let key = format!("key:{i}");
        let want = (cluster.node_for(&key) != *new).then_some(i);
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

/// A server that moved is followed, and keeps its keys by its name.
#[tokio::test]
async fn a_server_is_followed_to_another_address() {
    let named = |name| serve_as(any(), &format!("{name}-that-moves"), "a");
    let (a, b, moved) = (named("a"), named("b"), named("a"));
    let ns = NameServer::of(&[&a, &b]).await;
    let cluster = Cluster::discover(ns.dns().refresh(TICK), "t")
        .await
        .unwrap();
    assert_eq!(live(&cluster), names(&[&a, &b]));
    let key = key_on(&cluster, &a.name);
    cluster.set(&key, 1).await.unwrap();
    // The old one is gone before the records know.
    let name = a.name.clone();
    a.stop().await;
    ns.set(ports(&[&moved, &b]));
    // Cold there: it is another process.
    until(|| format!("{cluster:?}").contains(&format!("\"{name} (a) up"))).await;
    while cluster.get::<i32>(&key).await.is_err() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    until(|| cluster.live().len() == 2).await;
    assert_eq!(cluster.node_for(&key), name);
    cluster.set(&key, 2).await.unwrap();
    let direct = direct(moved.addr()).await;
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
    let dns = ns.dns().refresh(Duration::MAX);
    let cluster = alike(dns)
        .failover(after_one(NEVER))
        .connect()
        .await
        .unwrap();
    let key = key_on(&cluster, &a.name);
    ns.set(ports(&[&b, &c]));
    a.stop().await;
    cluster.get::<u8>(&key).await.unwrap_err();
    until(|| cluster.live().len() == 2).await;
    assert_eq!(live(&cluster), names(&[&b, &c]));
}

/// Another server at an address says that the zone has changed: DNS is asked where
/// the one that was there is, though no call failed for want of a server.
#[tokio::test]
async fn a_server_that_was_replaced_is_looked_up_at_once() {
    let (a, b) = (serve(), serve());
    let ns = NameServer::of(&[&a, &b]).await;
    let dns = ns.dns().refresh(Duration::MAX);
    let c = alike(dns).failover(after_one(NEVER)).connect().await;
    let c = c.unwrap();
    let (key, name) = (key_on(&c, &a.name), a.name.clone());
    let addr = a.stop().await;
    let other = common::serve_as(addr, "other", "a");
    let moved = common::serve_as(common::any(), &name, "a");
    ns.set(ports(&[&other, &b, &moved]));
    // Whether it is answered or not.
    let _ = c.get::<u8>(&key).await;
    until(|| c.live().len() == 3).await;
    assert_eq!(live(&c), names(&[&other, &b, &moved]));
}

#[tokio::test]
async fn a_ttl_of_zero_is_not_a_busy_loop() {
    let a = serve();
    let ns = NameServer::start(Records::Ports(vec![a.addr().port()], 0)).await;
    let _c = Cluster::discover(ns.dns(), "t").await.unwrap();
    let asked = ns.asked();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(ns.asked(), asked);
}

/// A server that DNS names and that refuses the token is tried again, like any
/// that cannot be used.
#[tokio::test]
async fn a_server_that_refused_the_token_is_let_in_once_it_takes_it() {
    let (a, wrong) = (serve(), serve_with(any(), "other"));
    let addr = wrong.addr();
    let ns = NameServer::of(&[&a]).await;
    let c = Cluster::discover(ns.dns().refresh(TICK), "t")
        .await
        .unwrap();
    let both = names(&[&a, &wrong]);
    ns.set(ports(&[&a, &wrong]));
    let name = wrong.name.clone();
    joined_down(&c, addr).await;
    wrong.stop().await;
    let _right = serve_with(addr, "t");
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
    let records = ports(&[&a, &b]);
    let down = b.stop().await;
    ns.set(records);
    joined_down(&c, down).await;
    assert_eq!(live(&c), names(&[&a]));
}

/// A server that authenticates and pings but holds a GET until it is let go.
async fn slow_server(asked: oneshot::Sender<()>, go: oneshot::Receiver<()>) -> u16 {
    let (listener, addr) = listen().await;
    tokio::spawn(async move {
        let mut hold = Some((asked, go));
        let (mut socket, _) = listener.accept().await.unwrap();
        while let Some((op, _)) = read_request(&mut socket).await {
            let mut status = Status::Ok;
            if op == Op::Get as u8 {
                status = Status::NotFound;
                if let Some((asked, go)) = hold.take() {
                    asked.send(()).unwrap();
                    go.await.unwrap();
                }
            }
            let reply = match op == Op::Auth as u8 {
                true => who_is("slow", "a", 1),
                false => frame(status, b""),
            };
            socket.write_all(&reply).await.unwrap();
        }
    });
    addr.port()
}

#[tokio::test]
async fn a_call_under_way_finishes_on_a_server_that_left() {
    let a = serve();
    let (asked, was_asked) = oneshot::channel();
    let (let_go, go) = oneshot::channel();
    let slow = slow_server(asked, go).await;
    let port = a.addr().port();
    let ns = NameServer::start(Records::Ports(vec![port, slow], 3600)).await;
    let dns = ns.dns().refresh(TICK).remove_after(NonZeroU32::MIN);
    let c = Cluster::discover(dns, "t").await.unwrap();
    let key = key_on(&c, "slow");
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

/// A server that reads nothing more once it has answered AUTH and a PING, and
/// hangs up when told to.
async fn stuck_server(hang_up: oneshot::Receiver<()>) -> u16 {
    let (listener, addr) = listen().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        for reply in [who_is("stuck", "a", 1), frame(Status::Ok, b"")] {
            read_request(&mut socket).await.unwrap();
            socket.write_all(&reply).await.unwrap();
        }
        hang_up.await.unwrap();
    });
    addr.port()
}

/// All the servers that ever said who they are may be gone from DNS, and those
/// that took their place be down.
#[tokio::test]
async fn a_cluster_of_servers_that_never_answered_fails_calls() {
    let (hang_up, told) = oneshot::channel();
    let stuck = stuck_server(told).await;
    let ns = NameServer::start(Records::Ports(vec![stuck], 3600)).await;
    let dns = ns.dns().refresh(TICK).remove_after(NonZeroU32::MIN);
    let c = alike(dns).connect().await.unwrap();
    // The first fills the way, so that the second is not sent.
    let set = |key: &'static str, value: String| {
        let c = c.clone();
        tokio::spawn(async move { c.set(key, value).await })
    };
    let sent = set("big", "x".repeat(16 << 20));
    tokio::time::sleep(TICK).await;
    let unsent = set("k", "1".into());
    tokio::time::sleep(TICK).await;
    let down = serve().stop().await;
    ns.set(Records::Ports(vec![down.port()], 3600));
    until(|| !format!("{c:?}").contains("stuck")).await;
    hang_up.send(()).unwrap();
    sent.await.unwrap().unwrap_err();
    let err = unsent.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::NoZone), "{err:?}");
    let err = c.get::<u8>("k").await.unwrap_err();
    assert!(matches!(err, Error::NoZone), "{err:?}");
    assert_eq!(c.node_for("k"), "");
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

/// Every zone has a name of its own. The one the client is in is looked up, and home
/// while that is another.
#[tokio::test]
async fn each_zone_has_its_own_name() {
    let (a, b) = (serve_at(any(), "a"), serve_at(any(), "b"));
    let (first, second) = (NameServer::of(&[&a]).await, NameServer::of(&[&b]).await);
    let zones = Zones::new()
        .zone("a", first.dns().refresh(TICK))
        .zone("b", second.dns().refresh(TICK));
    let policy = Failover {
        home_after: Duration::ZERO,
        ..after_one(TICK)
    };
    let c = alike(zones).failover(policy).connect().await.unwrap();
    assert_eq!((c.zone(), live(&c)), ("a", names(&[&a])));
    first.asked_again(2).await;
    assert_eq!(second.asked(), 0, "nobody needs it");

    a.stop().await;
    until_in(&c, "b").await;
    assert_eq!(live(&c), names(&[&b]));
    second.asked_again(2).await;
    // It is at another address, and the client goes home there.
    let a = serve_at(any(), "a");
    first.set(Records::Ports(ports_of(&[&a]), 0));
    until_in(&c, "a").await;
    assert_eq!(live(&c), names(&[&a]));
    // The other zone is not in use any more.
    tokio::time::sleep(TICK).await;
    let asked = second.asked();
    tokio::time::sleep(TICK * 5).await;
    assert_eq!(second.asked(), asked);
}

/// How long servers were up that DNS did not know before is not known either, so
/// the client waits before it goes home to them.
#[tokio::test]
async fn a_home_first_heard_of_late_has_to_be_up_for_a_while() {
    let (a, b) = (serve_at(any(), "a"), serve_at(any(), "b"));
    let ns = NameServer::start(Records::NxDomain).await;
    let zones = Zones::new()
        .zone("a", ns.dns().refresh(TICK))
        .zone("b", [b.addr()]);
    let policy = Failover {
        home_after: TICK * 10,
        ..after_one(TICK)
    };
    let c = alike(zones).failover(policy).connect().await.unwrap();
    assert_eq!(c.zone(), "b");
    let start = std::time::Instant::now();
    ns.set(ports(&[&a]));
    until_in(&c, "a").await;
    assert!(start.elapsed() >= TICK * 10, "{:?}", start.elapsed());
}

/// Servers that came back at other addresses are as many as before, although DNS
/// has the old ones still.
#[tokio::test]
async fn a_client_goes_home_to_servers_at_new_addresses() {
    let old = ["a", "a", "a"].map(|zone| serve_at(any(), zone));
    let b = serve_at(any(), "b");
    let ns = NameServer::start(Records::Ports(ports_of(&old.each_ref()), 0)).await;
    let zones = Zones::new()
        .zone("a", ns.dns().refresh(TICK).remove_after(NonZeroU32::MAX))
        .zone("b", [b.addr()]);
    let policy = Failover {
        home_after: TICK,
        ..after_one(TICK)
    };
    let c = alike(zones).failover(policy).connect().await.unwrap();
    let mut called = Vec::new();
    for server in old {
        called.push(server.name.clone());
        server.stop().await;
    }
    until_in(&c, "b").await;
    let new = [0, 1].map(|i| serve_as(any(), &called[i], "a"));
    ns.set(ports(&new.each_ref()));
    until_in(&c, "a").await;
    assert_eq!(live(&c), names(&new.each_ref()));
}

/// A zone that DNS does not know now is where it was when it last did.
#[tokio::test]
async fn a_zone_is_found_without_its_name() {
    let (a, b) = (serve_at(any(), "a"), serve_at(any(), "b"));
    let (first, second) = (NameServer::of(&[&a]).await, NameServer::of(&[&b]).await);
    let zones = Zones::new()
        .zone("a", first.dns().refresh(TICK))
        .zone("b", second.dns().refresh(TICK));
    let policy = Failover {
        home_after: Duration::ZERO,
        ..after_one(TICK)
    };
    let c = alike(zones).home("b").failover(policy).connect().await;
    let c = c.unwrap();
    let addr = b.stop().await;
    until_in(&c, "a").await;
    let b = serve_at(addr, "b");
    until_in(&c, "b").await;
    // The client was in a before, and not since.
    first.set(Records::NxDomain);
    b.stop().await;
    until_in(&c, "a").await;
}

async fn until_in(c: &Cluster, zone: &str) {
    let start = std::time::Instant::now();
    while c.get::<i32>("nothing").await.is_err() || c.zone() != zone {
        assert!(start.elapsed() < Duration::from_secs(20), "in {}", c.zone());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// An update that failed on the way to the address where a server was: the one at
/// its new address is asked to make up for it, if there is no other.
#[tokio::test]
async fn an_update_lost_at_the_old_address_is_made_up_for_at_the_new() {
    let a = serve();
    let (old, set) = line(a.addr()).await;
    let (new, _set) = line(a.addr()).await;
    let ns = NameServer::start(Records::Ports(vec![old.port()], 3600)).await;
    let dns = ns.dns().refresh(TICK).remove_after(NonZeroU32::MIN);
    let c = alike(dns).failover(after_one(NEVER)).connect().await;
    let c = c.unwrap();
    c.set("k", "old").await.unwrap();
    set.send_replace(Line::Hung);
    // Its caller is slow to find out what comes of it.
    let mut write = std::pin::pin!(async { c.set("k", "new").await });
    let waited = tokio::time::timeout(TICK, &mut write).await;
    waited.unwrap_err();
    ns.set(Records::Ports(vec![new.port()], 3600));
    // The old way leads nowhere.
    let get = || tokio::time::timeout(TICK, c.get::<String>("nothing"));
    while !matches!(get().await, Ok(Ok(None))) {}
    assert_eq!(c.get::<String>("k").await.unwrap().unwrap(), "old");
    set.send_replace(Line::Cut);
    write.await.unwrap_err();
    assert_eq!(c.get::<String>("k").await.unwrap(), None);
}
