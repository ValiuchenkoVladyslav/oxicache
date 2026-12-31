//! A cluster over real servers: where keys land, what a batch split over
//! several servers answers, and what happens when one of them stops.

mod common;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use oxicache_client::{Batch, Bucket, Builder, Cluster, Error, Expiry, Failover, Tcp, Tls};
use oxicache_server::{Options, Server};
use oxicache_wire::{Op, Status};
use tokio::io::AsyncWriteExt;

use common::{
    CA_PEM, Line, Served, addr_of, after_one, alike, any, cache, direct, find_key, frame, lines,
    listen, opts, read_request, refused, scripted, serve, serve_at, servers, taking, tls_opts,
    trusting, until, who,
};

/// A cluster that drops a server after one failure and retries it after
/// `retry`, so a test does not wait 30 s to see either.
async fn cluster(addrs: &[SocketAddr], retry: Duration) -> Cluster {
    let to = alike(addrs).failover(after_one(retry));
    to.connect().await.unwrap()
}

/// The builder of servers that all take the token `t`, over TLS.
fn secure(addrs: &[SocketAddr], tls: Tls) -> Builder {
    Cluster::builder(addrs, move |_, _| Tcp::new("t").tls(tls.clone()))
}

/// [`Cluster::node_for`] and [`Cluster::live`] answer names: read them back
/// as the addresses of the servers called that.
trait Addrs {
    fn owner(&self, key: impl AsRef<[u8]>) -> SocketAddr;
    fn live_addrs(&self) -> Vec<SocketAddr>;
}

impl Addrs for Cluster {
    fn owner(&self, key: impl AsRef<[u8]>) -> SocketAddr {
        addr_of(&self.node_for(key))
    }

    fn live_addrs(&self) -> Vec<SocketAddr> {
        self.live().iter().map(|n| addr_of(n)).collect()
    }
}

/// A key the ring gives to `addr`, found by trying keys in order.
fn key_on(c: &Cluster, addr: SocketAddr) -> String {
    find_key(|k| c.owner(k) == addr)
}

/// Several buckets are taken from in one step only on one server, which a
/// route picks for all of them; without one the call is refused unsent,
/// wherever its keys happen to be.
#[tokio::test]
async fn a_take_goes_to_its_route_or_its_only_key() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let hour = Duration::from_secs(3600);
    for i in 0..20 {
        let (user, ip) = (format!("user:{i}"), format!("ip:{i}"));
        let both = [Bucket::new(&user, 2, hour), Bucket::new(&ip, 1, hour)];
        assert!(matches!(c.take_tokens(&both).await, Err(Error::NoRoute(2))));
        // Alone, a bucket is with its key, where other calls find it.
        assert_eq!(c.take_tokens(&both[..1]).await.unwrap().remaining(), [1]);
        assert!(c.ttl(&user).await.unwrap().is_some());

        let route = format!("limit:{i}");
        assert!(c.take_tokens(&both).route(&route).await.unwrap().allowed());
        assert!(!c.take_tokens(&both).route(&route).await.unwrap().allowed());
        let owner = direct(c.owner(&route)).await;
        for key in [&user, &ip] {
            assert!(owner.ttl(key).await.unwrap().is_some(), "{key}");
        }
    }
}

#[tokio::test]
async fn every_key_lives_on_exactly_one_server() {
    let (servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = (0..300).map(|i| format!("user:{i}")).collect();
    for k in &keys {
        c.set(k, k.len() as u32).await.unwrap();
    }
    // Ask every server for every key directly: the one the ring names has
    // it, the others never heard of it.
    let mut each = Vec::new();
    for s in &servers {
        each.push((s.addr(), direct(s.addr()).await));
    }
    let mut held = vec![0; servers.len()];
    for k in &keys {
        let owner = c.owner(k);
        for (i, (addr, client)) in each.iter().enumerate() {
            let got = client.get::<u32>(k).await.unwrap();
            if *addr == owner {
                assert_eq!(got, Some(k.len() as u32), "{k} missing from its server");
                held[i] += 1;
            } else {
                assert_eq!(got, None, "{k} also on {addr}");
            }
        }
        assert_eq!(c.get::<u32>(k).await.unwrap(), Some(k.len() as u32));
    }
    assert!(held.iter().all(|&n| n > 0), "keys bunched up: {held:?}");
}

#[tokio::test]
async fn clusters_agree_on_where_a_key_lives() {
    let (_servers, addrs) = servers(4);
    let forward = cluster(&addrs, Duration::from_secs(30)).await;
    let backward = cluster(
        &addrs.iter().rev().copied().collect::<Vec<_>>(),
        Duration::from_secs(30),
    )
    .await;
    for i in 0..500 {
        let key = format!("user:{i}");
        assert_eq!(forward.owner(&key), backward.owner(&key), "{key}");
    }
}

#[tokio::test]
async fn a_server_that_stops_answering_is_dropped_and_its_keys_move() {
    let (mut servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let dying = servers.remove(0);
    let key = key_on(&c, dying.addr());
    c.set(&key, 1u8).await.unwrap();
    let gone = dying.stop().await;

    // The call that finds the server down is the one that fails.
    let err = c.get::<u8>(&key).await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    assert_eq!(c.live_addrs(), addrs[1..], "the dead server left the ring");
    assert_ne!(c.owner(&key), gone);

    // The next call goes to the server that took the key over, where it is
    // cold: nothing is copied between servers.
    assert_eq!(c.get::<u8>(&key).await.unwrap(), None);
    c.set(&key, 2u8).await.unwrap();
    assert_eq!(c.get::<u8>(&key).await.unwrap(), Some(2));
    // Keys that never belonged to it are untouched.
    for i in 0..100 {
        let k = format!("elsewhere:{i}");
        if c.owner(&k) != gone {
            c.set(&k, 7u8).await.unwrap();
            assert_eq!(c.get::<u8>(&k).await.unwrap(), Some(7));
        }
    }
}

#[tokio::test]
async fn a_dropped_server_is_let_back_in_after_the_retry() {
    let (mut servers, addrs) = servers(3);
    let retry = Duration::from_millis(300);
    let c = cluster(&addrs, retry).await;
    let dying = servers.remove(0);
    let key = key_on(&c, dying.addr());
    let gone = dying.stop().await;
    c.get::<u8>(&key).await.unwrap_err();
    assert_eq!(c.live_addrs().len(), 2);

    // Still out while the retry window lasts, whatever happens on the way.
    assert_ne!(c.owner(&key), gone);
    let back = serve_at(gone, "a");
    assert_eq!(back.addr(), gone);
    tokio::time::sleep(retry + Duration::from_millis(100)).await;

    assert_eq!(c.owner(&key), gone, "the key belongs to it again");
    c.set(&key, 3u8).await.unwrap();
    assert_eq!(c.get::<u8>(&key).await.unwrap(), Some(3));
    assert_eq!(c.live_addrs().len(), 3, "one answer puts it back for good");
}

#[tokio::test]
async fn a_cluster_that_is_all_down_still_tries_the_key_owner() {
    let (mut servers, addrs) = servers(2);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = addrs.iter().map(|&a| key_on(&c, a)).collect();
    let (first, second) = (servers.remove(0), servers.remove(0));
    let (gone, other) = (first.stop().await, second.stop().await);
    for key in &keys {
        c.get::<u8>(key).await.unwrap_err();
    }
    assert!(c.live_addrs().is_empty(), "both servers dropped");
    // With nothing in the ring a key still goes to its own server, which is
    // what finds out that server is back.
    let back = serve_at(gone, "a");
    assert_eq!(back.addr(), gone);
    assert_eq!(c.owner(&keys[0]), gone);
    assert_eq!(c.get::<u8>(&keys[0]).await.unwrap(), None);
    assert_eq!(c.live_addrs(), vec![gone], "one answer, one server back");
    // The one still down keeps none of its keys: with a server in the ring
    // again they go to it rather than to the server that is not answering.
    assert!(!c.live_addrs().contains(&other));
    assert_eq!(c.owner(&keys[1]), gone);
    assert_eq!(c.get::<u8>(&keys[1]).await.unwrap(), None);
}

#[tokio::test]
async fn a_refused_call_is_not_a_failed_server() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    // Bigger than the whole cache: the server answers, it just says no.
    let huge = vec![0u8; 2 << 20];
    for _ in 0..3 {
        let err = c.set("big", &huge).await.unwrap_err();
        assert!(refused(&err, Status::TooLarge), "{err}");
    }
    assert_eq!(
        c.live_addrs(),
        addrs,
        "a refusal is the call's, not the server's"
    );
    c.set("small", 1u8).await.unwrap();
}

#[tokio::test]
async fn without_a_policy_a_key_never_leaves_its_server() {
    let (mut servers, addrs) = servers(3);
    let c = alike(&addrs).failover(None).connect().await.unwrap();
    let dying = servers.remove(0);
    let key = key_on(&c, dying.addr());
    let gone = dying.stop().await;
    for _ in 0..3 {
        let err = c.get::<u8>(&key).await.unwrap_err();
        assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    }
    assert_eq!(c.owner(&key), gone, "no failover, no move");
    assert_eq!(c.live_addrs(), addrs);
    // Every other server keeps serving its own share.
    let elsewhere = key_on(&c, addrs[1]);
    c.set(&elsewhere, 1u8).await.unwrap();
    assert_eq!(c.get::<u8>(&elsewhere).await.unwrap(), Some(1));
}

#[tokio::test]
async fn a_batch_is_split_over_the_servers_and_answered_in_order() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = (0..60).map(|i| format!("item:{i}")).collect();
    let owners: BTreeSet<_> = keys.iter().map(|k| c.owner(k)).collect();
    assert_eq!(owners.len(), 3, "the keys must span the cluster");
    let mut b = Batch::new();
    let sets: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| b.set(k, i as u32).unwrap())
        .collect();
    let out = c.batch(b).await.unwrap();
    assert_eq!(out.len(), keys.len());
    for s in sets {
        out.get(s).unwrap();
    }

    // A mix of every op, answered slot by slot in the order it was built.
    let mut b = Batch::new();
    let gets: Vec<_> = keys.iter().map(|k| b.get::<u32>(k)).collect();
    let missing = b.get::<u32>("nobody:home");
    let dropped = b.del(&keys[7]);
    let never = b.del("nobody:home");
    let written = b.set("fresh", "v").unwrap();
    let out = c.batch(b).await.unwrap();
    for (i, slot) in gets.into_iter().enumerate() {
        assert_eq!(out.get(slot).unwrap(), Some(i as u32), "item {i}");
    }
    assert_eq!(out.get(missing).unwrap(), None);
    assert!(out.get(dropped).unwrap());
    assert!(!out.get(never).unwrap());
    out.get(written).unwrap();
    assert_eq!(c.get::<u32>(&keys[7]).await.unwrap(), None, "del landed");
    assert_eq!(
        c.get::<String>("fresh").await.unwrap().as_deref(),
        Some("v")
    );
}

#[tokio::test]
async fn a_batch_of_one_server_s_keys_goes_to_that_server() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let key = key_on(&c, addrs[1]);
    let mut b = Batch::new();
    let write = b.set(&key, 1u8).unwrap();
    let read = b.get::<u8>(&key);
    let out = c.batch(b).await.unwrap();
    out.get(write).unwrap();
    assert_eq!(out.get(read).unwrap(), Some(1), "a get after its own set");
    assert_eq!(c.owner(&key), addrs[1]);
}

/// Keys enough for each of a few servers to have some.
fn many() -> Vec<String> {
    (0..60).map(|i| format!("item:{i}")).collect()
}

/// A GET for each of `keys`: what is stored there, or for those that `is_lost`
/// says so of the error of their server, which is `why`.
async fn read(c: &Cluster, keys: &[String], is_lost: &[bool], why: fn(&Error) -> bool) {
    assert!(is_lost.contains(&false));
    let mut b = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| b.get::<u32>(k)).collect();
    let out = c.batch(b).await.unwrap();
    assert_eq!(out.len(), keys.len());
    for (i, (slot, is_lost)) in slots.into_iter().zip(is_lost).enumerate() {
        match (out.get(slot), out.status(i)) {
            (Err(e), None) if *is_lost && why(&e) => {}
            (Ok(Some(n)), Some(Status::Ok)) if !is_lost => assert_eq!(n, i as u32),
            got => panic!("{}, lost: {is_lost}: {got:?}", keys[i]),
        }
    }
}

#[tokio::test]
async fn a_batch_loses_what_a_server_that_is_down_has_and_moves_on_after() {
    let (mut servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys = many();
    for (i, k) in keys.iter().enumerate() {
        c.set(k, i as u32).await.unwrap();
    }
    let gone = servers.remove(0).stop().await;
    let is_lost: Vec<_> = keys.iter().map(|k| c.owner(k) == gone).collect();
    assert!(is_lost.contains(&true));
    let is_down = |e: &Error| matches!(e, Error::Io(_) | Error::Closed);
    read(&c, &keys, &is_lost, is_down).await;
    assert_eq!(c.live_addrs(), addrs[1..]);

    // With the server out of the ring the same batch is served by the two
    // that are left.
    let mut b = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| b.get::<u32>(k)).collect();
    let out = c.batch(b).await.unwrap();
    for (i, slot) in slots.into_iter().enumerate() {
        let kept = (!is_lost[i]).then_some(i as u32);
        assert_eq!(out.get(slot).unwrap(), kept);
    }
}

/// The error of an item is the one that a call of its own would have had, and
/// says as much.
#[tokio::test]
async fn an_item_has_the_error_of_its_server() {
    let refusing = scripted(|mut socket| async move {
        let addr = socket.local_addr().unwrap();
        while let Some((op, _)) = read_request(&mut socket).await {
            let reply = match Op::from_u8(op).unwrap() {
                Op::Auth => who(addr),
                Op::Ping => frame(Status::Ok, b""),
                _ => frame(Status::TooLarge, b"no room"),
            };
            socket.write_all(&reply).await.unwrap();
        }
    })
    .await;
    let real = serve();
    let c = cluster(&[real.addr(), refusing], Duration::from_secs(30)).await;
    let keys = many();
    let is_lost: Vec<_> = keys.iter().map(|k| c.owner(k) == refusing).collect();
    assert!(is_lost.contains(&true));
    let on = direct(real.addr()).await;
    for (i, k) in keys.iter().enumerate() {
        on.set(k, i as u32).await.unwrap();
    }
    let why = |e: &Error| matches!(e, Error::Status { status: Status::TooLarge, message } if message == "no room");
    read(&c, &keys, &is_lost, why).await;
}

/// One that hangs is waited for, once, and then costs what it has.
#[tokio::test]
async fn a_batch_loses_what_a_silent_server_has() {
    let (_servers, addrs) = servers(3);
    let (vias, sets) = lines(&addrs).await;
    let silence = Duration::from_millis(300);
    let c = Cluster::builder(vias, move |_, _| Tcp::new("t").silence(silence));
    let c = c.connect().await.unwrap();
    let keys = many();
    for (i, k) in keys.iter().enumerate() {
        c.set(k, i as u32).await.unwrap();
    }
    sets[0].send_replace(Line::Hung);
    let is_lost: Vec<_> = keys.iter().map(|k| c.owner(k) == addrs[0]).collect();
    assert!(is_lost.contains(&true));
    let start = std::time::Instant::now();
    read(&c, &keys, &is_lost, |e| matches!(e, Error::Closed)).await;
    assert!(start.elapsed() >= silence);
}

/// Nobody answered anything: that is a failure of the call, the first there was.
#[tokio::test]
async fn a_batch_fails_if_all_of_its_servers_do() {
    let (servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys = many();
    let owners: BTreeSet<_> = keys.iter().map(|k| c.owner(k)).collect();
    assert_eq!(owners.len(), 3);
    for s in servers {
        s.stop().await;
    }
    let mut b = Batch::new();
    for k in &keys {
        b.get::<u32>(k);
    }
    let err = c.batch(b).await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
}

/// The server at an address is another one by now, and with that its zone is
/// down: there is no other to send its share to. What the first had is in hand.
#[tokio::test]
async fn a_batch_loses_what_has_no_server_left() {
    let (mut servers, addrs) = servers(2);
    let failover = Failover {
        min_up: NonZeroUsize::new(2).unwrap(),
        ..after_one(Duration::from_secs(30))
    };
    let c = alike(&addrs[..]).failover(failover);
    let c = c.connect().await.unwrap();
    let keys = many();
    for (i, k) in keys.iter().enumerate() {
        c.set(k, i as u32).await.unwrap();
    }
    let is_lost: Vec<_> = keys.iter().map(|k| c.owner(k) == addrs[1]).collect();
    assert!(is_lost.contains(&true));
    let gone = servers.remove(1).stop().await;
    let _another = serve_at(gone, "b");
    read(&c, &keys, &is_lost, |e| matches!(e, Error::Identity(_))).await;

    // Now there is nobody for any of them.
    let mut b = Batch::new();
    for k in &keys {
        b.get::<u32>(k);
    }
    let err = c.batch(b).await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err}");
}

#[tokio::test]
async fn an_empty_batch_asks_nobody() {
    let (servers, addrs) = servers(2);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    for s in servers {
        s.stop().await;
    }
    let out = c.batch(Batch::new()).await.unwrap();
    assert_eq!(out.len(), 0);
    assert!(out.is_empty());
}

#[tokio::test]
async fn one_server_is_a_cluster_too() {
    let (_servers, addrs) = servers(1);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    c.set("k", 1u8).await.unwrap();
    assert_eq!(c.get::<u8>("k").await.unwrap(), Some(1));
    assert_eq!(c.owner("k"), addrs[0]);
    assert!(c.del("k").await.unwrap());
    c.set("k", 2u8).await.unwrap();
    assert_eq!(c.getdel::<u8>("k").await.unwrap(), Some(2));
    let mut b = Batch::new();
    let slot = b.get::<u8>("k");
    assert_eq!(c.batch(b).await.unwrap().get(slot).unwrap(), None);
    c.ping().await.unwrap();
}

#[tokio::test]
async fn a_server_that_is_down_at_connect_starts_out_of_the_ring() {
    let (mut servers, addrs) = servers(3);
    let gone = servers.remove(0).stop().await;
    let c = cluster(&addrs, Duration::from_millis(300)).await;
    assert_eq!(c.live_addrs(), addrs[1..], "nothing is sent to it first");
    let key = format!("key:{}", 1);
    c.set(&key, 1u8).await.unwrap();
    assert_eq!(c.get::<u8>(&key).await.unwrap(), Some(1));
    // Ping is how a caller finds out for itself; it fails while one server
    // is down, and the error names the reason.
    let err = c.ping().await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
    assert_ne!(c.owner(&key), gone);
}

#[tokio::test]
async fn a_cluster_with_nothing_up_does_not_connect() {
    let (servers, addrs) = servers(2);
    for s in servers {
        s.stop().await;
    }
    let err = Cluster::connect(&addrs, "t").await.unwrap_err();
    assert!(matches!(err, Error::Io(_) | Error::Closed), "{err}");
}

#[tokio::test]
async fn a_token_every_server_refuses_fails_the_cluster() {
    let (_servers, addrs) = servers(2);
    let err = Cluster::connect(&addrs, "wrong").await.unwrap_err();
    assert!(refused(&err, Status::Unauthorized), "{err}");
}

/// It is as if that one were down: the others have its keys until it takes the
/// token.
#[tokio::test]
async fn a_client_starts_without_a_server_that_refuses_its_token() {
    let (_servers, mut addrs) = servers(2);
    let picky = Served::bind_with(any(), "a", taking("other"));
    addrs.insert(0, picky.addr());
    let start = Instant::now();
    let c = cluster(&addrs, Duration::from_millis(50)).await;
    // Which is what it would wait for one that says nothing.
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(c.live_addrs(), addrs[1..]);
    for i in 0..60 {
        let key = format!("key:{i}");
        c.set(&key, i).await.unwrap();
        assert_eq!(c.get(&key).await.unwrap(), Some(i));
    }
    let addr = picky.stop().await;
    let _right = serve_at(addr, "a");
    until(|| c.live().len() == 3).await;
    assert_eq!(c.live_addrs(), addrs);
    c.set(key_on(&c, addr), 1).await.unwrap();
}

/// A client with the other token goes on using that server, and nothing would tell
/// it what was changed at the others.
#[tokio::test]
async fn a_server_that_refuses_the_token_is_an_error_without_a_log() {
    let without = |token: &str| Served::bind_with(any(), "a", Options::new(token));
    let picky = Served::bind_with(any(), "a", taking("other"));
    // Not even if only one has none.
    for good in [[without("t"), without("t")], [serve(), without("t")]] {
        let addrs = [good[0].addr(), picky.addr(), good[1].addr()];
        let err = Cluster::connect(addrs, "t").await.unwrap_err();
        assert!(refused(&err, Status::Unauthorized), "{err}");
    }
}

/// Where too few are left, that they refuse the token is the error, and not that
/// others are down. And without a policy there is no doing without a server.
#[tokio::test]
async fn a_refused_token_is_the_error_if_too_few_servers_are_left() {
    let (good, down) = (serve(), serve().stop().await);
    let picky = Served::bind_with(any(), "a", taking("other"));
    let err = Cluster::connect([down, picky.addr()], "t")
        .await
        .unwrap_err();
    assert!(refused(&err, Status::Unauthorized), "{err}");
    let both = [good.addr(), picky.addr()];
    let two = Failover {
        min_up: 2.try_into().unwrap(),
        ..Failover::default()
    };
    for policy in [Some(two), None] {
        let c = alike(both).failover(policy).connect().await;
        let err = c.map(drop).unwrap_err();
        assert!(refused(&err, Status::Unauthorized), "{policy:?}: {err}");
    }
}

#[tokio::test]
async fn ping_reaches_every_server() {
    let (servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    c.ping().await.unwrap();
    let open: usize = servers.iter().map(|s| s.server.open_connections()).sum();
    assert_eq!(open, 3, "one connection per server");
}

#[tokio::test]
async fn calls_from_many_tasks_share_the_connections() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let mut tasks = Vec::new();
    for t in 0..16u32 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..50u32 {
                let key = format!("t{t}:{i}");
                c.set(&key, i).await.unwrap();
                assert_eq!(c.get::<u32>(&key).await.unwrap(), Some(i));
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

/// `connect` has the default policy: two lost connections in a row, but nothing
/// listens where one is refused.
#[tokio::test]
async fn the_default_policy_takes_two_failures_or_one_refusal() {
    let (mut servers, addrs) = servers(2);
    let hangs_up = scripted(|mut socket| async move {
        while let Some((op, _)) = read_request(&mut socket).await {
            if op == oxicache_wire::Op::Incr as u8 || answer(&mut socket, op).await.is_err() {
                return;
            }
        }
    })
    .await;
    let all = [addrs[0], addrs[1], hangs_up];
    let c = Cluster::connect(all, "t").await.unwrap();
    let key = key_on(&c, hangs_up);
    c.incr(&key, 1).await.unwrap_err();
    assert_eq!(c.live_addrs(), all, "one failure is not enough");
    assert_eq!(c.owner(&key), hangs_up);
    c.incr(&key, 1).await.unwrap_err();
    assert_eq!(c.live_addrs(), addrs, "the second drops it");
    assert_ne!(c.owner(&key), hangs_up);

    let dying = servers.remove(0);
    let key = key_on(&c, dying.addr());
    let gone = dying.stop().await;
    c.get::<u8>(&key).await.unwrap_err();
    assert_eq!(c.live_addrs(), addrs[1..]);
    assert_ne!(c.owner(&key), gone);
}

#[tokio::test]
async fn a_ping_finds_a_dropped_server_before_its_retry_is_due() {
    let (mut servers, addrs) = servers(3);
    // A retry window far longer than the test: only the ping can end it.
    let c = cluster(&addrs, Duration::from_secs(300)).await;
    let dying = servers.remove(0);
    let key = key_on(&c, dying.addr());
    let gone = dying.stop().await;
    c.get::<u8>(&key).await.unwrap_err();
    assert_eq!(c.live_addrs(), addrs[1..]);

    let back = serve_at(gone, "a");
    assert_eq!(back.addr(), gone);
    // Still out: the next ping is due in 300 s and nothing has asked.
    assert_ne!(c.owner(&key), gone);
    c.ping().await.unwrap();
    assert_eq!(c.live_addrs(), addrs, "the answer to the ping put it back");
    assert_eq!(c.owner(&key), gone);
}

#[tokio::test]
async fn the_servers_a_batch_did_reach_keep_their_share() {
    let (mut servers, addrs) = servers(2);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let dying = servers.remove(0);
    let gone = dying.stop().await;
    let keys: Vec<String> = (0..60).map(|i| format!("item:{i}")).collect();
    assert!(keys.iter().any(|k| c.owner(k) == gone));

    // Whose share is whose has to be read before the batch: the failure
    // drops the server that is down, and its keys move to the other one.
    let mine: Vec<(usize, String)> = keys
        .iter()
        .enumerate()
        .filter(|(_, k)| c.owner(k) == addrs[1])
        .map(|(i, k)| (i, k.clone()))
        .collect();
    assert!(!mine.is_empty());
    let mut b = Batch::new();
    let sets = keys.iter().zip(0u32..).map(|(k, i)| b.set(k, i).unwrap());
    let sets: Vec<_> = sets.collect();
    let out = c.batch(b).await.unwrap();
    // The slots say which were made.
    let made = (0..keys.len()).filter(|&i| out.get(sets[i]).is_ok());
    assert!(made.eq(mine.iter().map(|(i, _)| *i)));
    // The server that was up wrote its share of the batch: a failure
    // somewhere else does not cut its request short.
    let live = direct(addrs[1]).await;
    for (i, k) in mine {
        assert_eq!(live.get::<u32>(&k).await.unwrap(), Some(i as u32), "{k}");
    }
}

#[tokio::test]
async fn a_server_that_answers_a_batch_short_is_an_error() {
    let real = serve();
    let miscounting = miscounting_server().await;
    let addrs = vec![real.addr(), miscounting];
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = (0..60).map(|i| format!("item:{i}")).collect();
    assert!(keys.iter().any(|k| c.owner(k) == miscounting));
    assert!(keys.iter().any(|k| c.owner(k) == real.addr()));

    let mut b = Batch::new();
    for k in &keys {
        b.get::<u8>(k);
    }
    // The answers cannot be matched to the items, so nothing is answered.
    let err = c.batch(b).await.unwrap_err();
    assert!(matches!(err, Error::Count { .. }), "{err}");
}

#[tokio::test]
async fn tls_spreads_keys_over_the_servers_too() {
    let servers: Vec<Served> = (0..3)
        .map(|_| Served::bind_with(any(), "a", tls_opts()))
        .collect();
    let addrs: Vec<SocketAddr> = servers.iter().map(Served::addr).collect();
    let c = secure(&addrs, trusting("127.0.0.1"))
        .connect()
        .await
        .unwrap();
    let keys: Vec<String> = (0..60).map(|i| format!("tls:{i}")).collect();
    let owners: BTreeSet<_> = keys.iter().map(|k| c.owner(k)).collect();
    assert_eq!(owners.len(), 3, "the keys must span the cluster");
    let mut b = Batch::new();
    let slots: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| b.set(k, i as u32).unwrap())
        .collect();
    let out = c.batch(b).await.unwrap();
    for s in slots {
        out.get(s).unwrap();
    }
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(c.get::<u32>(k).await.unwrap(), Some(i as u32), "{k}");
    }
    // The certificate is for 127.0.0.1; another name is refused, and one
    // refused server is no cluster.
    let err = secure(&addrs, trusting("example.com"))
        .connect()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err}");
}

/// Every server is connected to its own way: here one over TLS, by a host
/// name its certificate is checked against, and one plain with a token of
/// its own.
#[tokio::test]
async fn servers_differ_in_tls_and_token() {
    let tls = Served::bind_as(any(), "tls", "a", tls_opts());
    let plain = Options::new(b"other".to_vec());
    let plain = Served::bind_as(any(), "plain", "a", plain);
    let servers = [
        format!("localhost:{}", tls.addr().port()),
        plain.addr().to_string(),
    ];
    let ca = Tls::trusting(std::path::Path::new(CA_PEM)).unwrap();
    let c = Cluster::builder(servers, move |host, _| match host {
        "localhost" => Tcp::new("t").tls(ca.clone()),
        _ => Tcp::new("other"),
    })
    .connect()
    .await
    .unwrap();
    assert_eq!(c.live(), ["tls", "plain"]);
    let keys: Vec<String> = (0..60).map(|i| format!("mixed:{i}")).collect();
    for name in ["tls", "plain"] {
        assert!(keys.iter().any(|k| c.node_for(k) == name), "{name}");
    }
    for (i, k) in keys.iter().enumerate() {
        c.set(k, i as u32).await.unwrap();
        assert_eq!(c.get::<u32>(k).await.unwrap(), Some(i as u32), "{k}");
    }
}

/// A server that authenticates, answers a PING, and then answers every
/// batch with one reply too few. The task lives until the test ends.
async fn miscounting_server() -> SocketAddr {
    use tokio::io::AsyncWriteExt;
    scripted(|mut socket| async move {
        let who = who(socket.local_addr().unwrap());
        while let Some((op, body)) = read_request(&mut socket).await {
            let reply = match oxicache_wire::Op::from_u8(op) {
                Some(oxicache_wire::Op::Batch) => short_replies(&body),
                Some(oxicache_wire::Op::Auth) => who.clone(),
                // PING and anything else: a plain ok.
                _ => frame(Status::Ok, b""),
            };
            if socket.write_all(&reply).await.is_err() {
                return;
            }
        }
    })
    .await
}

/// A BATCH response for `body` with its last reply missing.
fn short_replies(body: &[u8]) -> Vec<u8> {
    let count = u32::from_le_bytes(body[..4].try_into().unwrap()).saturating_sub(1);
    let mut replies = count.to_le_bytes().to_vec();
    for _ in 0..count {
        replies.extend_from_slice(&oxicache_wire::encode_header(Status::NotFound as u8, 0));
    }
    frame(Status::Ok, &replies)
}

/// SETEX items are routed by their key like SETs, alone and in a batch.
#[tokio::test]
async fn set_ex_goes_to_the_key_owner() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    // Long enough for the checks below to finish first under a sanitizer's
    // slowdown, which a 200 ms TTL was not.
    let ttl = Duration::from_secs(2);
    let keys: Vec<String> = (0..60).map(|i| format!("ttl:{i}")).collect();
    let written = tokio::time::Instant::now();
    let mut b = Batch::new();
    for (i, k) in keys.iter().enumerate() {
        b.set_ex(k, i as u32, ttl).unwrap();
    }
    c.batch(b).await.unwrap();
    c.set("single", 1u8).ex(ttl).await.unwrap();
    for (i, k) in keys.iter().enumerate() {
        let owner = direct(c.owner(k)).await;
        assert_eq!(owner.get::<u32>(k).await.unwrap(), Some(i as u32), "{k}");
    }
    assert_eq!(c.get::<u8>("single").await.unwrap(), Some(1));
    tokio::time::sleep_until(written + ttl + Duration::from_millis(300)).await;
    for k in keys.iter().chain([&"single".to_string()]) {
        assert_eq!(c.get::<u32>(k).await.unwrap(), None, "{k} expired");
    }
}

/// SETXF items are routed by their key too, alone and in a batch.
#[tokio::test]
async fn set_ex_early_goes_to_the_key_owner() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let (ttl, early) = (Duration::from_secs(3600), Duration::from_millis(10));
    let keys: Vec<String> = (0..60).map(|i| format!("xf:{i}")).collect();
    let mut b = Batch::new();
    for (i, k) in keys.iter().enumerate() {
        b.set_ex_early(k, i as u32, ttl, early).unwrap();
    }
    c.batch(b).await.unwrap();
    c.set("single", 1u8).ex(ttl).early(early).await.unwrap();
    for (i, k) in keys.iter().enumerate() {
        let owner = direct(c.owner(k)).await;
        assert_eq!(owner.get::<u32>(k).await.unwrap(), Some(i as u32), "{k}");
    }
    assert_eq!(c.get::<u8>("single").await.unwrap(), Some(1));
}

/// A server that accepts connections but never answers fails its calls, and
/// is dropped like one that refuses them: a machine that lost its power does
/// not hang up. A cluster that connects goes on without it.
#[tokio::test]
async fn a_silent_server_is_dropped() {
    let (mut servers, addrs) = servers(2);
    let silent_addr = servers.remove(1).stop().await;
    // Accepting and holding connections without a word.
    let silent = tokio::net::TcpListener::bind(silent_addr).await.unwrap();
    let _held = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            held.push(silent.accept().await.unwrap().0);
        }
    });
    let start = std::time::Instant::now();
    let without = Cluster::connect(&addrs, "t").await.unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1), "it had its time");
    assert_eq!(without.live_addrs(), [servers[0].addr()]);
}

/// A connection that falls silent is lost, and with it the calls that wait on
/// it: a write fails, as it may have been applied, and a read goes on to where
/// the key is next. Waiting for longer than that is no failure while the
/// server says something, or when nobody waits.
#[tokio::test]
async fn a_connection_that_falls_silent_is_lost() {
    use tokio::io::AsyncWriteExt;
    let silence = Duration::from_millis(200);
    let (listener, addr) = listen().await;
    tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        // A GET is answered a byte at a time, slower than the limit.
        loop {
            let (op, _) = read_request(&mut first).await.unwrap();
            if op == oxicache_wire::Op::Get as u8 {
                break;
            }
            answer(&mut first, op).await.unwrap();
        }
        for byte in oxicache_wire::encode_header(Status::NotFound as u8, 0) {
            tokio::time::sleep(silence / 2).await;
            first.write_all(&[byte]).await.unwrap();
        }
        // Everything after that is read, and that is all.
        while read_request(&mut first).await.is_some() {}
        // The next connection is not even greeted.
        let _second = listener.accept().await.unwrap();
        std::future::pending::<()>().await
    });
    let c = Cluster::builder([addr], move |_, _| Tcp::new("t").silence(silence))
        .failover(None)
        .connect()
        .await
        .unwrap();
    assert_eq!(c.get::<u8>("k").await.unwrap(), None, "slow, not silent");
    tokio::time::sleep(silence * 3).await;
    assert_eq!(c.reconnects(), 0, "nobody waited");

    let start = std::time::Instant::now();
    let (set, get) = tokio::join!(c.set("k", 1u8), c.get::<u8>("k"));
    assert!(matches!(set, Err(Error::Closed)), "{set:?}");
    // Not sent again: it would be waited for as long once more.
    assert!(matches!(get, Err(Error::Closed)), "{get:?}");
    assert!(start.elapsed() >= silence);
    let Err(Error::Io(e)) = c.get::<u8>("k").await else {
        panic!("the next connection is as silent")
    };
    assert_eq!(e.kind(), std::io::ErrorKind::TimedOut, "{e}");
    let took = start.elapsed();
    assert!(took >= silence * 2 && took < silence * 8, "{took:?}");
}

/// What was written to such a connection is not delivered once the network, or
/// the server, is back: the caller has gone on to write something else.
#[tokio::test]
async fn a_write_that_failed_does_not_arrive_later() {
    use tokio::io::AsyncReadExt;
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    // Most of what is sent waits at the client.
    socket.set_recv_buffer_size(4096).unwrap();
    socket.bind(any()).unwrap();
    let listener = socket.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let stuck = tokio::spawn(async move {
        let (mut stuck, _) = listener.accept().await.unwrap();
        // AUTH and the ping of the connect.
        for _ in 0..2 {
            let (op, _) = read_request(&mut stuck).await.unwrap();
            answer(&mut stuck, op).await.unwrap();
        }
        stuck
    });
    let silence = Duration::from_millis(200);
    let c = Cluster::builder([addr], move |_, _| Tcp::new("t").silence(silence))
        .connect()
        .await
        .unwrap();
    let mut stuck = stuck.await.unwrap();
    let before = "x".repeat(200_000);
    let (first, second) = tokio::join!(c.set("k", &before), c.set("late", 1u8));
    assert!(matches!(first, Err(Error::Closed)), "{first:?}");
    assert!(matches!(second, Err(Error::Closed)), "{second:?}");
    // The writer lets go of the socket when it is told.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut arrived = Vec::new();
    let _ = stuck.read_to_end(&mut arrived).await;
    assert!(!arrived.windows(4).any(|w| w == b"late"), "it was applied");
}

/// Over TLS too, where the socket is out of reach: the server is told that the
/// connection was reset, not that it has ended.
#[tokio::test]
async fn a_silent_connection_over_tls_is_reset() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let server = Served::bind_with(any(), "a", tls_opts());
    let (relay, addr) = listen().await;
    let muted = Arc::new(AtomicBool::new(false));
    let mute = muted.clone();
    let end = tokio::spawn(async move {
        let (mut client, _) = relay.accept().await.unwrap();
        let mut up = tokio::net::TcpStream::connect(server.addr()).await.unwrap();
        let (mut asked, mut answered) = ([0u8; 4096], [0u8; 4096]);
        loop {
            tokio::select! {
                n = client.read(&mut asked) => match n {
                    Ok(0) => return None,
                    Ok(n) if !mute.load(Relaxed) => up.write_all(&asked[..n]).await.unwrap(),
                    Ok(_) => {}
                    Err(e) => return Some(e.kind()),
                },
                n = up.read(&mut answered) => {
                    client.write_all(&answered[..n.unwrap()]).await.unwrap();
                }
            }
        }
    });
    let tls = trusting("127.0.0.1");
    let c = Cluster::builder([addr], move |_, _| {
        Tcp::new("t")
            .tls(tls.clone())
            .silence(Duration::from_millis(200))
    })
    .connect()
    .await
    .unwrap();
    c.set("k", 1u8).await.unwrap();
    muted.store(true, Relaxed);
    assert!(c.set("k", 2u8).await.is_err());
    let end = tokio::time::timeout(Duration::from_secs(5), end).await;
    let end = end.expect("the socket is closed").unwrap();
    assert_eq!(end, Some(std::io::ErrorKind::ConnectionReset));
}

/// A large request has the time to get to the server.
#[tokio::test]
async fn a_large_request_is_given_longer() {
    let silence = Duration::from_millis(100);
    let (listener, addr) = listen().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        while let Some((op, _)) = read_request(&mut socket).await {
            if op == oxicache_wire::Op::Set as u8 {
                tokio::time::sleep(silence * 5).await;
            }
            answer(&mut socket, op).await.unwrap();
        }
    });
    let c = Cluster::builder([addr], move |_, _| Tcp::new("t").silence(silence))
        .connect()
        .await
        .unwrap();
    c.set("k", "v".repeat(256 << 10)).await.unwrap();
    assert!(c.set("k", "v").await.is_err(), "a small one is not");
}

#[test]
#[should_panic(expected = "zero time")]
fn no_silence_at_all_is_refused() {
    let _ = Tcp::new("t").silence(Duration::ZERO);
}

/// Answer as an empty server would that is called by its address: a miss to a
/// GET, `Ok` to anything else.
async fn answer(socket: &mut tokio::net::TcpStream, op: u8) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let status = match op == oxicache_wire::Op::Get as u8 {
        true => Status::NotFound,
        false => Status::Ok,
    };
    if op == oxicache_wire::Op::Auth as u8 {
        let who = who(socket.local_addr()?);
        return socket.write_all(&who).await;
    }
    let header = oxicache_wire::encode_header(status as u8, 0);
    socket.write_all(&header).await
}

/// Calls given less time than a reconnect takes still get one: the attempt
/// outlives the call that started it, and the calls meanwhile share it
/// instead of each opening a connection of its own.
#[tokio::test]
async fn a_reconnect_outlives_the_call_that_started_it() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    let addr = scripted(move |mut socket| {
        let first = count.fetch_add(1, SeqCst) == 0;
        async move {
            while let Some((op, _)) = read_request(&mut socket).await {
                if op == oxicache_wire::Op::Auth as u8 && !first {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                // The first connection is lost at its first GET.
                if op == oxicache_wire::Op::Get as u8 && first {
                    return;
                }
                if answer(&mut socket, op).await.is_err() {
                    return;
                }
            }
        }
    })
    .await;
    let c = direct(addr).await;
    let mut cut_short = 0;
    let answered = loop {
        let get = c.get::<u8>("k");
        match tokio::time::timeout(Duration::from_millis(50), get).await {
            Ok(got) => break got,
            Err(_) => cut_short += 1,
        }
        assert!(cut_short < 100, "never reconnected");
    };
    assert_eq!(answered.unwrap(), None);
    assert!(cut_short > 0, "the reconnect took less than a call has");
    assert_eq!(accepted.load(SeqCst), 2, "one reconnect");
}

/// A host that drops what is sent to it (here a listener whose backlog is
/// full) is a failed connect after 5 s, and leaves the ring though every
/// call that waited for it had given up by then.
#[tokio::test]
async fn an_unreachable_host_is_dropped_by_calls_that_time_out() {
    let (mut servers, addrs) = servers(2);
    let c = cluster(&addrs, Duration::from_secs(300)).await;
    let gone = servers.remove(1).stop().await;
    let key = key_on(&c, gone);
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(gone).unwrap();
    let _listener = socket.listen(1).unwrap();
    let mut backlog = Vec::new();
    let wait = Duration::from_millis(300);
    while let Ok(Ok(s)) = tokio::time::timeout(wait, tokio::net::TcpStream::connect(gone)).await {
        backlog.push(s);
    }
    assert_eq!(c.live_addrs(), addrs, "nobody has asked it yet");

    let start = std::time::Instant::now();
    while tokio::time::timeout(wait, c.get::<u8>(&key)).await.is_err() {
        assert!(start.elapsed() < Duration::from_secs(20), "never dropped");
    }
    assert!(start.elapsed() > Duration::from_secs(4), "dropped too soon");
}

/// A connection given up on while a request is being written to it (the
/// server reads no more, and what it answered is no answer) does not take
/// the calls queued behind that request with it.
#[tokio::test]
async fn a_blocked_write_ends_with_its_connection() {
    use tokio::io::AsyncWriteExt;
    let (listener, addr) = listen().await;
    let (queued, go) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let (mut stuck, _) = listener.accept().await.unwrap();
        // AUTH and the ping of the connect.
        for _ in 0..2 {
            let (op, _) = read_request(&mut stuck).await.unwrap();
            answer(&mut stuck, op).await.unwrap();
        }
        go.await.unwrap();
        let oversized = oxicache_wire::encode_header(Status::Ok as u8, 80 << 20);
        stuck.write_all(&oversized).await.unwrap();
        let (mut next, _) = listener.accept().await.unwrap();
        while let Some((op, _)) = read_request(&mut next).await {
            answer(&mut next, op).await.unwrap();
        }
    });
    let c = direct(addr).await;
    let set = c.set("big", "x".repeat(40 << 20));
    let get = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        c.get::<u8>("k").await
    };
    let release = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        queued.send(()).unwrap();
    };
    let all = async { tokio::join!(set, get, release) };
    let (set, get, ()) = tokio::time::timeout(Duration::from_secs(10), all)
        .await
        .expect("a call queued behind the blocked write hangs");
    assert!(set.is_err());
    assert_eq!(get.unwrap(), None, "never sent, so sent again");
}

/// A server that answers AUTH and PING but closes each connection once it
/// has read two SETs, unanswered: the loss of one connection with two
/// writes on it. The task lives until the test ends.
async fn closes_after_two_sets() -> SocketAddr {
    scripted(|mut socket| async move {
        let mut sets = 0;
        while let Some((op, _)) = read_request(&mut socket).await {
            if op == oxicache_wire::Op::Set as u8 {
                sets += 1;
                if sets == 2 {
                    return;
                }
            } else if answer(&mut socket, op).await.is_err() {
                return;
            }
        }
    })
    .await
}

/// Two writes failed by one lost connection are one failure, not the two
/// the default policy drops a server after; a second lost connection is
/// the second failure in a row.
#[tokio::test]
async fn one_lost_connection_is_one_failure() {
    let real = serve();
    let flaky = closes_after_two_sets().await;
    let addrs = vec![flaky, real.addr()];
    let c = Cluster::connect(&addrs, "t").await.unwrap();
    let keys: Vec<String> = (0..10_000)
        .map(|i| format!("key:{i}"))
        .filter(|k| c.owner(k) == flaky)
        .take(2)
        .collect();
    let (a, b) = (&keys[0], &keys[1]);
    let (x, y) = tokio::join!(c.set(a, 1u8), c.set(b, 2u8));
    assert!(matches!((x, y), (Err(Error::Closed), Err(Error::Closed))));
    assert_eq!(c.live_addrs(), addrs, "one lost connection is one failure");
    let (x, y) = tokio::join!(c.set(a, 1u8), c.set(b, 2u8));
    assert!(matches!((x, y), (Err(Error::Closed), Err(Error::Closed))));
    assert_eq!(
        c.live_addrs(),
        addrs[1..],
        "the second lost connection drops it"
    );
}

#[tokio::test]
#[should_panic(expected = "a zero keepalive would ping non-stop")]
async fn a_cluster_refuses_a_zero_keepalive() {
    let _ = Tcp::new("t").keepalive(Duration::ZERO);
}

#[tokio::test]
async fn leases_go_to_the_key_owner() {
    use oxicache_client::Lease;
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(60)).await;
    for i in 0..20 {
        let key = format!("k{i}");
        let Lease::Won(t) = c
            .get::<u32>(&key)
            .lease(Duration::from_secs(10))
            .await
            .unwrap()
        else {
            panic!()
        };
        assert!(c.set(&key, i).lease(t).await.unwrap());
        assert_eq!(
            c.get::<u32>(&key)
                .lease(Duration::from_secs(1))
                .await
                .unwrap(),
            Lease::Hit(i)
        );
    }
}

/// A host name is looked up when connecting; the server goes by its name.
#[tokio::test]
async fn a_server_at_a_host_name_is_looked_up() {
    let (servers, addrs) = servers(2);
    let list = [
        format!("LocalHost:{}", addrs[0].port()),
        addrs[1].to_string(),
    ];
    let c = Cluster::connect(list, "t").await.unwrap();
    assert_eq!(c.live(), [&*servers[0].name, &*servers[1].name]);
    let key = key_on(&c, addrs[0]);
    c.set(&key, 7u8).await.unwrap();
    assert_eq!(c.get::<u8>(&key).await.unwrap(), Some(7));
    let direct = direct(addrs[0]).await;
    assert_eq!(direct.get::<u8>(&key).await.unwrap(), Some(7));
}

/// ADD items are routed by their key, alone and in a batch.
#[tokio::test]
async fn add_goes_to_the_key_owner() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = (0..60).map(|i| format!("add:{i}")).collect();
    let mut b = Batch::new();
    let slots: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| b.add(k, i as u32).unwrap())
        .collect();
    let out = c.batch(b).await.unwrap();
    assert!(slots.iter().all(|s| out.get(*s).unwrap()));
    for (i, k) in keys.iter().enumerate() {
        let owner = direct(c.owner(k)).await;
        assert_eq!(owner.get::<u32>(k).await.unwrap(), Some(i as u32), "{k}");
        assert!(!c.set(k, 0u32).if_absent().await.unwrap(), "{k}");
    }
    assert!(
        c.set("single", 1u8)
            .ex(Duration::from_secs(60))
            .if_absent()
            .await
            .unwrap()
    );
    assert!(!c.set("single", 2u8).if_absent().await.unwrap());
}

/// EXPIRE, PERSIST and TTL go to the key's owner, alone and in a batch.
#[tokio::test]
async fn ttl_ops_go_to_the_key_owner() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let hour = Duration::from_secs(3600);
    let keys: Vec<String> = (0..60).map(|i| format!("ttl:{i}")).collect();
    for k in &keys {
        c.set(k, 1u8).await.unwrap();
    }
    let mut b = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| b.expire(k, hour)).collect();
    let out = c.batch(b).await.unwrap();
    assert!(slots.iter().all(|s| out.get(*s).unwrap()));
    for k in &keys {
        let owner = direct(c.owner(k)).await;
        assert!(
            matches!(owner.ttl(k).await.unwrap(), Some(Expiry::In(_))),
            "{k}"
        );
        assert!(c.persist(k).await.unwrap(), "{k}");
        assert_eq!(owner.ttl(k).await.unwrap(), Some(Expiry::Never), "{k}");
        assert!(c.expire(k, hour).await.unwrap(), "{k}");
        assert!(
            matches!(c.ttl(k).await.unwrap(), Some(Expiry::In(_))),
            "{k}"
        );
    }
}

/// INCR and DECR go to the key's owner, alone and in a batch.
#[tokio::test]
async fn incr_and_decr_go_to_the_key_owner() {
    let (_servers, addrs) = servers(3);
    let c = cluster(&addrs, Duration::from_secs(30)).await;
    let keys: Vec<String> = (0..60).map(|i| format!("n:{i}")).collect();
    let mut b = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| b.incr(k, 1)).collect();
    let out = c.batch(b).await.unwrap();
    assert!(slots.iter().all(|s| out.get(*s).unwrap() == 1));
    for k in &keys {
        assert_eq!(c.incr(k, 1).await.unwrap(), 2, "{k}");
        let owner = direct(c.owner(k)).await;
        assert_eq!(owner.get::<i64>(k).await.unwrap(), Some(2), "{k}");
        assert_eq!(c.decr(k, 1).await.unwrap(), 1, "{k}");
        assert_eq!(owner.get::<i64>(k).await.unwrap(), Some(1), "{k}");
    }
}

/// A call may be polled once and then left alone, as by a `select!` that goes
/// on to something else, without holding up those made after it.
#[tokio::test]
async fn a_call_left_unpolled_holds_up_no_other() {
    use std::future::IntoFuture;
    let s = serve();
    let c = Cluster::connect([s.addr()], "t").await.unwrap();
    let addr = s.stop().await;
    // For the client to have seen it go.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _s = serve_at(addr, "a");
    let mut left = std::pin::pin!(c.set("k", 1).into_future());
    tokio::select! {
        biased;
        _ = &mut left => panic!("it takes a reconnect"),
        () = std::future::ready(()) => {}
    }
    let next = tokio::time::timeout(Duration::from_secs(10), c.get::<i32>("k"));
    // And it was sent, before the one after it.
    assert_eq!(next.await.expect("held up").unwrap(), Some(1));
    left.await.unwrap();
}

/// A server may be at a Unix socket's path, next to others over TCP; it is
/// connected to again like them, and never without the TLS asked for.
#[tokio::test]
async fn a_server_at_a_unix_socket() {
    let path = std::env::temp_dir().join(format!("oxicache-cluster-{}", std::process::id()));
    let start = || {
        Server::bind_unix(&path, cache(1, 1), opts().identity("near", "a"))
            .unwrap()
            .start()
    };
    let near = start();
    let far = serve();
    let at = path.to_str().unwrap().to_owned();
    let servers = [at.clone(), far.addr().to_string()];
    let c = Cluster::connect(servers, "t").await.unwrap();
    let keys: Vec<String> = (0..64).map(|i| format!("k{i}")).collect();
    for k in &keys {
        c.set(k, k).await.unwrap();
    }
    for k in &keys {
        assert_eq!(c.get::<String>(k).await.unwrap().as_ref(), Some(k));
    }
    assert!(near.open_connections() == 1 && far.server.open_connections() == 1);

    tokio::task::spawn_blocking(move || drop(near))
        .await
        .unwrap();
    let near = start();
    let one = Cluster::connect([&at], "t").await.unwrap();
    one.set("k", "v").await.unwrap();
    let end = std::time::Instant::now() + Duration::from_secs(5);
    while near.open_connections() < 2 {
        assert!(std::time::Instant::now() < end, "not connected again");
        for k in &keys {
            let _ = c.set(k, k).await;
        }
    }

    // Nor does it connect to only the other one.
    let tls = Tls::trusting(CA_PEM.as_ref()).unwrap();
    let servers = [at, far.addr().to_string()];
    let secure = Cluster::builder(servers, move |host, _| {
        let tcp = Tcp::new("t");
        if host.starts_with('/') {
            tcp.tls(tls.clone())
        } else {
            tcp
        }
    });
    let Err(err) = secure.connect().await else {
        panic!("no TLS there")
    };
    assert!(err.to_string().contains("without TLS"), "{err}");
}

/// A server that stops takes its socket's file with it, which is as good as a
/// refused connection: it is dropped at once.
#[tokio::test]
async fn a_unix_socket_that_is_gone_is_a_refusal() {
    let path = std::env::temp_dir().join(format!("oxicache-gone-{}", std::process::id()));
    let near = Server::bind_unix(&path, cache(1, 1), opts().identity("near", "a"))
        .unwrap()
        .start();
    let far = serve();
    let servers = [path.to_str().unwrap().to_owned(), far.addr().to_string()];
    let c = Cluster::builder(servers, |_, _| Tcp::new("t"))
        .failover(Failover {
            failures: 100.try_into().unwrap(),
            retry: Duration::from_secs(60),
            ..Failover::default()
        })
        .connect()
        .await
        .unwrap();
    let k = find_key(|k| c.node_for(k) == "near");
    tokio::task::spawn_blocking(move || drop(near))
        .await
        .unwrap();
    let _ = c.get::<String>(&k).await;
    assert_eq!(c.node_for(&k), far.name);
}
