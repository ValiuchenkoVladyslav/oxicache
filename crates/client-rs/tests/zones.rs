//! A cluster of several zones over real servers: where every request goes,
//! what a client sees while a server or a zone is down, and which servers are
//! refused.

mod common;

use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use oxicache_client::{
    Batch, Bucket, Cluster, Confirm, Error, Expiry, Failover, Lease, LeaseToken, Tokens,
};
use oxicache_server::Server;
use oxicache_wire::{Op, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use common::{
    Served, after_one, alike, any, cache, direct, each, find_key, frame, listen, opts,
    read_request, scripted, serve_as, serve_at, slow, until, who_is,
};

const HOUR: Duration = Duration::from_secs(3600);

fn serve(zone: &str) -> Served {
    serve_at(any(), zone)
}

/// A client in `zone` that drops a server after one failure and tries it
/// again after `retry`.
async fn client(addrs: &[SocketAddr], zone: &str, retry: Duration) -> Cluster {
    alike(addrs)
        .zone(zone)
        .failover(after_one(retry))
        .connect()
        .await
        .unwrap()
}

/// What each server holds under `key`, asked directly.
async fn held(addrs: &[SocketAddr], key: &str) -> Vec<Option<i64>> {
    let mut held = Vec::new();
    for &addr in addrs {
        held.push(direct(addr).await.get(key).await.unwrap());
    }
    held
}

async fn put(addr: SocketAddr, key: &str, value: i64) {
    direct(addr).await.set(key, value).await.unwrap();
}

async fn win(c: &Cluster, key: &str) -> LeaseToken {
    match c.get::<i64>(key).lease(HOUR).await.unwrap() {
        Lease::Won(token) => token,
        other => panic!("{key}: {other:?}"),
    }
}

#[tokio::test]
async fn every_zone_has_a_copy_that_its_servers_split() {
    let (servers, addrs) = each(&["a", "b", "a", "b"]);
    let c = client(&addrs, "b", HOUR).await;
    assert_eq!(c.zones(), ["a", "b"]);
    let mut shares = BTreeMap::new();
    for i in 0..60 {
        let key = format!("key:{i}");
        c.set(&key, i).await.unwrap();
        c.flush().await;
        let owners = ["a", "b"].map(|zone| c.node_in(zone, &key).unwrap());
        assert_eq!(c.node_for(&key), owners[1]);
        for (server, held) in servers.iter().zip(held(&addrs, &key).await) {
            let owns = owners.contains(&server.name);
            assert_eq!(held, owns.then_some(i), "{key} on {}", server.name);
            *shares.entry(server.name.clone()).or_insert(0) += u32::from(owns);
        }
    }
    assert!(shares.values().all(|&n| n > 5), "{shares:?}");
}

#[tokio::test]
async fn a_read_asks_one_other_zone_on_a_miss() {
    let (_servers, addrs) = each(&["a", "b", "c"]);
    let [a, b, c] = addrs[..] else { panic!() };
    let from = |zone| client(&addrs, zone, HOUR);
    let (in_a, in_b, in_c) = (from("a").await, from("b").await, from("c").await);
    for (at, seen_by) in [
        (a, [true, true, true]),
        // b is the next by name after a, and c is no one's.
        (b, [true, true, false]),
        (c, [false, false, true]),
    ] {
        let key = format!("at:{at}");
        put(at, &key, 1).await;
        for (client, seen) in [&in_a, &in_b, &in_c].into_iter().zip(seen_by) {
            let want = seen.then_some(1);
            assert_eq!(client.get::<i64>(&key).await.unwrap(), want, "{client:?}");
            let ttl = client.ttl(&key).await.unwrap();
            assert_eq!(ttl, seen.then_some(Expiry::Never), "{client:?}");
            let mut batch = Batch::new();
            let slot = batch.get::<i64>(&key);
            let out = client.batch(batch).await.unwrap();
            assert_eq!(out.get(slot).unwrap(), want, "{client:?}");
        }
    }
}

/// Zones can differ in size, and one may refuse a value that another takes. It
/// drops the old one itself: the client sends it nothing for that.
#[tokio::test]
async fn a_zone_that_refuses_a_value_does_not_keep_the_old_one() {
    let large = opts().identity("large", "a");
    let large = Server::bind(any(), cache(8, 1), large).unwrap().start();
    let small = cache(1, 1);
    let served = Server::bind(any(), small.clone(), opts().identity("small", "b"));
    let served = served.unwrap().start();
    let addrs = [large.local_addr(), served.local_addr()];
    let value = "x".repeat(2 << 20);
    let sees = async |c: &Cluster, key| c.get::<String>(key).await.unwrap().unwrap();
    let in_a = client(&addrs, "a", HOUR).await;
    let in_b = client(&addrs, "b", HOUR).await;
    let (a, b) = (direct(addrs[0]).await, direct(addrs[1]).await);
    let too_large = |e: Error| {
        let status = Status::TooLarge;
        matches!(e, Error::Status { status: s, .. } if s == status)
    };
    let unconfirmed = |e: Error| matches!(e, Error::Unconfirmed(zones) if zones == ["b"]);
    let all = alike(addrs).zone("a").confirm(Confirm::All);
    let all = all.connect().await.unwrap();
    let batch = |key, small: Option<&str>| {
        let mut batch = Batch::new();
        let slot = batch.set(key, &value).unwrap();
        small.map(|key| batch.set(key, 1i64).unwrap());
        (batch, slot)
    };
    for key in [
        "set",
        "batch",
        "one",
        "lease",
        "own lease",
        "own",
        "own batch",
        "all",
        "all batch",
    ] {
        if !key.ends_with("lease") {
            in_a.set(key, "old").await.unwrap();
        }
        in_a.flush().await;
        match key {
            "set" => in_a.set(key, &value).await.unwrap(),
            "batch" => _ = in_a.batch(batch(key, Some("other")).0).await.unwrap(),
            "one" => _ = in_a.batch(batch(key, None).0).await.unwrap(),
            "lease" => {
                let token = win(&in_a, key).await;
                b.set(key, "old").await.unwrap();
                assert!(in_a.set(key, &value).lease(token).await.unwrap());
            }
            "own lease" => {
                let token = win(&in_b, key).await;
                a.set(key, "old").await.unwrap();
                let e = in_b.set(key, &value).lease(token).await.unwrap_err();
                assert!(too_large(e));
            }
            "own" => assert!(too_large(in_b.set(key, &value).await.unwrap_err())),
            "own batch" => {
                let (batch, slot) = batch(key, Some("other"));
                let e = in_b.batch(batch).await.unwrap().get(slot).unwrap_err();
                assert!(too_large(e));
            }
            "all" => assert!(unconfirmed(all.set(key, &value).await.unwrap_err())),
            _ => assert!(unconfirmed(
                all.batch(batch(key, None).0).await.unwrap_err()
            )),
        }
        for c in [&in_a, &in_b, &all] {
            c.flush().await;
        }
        assert_eq!(b.get::<String>(key).await.unwrap(), None, "{key}");
        assert!(sees(&in_b, key).await == value, "{key}");
    }
    assert_eq!(b.get("other").await.unwrap(), Some(1));
    let stats = small.stats();
    assert_eq!((stats.del_hits, stats.del_misses), (0, 0));
}

/// No zone is asked to take it, and so none has anything old.
#[tokio::test]
async fn a_value_too_large_to_be_sent_replaces_nothing() {
    let (_servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "a", HOUR).await;
    c.set("k", 1i64).await.unwrap();
    let large = "x".repeat(64 << 20);
    // With another write under way, which leaves no room for one so large.
    let (other, refused) = tokio::join!(c.set("other", 1i64), c.set("k", &large));
    other.unwrap();
    let e = refused.unwrap_err();
    assert!(matches!(e, Error::RequestTooLarge(_)), "{e}");
    c.flush().await;
    assert_eq!(held(&addrs, "k").await, [Some(1); 2]);
}

/// What two servers of a zone take between them may be too much for the only one
/// of another.
#[tokio::test]
async fn a_batch_too_large_for_one_request_reaches_every_zone() {
    let servers: Vec<_> = ["a", "a", "b"]
        .iter()
        .enumerate()
        .map(|(i, zone)| {
            let opts = opts().identity(&format!("batch{i}"), zone);
            Server::bind(any(), cache(128, 1), opts).unwrap().start()
        })
        .collect();
    let addrs: Vec<_> = servers.iter().map(|s| s.local_addr()).collect();
    // Not waited for, one part might find the queue full of the other.
    let c = alike(&addrs)
        .zone("a")
        .failover(after_one(HOUR))
        .confirm(Confirm::All)
        .connect()
        .await
        .unwrap();
    let keys = ["batch0", "batch1"].map(|name| find_key(|key| c.node_for(key) == name));
    let b = direct(addrs[2]).await;
    let value = "x".repeat(40 << 20);
    let mut batch = Batch::new();
    for key in &keys {
        c.set(key, "old").await.unwrap();
        batch.set(key, &value).unwrap();
    }
    c.batch(batch).await.unwrap();
    c.flush().await;
    for key in &keys {
        assert!(b.get::<String>(key).await.unwrap() == Some(value.clone()));
    }
    // One item that no request can hold keeps the others from being sent too.
    let mut batch = Batch::new();
    batch.set(&keys[0], 1i64).unwrap();
    batch.set(&keys[1], "x".repeat(64 << 20)).unwrap();
    let e = c.batch(batch).await.unwrap_err();
    assert!(matches!(e, Error::RequestTooLarge(_)), "{e}");
    c.flush().await;
    for key in &keys {
        assert!(b.get::<String>(key).await.unwrap() == Some(value.clone()));
    }
}

/// With one zone nobody else has it, and what there was is as old.
#[tokio::test]
async fn what_the_only_zone_refuses_is_a_miss() {
    let served = serve("a");
    let c = client(&[served.addr()], "a", HOUR).await;
    c.set("k", "old").await.unwrap();
    c.set("k", "x".repeat(2 << 20)).await.unwrap_err();
    assert_eq!(c.get::<String>("k").await.unwrap(), None);
}

#[tokio::test]
async fn writes_and_deletes_reach_every_zone() {
    let (_servers, addrs) = each(&["a", "b", "c"]);
    let c = client(&addrs, "b", HOUR).await;
    c.set("set", 1i64).await.unwrap();
    c.set("ex", 2i64).ex(HOUR).await.unwrap();
    let early = Duration::from_secs(60);
    c.set("xf", 3i64).ex(HOUR).early(early).await.unwrap();
    c.flush().await;
    for (key, value) in [("set", 1), ("ex", 2), ("xf", 3)] {
        assert_eq!(held(&addrs, key).await, [Some(value); 3], "{key}");
    }
    assert!(c.expire("set", HOUR).await.unwrap());
    assert!(c.persist("ex").await.unwrap());
    c.flush().await;
    for &addr in &addrs {
        let at = direct(addr).await;
        let ttl = async |key| at.ttl(key).await.unwrap().unwrap();
        assert!(matches!(ttl("set").await, Expiry::In(_)));
        assert_eq!(ttl("ex").await, Expiry::Never);
        assert!(matches!(ttl("xf").await, Expiry::In(_)));
    }
    // A del is done when all have confirmed it, and tells if any had it.
    assert!(c.del("set").await.unwrap());
    assert_eq!(held(&addrs, "set").await, [None; 3]);
    put(addrs[2], "only c", 1).await;
    assert!(c.del("only c").await.unwrap());
    assert!(!c.del("only c").await.unwrap());
}

/// ADD, GETDEL, INCR and DECR are decided at home, whichever zone the client
/// is in; other zones lose what copy they had, so that a read there comes back
/// to the home zone.
#[tokio::test]
async fn what_the_home_zone_changes_is_deleted_elsewhere() {
    let (_servers, addrs) = each(&["b", "a", "c"]);
    for zone in ["a", "b", "c"] {
        let c = client(&addrs, zone, HOUR).await;
        let key = |name: &str| format!("{zone}:{name}");
        let n = key("n");
        c.set(&n, 5i64).await.unwrap();
        assert_eq!(c.incr(&n, 2).await.unwrap(), 7);
        assert_eq!(c.get::<i64>(&n).await.unwrap(), Some(7), "no stale copy");
        c.flush().await;
        assert_eq!(held(&addrs, &n).await, [None, Some(7), None]);
        assert_eq!(c.decr(&n, 1).await.unwrap(), 6);
        assert!(
            c.expire(&n, HOUR).await.unwrap(),
            "only the home zone has it"
        );
        assert!(matches!(c.ttl(&n).await.unwrap(), Some(Expiry::In(_))));
        assert!(c.persist(&n).await.unwrap());

        let n = key("add");
        assert!(c.set(&n, 1i64).if_absent().await.unwrap());
        c.set(&n, 2i64).await.unwrap();
        assert!(!c.set(&n, 3i64).if_absent().await.unwrap());
        c.flush().await;
        assert_eq!(held(&addrs, &n).await, [Some(2); 3], "it changed nothing");
        assert_eq!(c.getdel::<i64>(&n).await.unwrap(), Some(2));
        assert_eq!(c.get::<i64>(&n).await.unwrap(), None);
        assert_eq!(c.getdel::<i64>(&n).await.unwrap(), None);
        // What only another zone still has is not there for these.
        put(addrs[2], &n, 9).await;
        assert!(c.set(&n, 4i64).if_absent().await.unwrap());
        c.flush().await;
        assert_eq!(held(&addrs, &n).await, [None, Some(4), None]);
        // And one that changed nothing for being refused.
        c.set(&n, "text").await.unwrap();
        assert!(matches!(c.incr(&n, 1).await, Err(Error::Status { .. })));
        assert_eq!(c.get::<String>(&n).await.unwrap().as_deref(), Some("text"));
    }
}

/// A call that is given up on may be applied all the same, and then the copies
/// go all the same.
#[tokio::test]
async fn a_change_no_one_waits_for_leaves_no_stale_copy() {
    let (_servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "b", HOUR).await;
    for in_batch in [false, true] {
        c.set("n", 1i64).await.unwrap();
        // Polled once, which sends it.
        if in_batch {
            let mut batch = Batch::new();
            batch.incr("n", 1);
            let _ = tokio::time::timeout(Duration::ZERO, c.batch(batch)).await;
        } else {
            let _ = tokio::time::timeout(Duration::ZERO, c.incr("n", 1)).await;
        }
        let start = std::time::Instant::now();
        while held(&addrs, "n").await != [Some(2), None] {
            assert!(start.elapsed() < Duration::from_secs(10));
        }
    }
}

/// So does one whose answer is lost with the connection.
#[tokio::test]
async fn a_change_whose_answer_is_lost_leaves_no_stale_copy() {
    let home = hangs_up_on(Op::Incr, "home", "a").await;
    let other = serve("b");
    let c = client(&[home, other.addr()], "b", HOUR).await;
    for in_batch in [false, true] {
        put(other.addr(), "n", 1).await;
        if in_batch {
            let mut batch = Batch::new();
            batch.incr("n", 1);
            assert!(matches!(c.batch(batch).await, Err(Error::Closed)));
        } else {
            assert!(matches!(c.incr("n", 1).await, Err(Error::Closed)));
        }
        c.flush().await;
        assert_eq!(held(&[other.addr()], "n").await, [None]);
        // It is let back in.
        c.ping().await.unwrap();
    }
}

/// Nor does one whose deletes elsewhere are lost with a connection.
#[tokio::test]
async fn a_delete_of_a_copy_that_is_lost_is_repeated() {
    let (a, b) = (serve("a"), serve("b"));
    let (via, way) = gate(b.addr()).await;
    let c = alike([a.addr(), via]).zone("a").connect().await.unwrap();
    for in_batch in [false, true] {
        c.set("n", 1i64).await.unwrap();
        c.flush().await;
        way.send_replace(Way::Stuck);
        let taken = if in_batch {
            let mut batch = Batch::new();
            let slot = batch.getdel::<i64>("n");
            c.batch(batch).await.unwrap().get(slot)
        } else {
            c.getdel::<i64>("n").await
        };
        assert_eq!(taken.unwrap(), Some(1));
        way.send_replace(Way::Cut);
        c.flush().await;
        assert_eq!(held(&[a.addr(), b.addr()], "n").await, [None; 2]);
    }
}

/// However much of what may be queued to a server the lost ones took.
#[tokio::test]
async fn many_deletes_of_copies_that_are_lost_are_repeated() {
    let [a, b] = ["a", "b"].map(|zone| {
        Server::bind(any(), cache(256, 1), opts().identity(zone, zone))
            .unwrap()
            .start()
    });
    let (via, way) = gate(b.local_addr()).await;
    let c = alike([a.local_addr(), via])
        .zone("a")
        .connect()
        .await
        .unwrap();
    // Over half of the limit.
    let key = |i| format!("{i}:{}", "x".repeat(60_000));
    let (mut set, mut take) = (Batch::new(), Batch::new());
    for i in 0..600 {
        set.set(key(i), 1i64).unwrap();
        take.getdel::<i64>(key(i));
    }
    c.batch(set).await.unwrap();
    c.flush().await;
    let copy = || async { held(&[b.local_addr()], &key(0)).await };
    assert_eq!(copy().await, [Some(1)]);
    way.send_replace(Way::Stuck);
    c.batch(take).await.unwrap();
    way.send_replace(Way::Cut);
    c.flush().await;
    assert_eq!(copy().await, [None]);
}

/// Or whose server is another one by now, which has copies of its own.
#[tokio::test]
async fn a_delete_of_a_copy_goes_to_the_server_that_is_there_now() {
    let a = serve("a");
    for in_batch in [false, true] {
        let b = serve_as(any(), "before", "b");
        // One failure drops a server for longer than this takes.
        let retry = Duration::from_secs(60);
        let c = client(&[a.addr(), b.addr()], "a", retry).await;
        c.set("n", 1i64).await.unwrap();
        c.flush().await;
        let addr = b.stop().await;
        let b = serve_as(addr, "after", "b");
        put(addr, "n", 1).await;
        // The client has seen its connection go; the delete opens the next.
        tokio::time::sleep(Duration::from_millis(200)).await;
        if in_batch {
            let mut batch = Batch::new();
            batch.incr("n", 1);
            c.batch(batch).await.unwrap();
        } else {
            c.incr("n", 1).await.unwrap();
        }
        c.flush().await;
        assert_eq!(held(&[a.addr(), addr], "n").await, [Some(2), None]);
        b.stop().await;
    }
}

/// Nor is it given up on when the connection to that one is lost.
#[tokio::test]
async fn a_delete_of_a_copy_that_moved_and_was_lost_is_repeated() {
    let a = serve("a");
    let (b, addr) = listen().await;
    let gone = tokio::sync::watch::Sender::new(false);
    let deletes = tokio::sync::watch::Sender::new(0);
    let (is_gone, count) = (gone.subscribe(), deletes.clone());
    tokio::spawn(async move {
        // The first to be connected to is replaced, and the one there then
        // hangs up on every delete.
        for name in ["before"].into_iter().chain(std::iter::repeat("after")) {
            let (mut socket, _) = b.accept().await.unwrap();
            let (mut is_gone, count) = (is_gone.clone(), count.clone());
            let answers = async move {
                while let Some((asked, _)) = read_request(&mut socket).await {
                    let reply = match Op::from_u8(asked) {
                        Some(Op::Auth) => who_is(name, "b", 1),
                        Some(Op::Ping) => frame(Status::Ok, b""),
                        _ => return count.send_modify(|n| *n += 1),
                    };
                    socket.write_all(&reply).await.unwrap();
                }
            };
            tokio::spawn(async move {
                tokio::select! {
                    () = answers => {}
                    _ = is_gone.wait_for(|gone| *gone && name == "before") => {}
                }
            });
        }
    });
    let c = alike([a.addr(), addr]).zone("a").connect().await.unwrap();
    gone.send_replace(true);
    // As above.
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.incr("n", 1).await.unwrap();
    // It is told again until it confirms.
    until(|| *deletes.borrow() >= 2).await;
}

/// And one in a batch of which another request failed first.
#[tokio::test]
async fn each_lost_change_of_a_batch_leaves_no_stale_copy() {
    let home = hangs_up_on(Op::Incr, "home", "a").await;
    let (gone, other) = (serve_as(any(), "gone", "a"), serve("b"));
    let failover = Failover {
        failures: NonZeroU32::new(5).unwrap(),
        retry: HOUR,
    };
    let c = alike([home, gone.addr(), other.addr()])
        .zone("b")
        .failover(failover)
        .connect()
        .await
        .unwrap();
    let on = |name| find_key(|k| c.node_in("a", k).unwrap() == name);
    let (lost, unsent) = (on("home"), on("gone"));
    put(other.addr(), &lost, 1).await;
    // Refuses the connection long before the other one hangs up.
    gone.stop().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut batch = Batch::new();
    batch.incr(&unsent, 1);
    batch.incr(&lost, 1);
    c.batch(batch).await.unwrap_err();
    c.flush().await;
    assert_eq!(held(&[other.addr()], &lost).await, [None]);
}

#[tokio::test]
async fn tokens_are_taken_at_home() {
    let (_servers, addrs) = each(&["a", "b", "b"]);
    let (in_a, in_b) = (
        client(&addrs, "a", HOUR).await,
        client(&addrs, "b", HOUR).await,
    );
    let buckets = [Bucket::new("one", 2, HOUR), Bucket::new("two", 9, HOUR)];
    // One server at home: no route is needed, whatever the others have.
    assert_eq!(
        in_a.take_tokens(&buckets).await.unwrap().remaining(),
        [1, 8]
    );
    assert_eq!(
        in_b.take_tokens(&buckets).await.unwrap().remaining(),
        [0, 7]
    );
    let refused = in_a.take_tokens(&buckets[..1]).await.unwrap();
    assert!(matches!(refused, Tokens::Refused { refused_by: 0, .. }));
    assert_eq!(held(&addrs[1..], "one").await, [None, None]);

    let (_servers, addrs) = each(&["a", "b", "a"]);
    let c = client(&addrs, "b", HOUR).await;
    assert!(matches!(
        c.take_tokens(&buckets).await,
        Err(Error::NoRoute(2))
    ));
    assert!(c.take_tokens(&buckets).route("r").await.unwrap().allowed());
}

#[tokio::test]
async fn a_lease_is_the_own_zone_s_and_its_value_every_zone_s() {
    let (_servers, addrs) = each(&["a", "b"]);
    let in_b = client(&addrs, "b", HOUR).await;
    let in_a = client(&addrs, "a", HOUR).await;
    let token = win(&in_b, "k").await;
    let wait = in_b.get::<i64>("k").lease(HOUR).await.unwrap();
    assert!(matches!(wait, Lease::Wait(_)), "{wait:?}");
    // Every zone gives its own, and only takes that back.
    let other = win(&in_a, "k").await;
    assert_ne!(token, other);
    assert!(in_a.set("k", 1i64).ex(HOUR).lease(token).await.unwrap());
    in_a.flush().await;
    assert_eq!(held(&addrs, "k").await, [Some(1), Some(1)]);
    for &addr in &addrs {
        let ttl = direct(addr).await.ttl("k").await.unwrap();
        assert!(matches!(ttl, Some(Expiry::In(_))), "{ttl:?}");
    }
    // The plain write ended the lease given there.
    assert!(!in_b.set("k", 2i64).lease(other).await.unwrap());
    in_b.flush().await;
    assert_eq!(held(&addrs, "k").await, [Some(1), Some(1)]);

    // A token is its number, wherever that has been.
    let token = win(&in_b, "again").await;
    assert_eq!(LeaseToken::new(token.get()), token);
    // A delete ends it.
    in_b.del("again").await.unwrap();
    assert!(!in_b.set("again", 1i64).lease(token).await.unwrap());
    // One of a zone that there is not, and one that no client gave.
    let gone = LeaseToken::new(7 | 7 << 64);
    assert!(!in_b.set("again", 1i64).lease(gone).await.unwrap());
    assert!(
        !in_b
            .set("again", 1i64)
            .lease(LeaseToken::new(7))
            .await
            .unwrap()
    );
}

/// Alone or in a batch, in one zone or three, from any of them: one client
/// reads what it wrote, as from a single server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_zones_answer_one_client_as_one_server_does() {
    let (_servers, addrs) = each(&["a", "b", "c", "b", "a"]);
    let (_one, one) = each(&["a"]);
    let alone = client(&one, "", HOUR).await;
    let mut checks = tokio::task::JoinSet::new();
    for (zone, seed) in [("a", 1), ("b", 2), ("c", 3), ("", 4)] {
        let c = client(&addrs, zone, HOUR).await;
        let alone = alone.clone();
        checks.spawn(async move { compare(&c, &alone, zone, seed).await });
    }
    while let Some(check) = checks.join_next().await {
        check.unwrap();
    }
}

async fn compare(c: &Cluster, alone: &Cluster, zone: &str, seed: u64) {
    let mut rng = seed;
    let mut next = move |n: u64| {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (rng >> 33) % n
    };
    for step in 0..1500 {
        let ops: Vec<_> = (0..if next(3) == 0 { 1 + next(12) } else { 0 })
            .map(|_| (next(9), format!("{zone}:{}", next(5)), next(100) as i64))
            .collect();
        if ops.is_empty() {
            let (op, key, value) = (next(9), format!("{zone}:{}", next(5)), next(100) as i64);
            let got = single(c, op, &key, value).await;
            let want = single(alone, op, &key, value).await;
            assert_eq!(got, want, "{zone:?} step {step}: op {op} of {key}");
            continue;
        }
        let (got, want) = (batch(c, &ops).await, batch(alone, &ops).await);
        assert_eq!(got, want, "{zone:?} step {step}: {ops:?}");
    }
}

async fn single(c: &Cluster, op: u64, key: &str, value: i64) -> String {
    match op {
        0 => format!("{:?}", c.get::<i64>(key).await.unwrap()),
        1 => format!("{:?}", c.set(key, value).await.unwrap()),
        2 => format!("{:?}", c.set(key, value).if_absent().await.unwrap()),
        3 => format!("{:?}", c.del(key).await.unwrap()),
        4 => format!("{:?}", c.incr(key, value).await.unwrap()),
        5 => format!("{:?}", c.getdel::<i64>(key).await.unwrap()),
        6 => format!("{:?}", c.expire(key, HOUR).await.unwrap()),
        7 => format!("{:?}", c.persist(key).await.unwrap()),
        _ => match c.ttl(key).await.unwrap() {
            Some(Expiry::In(_)) => "in".into(),
            other => format!("{other:?}"),
        },
    }
}

/// How to read an answer out of a batch.
type Show = Box<dyn Fn(&oxicache_client::Outcome) -> String + Send>;

async fn batch(c: &Cluster, ops: &[(u64, String, i64)]) -> Vec<String> {
    let mut b = Batch::new();
    let mut slots: Vec<Show> = Vec::new();
    macro_rules! slot {
        ($slot:expr) => {{
            let slot = $slot;
            slots.push(Box::new(move |out| format!("{:?}", out.get(slot).unwrap())));
        }};
    }
    for (op, key, value) in ops {
        match op {
            0 => slot!(b.get::<i64>(key)),
            1 => slot!(b.set(key, value).unwrap()),
            2 => slot!(b.add(key, value).unwrap()),
            3 => slot!(b.del(key)),
            4 => slot!(b.incr(key, *value)),
            5 => slot!(b.getdel::<i64>(key)),
            6 => slot!(b.expire(key, HOUR)),
            7 => slot!(b.persist(key)),
            _ => {
                let slot = b.ttl(key);
                slots.push(Box::new(move |out| match out.get(slot).unwrap() {
                    Some(Expiry::In(_)) => "in".into(),
                    other => format!("{other:?}"),
                }));
            }
        }
    }
    let out = c.batch(b).await.unwrap();
    slots.iter().map(|slot| slot(&out)).collect()
}

#[tokio::test]
async fn a_server_s_keys_are_read_from_another_zone_while_it_is_down() {
    let (mut servers, addrs) = each(&["b", "b", "a"]);
    let c = client(&addrs, "b", Duration::from_millis(300)).await;
    let dying = servers.remove(0);
    let name = dying.name.clone();
    let keys: Vec<_> = (0..40).map(|i| format!("key:{i}")).collect();
    for key in &keys {
        c.set(key, 1i64).await.unwrap();
    }
    c.flush().await;
    assert!(keys.iter().any(|k| c.node_for(k) == name));
    let addr = dying.stop().await;
    // Not one read fails or misses, alone or in a batch.
    let mut batch = Batch::new();
    let slots: Vec<_> = keys.iter().map(|k| batch.get::<i64>(k)).collect();
    let out = c.batch(batch).await.unwrap();
    assert!(slots.iter().all(|&s| out.get(s).unwrap() == Some(1)));
    for key in &keys {
        assert_eq!(c.get::<i64>(key).await.unwrap(), Some(1), "{key}");
    }
    let (neighbour, home) = (servers[0].name.clone(), servers[1].name.clone());
    let read_from: Vec<_> = keys.iter().map(|k| c.node_for(k)).collect();
    assert!(read_from.contains(&home), "{read_from:?}");
    assert!(read_from.contains(&neighbour), "{read_from:?}");
    for (key, from) in keys.iter().zip(&read_from) {
        let there = direct(servers[0].addr()).await;
        let has = there.get::<i64>(key).await.unwrap().is_some();
        assert_eq!(has, *from == neighbour, "no neighbour takes {key} over");
    }
    // Back, empty: still not one miss.
    let _back = serve_at(addr, "b");
    until(|| keys.iter().any(|k| c.node_for(k) == name)).await;
    for key in &keys {
        assert_eq!(c.get::<i64>(key).await.unwrap(), Some(1), "{key}");
    }
}

#[tokio::test]
async fn reads_and_writes_go_on_without_the_own_zone() {
    let (mut servers, addrs) = each(&["a", "b", "c"]);
    let c = client(&addrs, "b", HOUR).await;
    c.set("k", 1i64).await.unwrap();
    c.flush().await;
    let _ = win(&c, "leased").await;
    servers.remove(1).stop().await;
    assert_eq!(c.get::<i64>("k").await.unwrap(), Some(1));
    c.set("k", 2i64).await.unwrap();
    c.flush().await;
    assert_eq!(held(&[addrs[0], addrs[2]], "k").await, [Some(2); 2]);
    assert_eq!(c.incr("k", 1).await.unwrap(), 3);
    assert_eq!(c.get::<i64>("k").await.unwrap(), Some(3));
    let token = win(&c, "leased").await;
    assert!(c.set("leased", 1i64).lease(token).await.unwrap());
    // Those that are up have confirmed it.
    assert!(c.del("k").await.unwrap());
    let mut batch = Batch::new();
    let set = batch.set("x", 1i64).unwrap();
    let (get, incr) = (batch.get::<i64>("x"), batch.incr("x", 1));
    let out = c.batch(batch).await.unwrap();
    out.get(set).unwrap();
    assert_eq!(out.get(get).unwrap(), Some(1));
    assert_eq!(out.get(incr).unwrap(), 2);
}

#[tokio::test]
async fn what_is_decided_at_home_fails_without_it() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "b", HOUR).await;
    c.set("k", 1i64).await.unwrap();
    c.flush().await;
    let home = servers.remove(0).stop().await;
    let bucket = [Bucket::new("bucket", 1, HOUR)];
    c.incr("k", 1).await.unwrap_err();
    c.decr("k", 1).await.unwrap_err();
    c.getdel::<i64>("k").await.unwrap_err();
    c.set("new", 1i64).if_absent().await.unwrap_err();
    c.take_tokens(&bucket).await.unwrap_err();
    let mut batch = Batch::new();
    batch.incr("k", 1);
    c.batch(batch).await.unwrap_err();
    assert_eq!(c.zones(), ["a", "b"], "b is not home");
    assert_eq!(c.get::<i64>("k").await.unwrap(), Some(1));
    c.set("k", 2i64).await.unwrap();
    assert!(c.expire("k", HOUR).await.unwrap());
    let mut batch = Batch::new();
    let get = batch.get::<i64>("k");
    batch.set("other", 1i64).unwrap();
    assert_eq!(c.batch(batch).await.unwrap().get(get).unwrap(), Some(2));

    // It is back, without what it missed.
    let _back = serve_at(home, "a");
    assert_eq!(c.incr("k", 1).await.unwrap(), 1);
}

/// A zone that is down when a delete comes is found out by it.
#[tokio::test]
async fn a_del_fails_if_a_zone_that_is_up_does_not_confirm_it() {
    let (mut servers, addrs) = each(&["a", "b"]);
    for in_batch in [false, true] {
        let c = client(&addrs[..], "a", HOUR).await;
        c.set("k", 1i64).await.unwrap();
        c.flush().await;
        let gone = servers.remove(1).stop().await;
        let del = async || {
            if !in_batch {
                return c.del("k").await;
            }
            let mut batch = Batch::new();
            let slot = batch.del("k");
            c.batch(batch).await?.get(slot)
        };
        del().await.unwrap_err();
        assert_eq!(held(&addrs[..1], "k").await, [None], "but it was deleted");
        // That zone is known to be down now.
        assert!(!del().await.unwrap());
        servers.push(serve_at(gone, "b"));
    }
}

/// A server that is not up when the client connects joins when it is, and
/// takes the home zone with it.
#[tokio::test]
async fn a_late_server_joins_when_it_answers() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let late = servers.remove(0).stop().await;
    let c = client(&addrs, "b", Duration::from_millis(100)).await;
    assert_eq!(c.zones(), ["b"]);
    assert_eq!(c.incr("n", 1).await.unwrap(), 1);
    let _late = serve_at(late, "a");
    until(|| c.live().len() == 2).await;
    assert_eq!(c.zones(), ["a", "b"]);
    c.set("k", 1i64).await.unwrap();
    c.flush().await;
    assert_eq!(held(&addrs, "k").await, [Some(1); 2]);
}

/// A server that comes back as another is taken for what it is now, and is
/// not sent what was meant for the one before it.
#[tokio::test]
async fn a_server_that_comes_back_in_another_zone_moves_there() {
    let (mut servers, addrs) = each(&["a", "b", "b"]);
    let c = client(&addrs, "b", Duration::from_millis(100)).await;
    let moved = servers.remove(2);
    let key = find_key(|k| c.node_for(k) == moved.name);
    let (name, addr) = (moved.name.clone(), moved.stop().await);
    let _back = serve_at(addr, "c");
    // Its connection is gone; the call that opens the next finds out.
    until(|| c.live().len() == 3).await;
    while c.set(&key, 1i64).await.is_err() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    until(|| c.zones() == ["a", "b", "c"]).await;
    assert_eq!(c.node_in("c", &key), Some(name));
    assert_eq!(c.node_in("b", &key).as_ref(), Some(&servers[1].name));
    c.set(&key, 2i64).await.unwrap();
    c.flush().await;
    assert_eq!(held(&addrs, &key).await, [Some(2); 3]);
}

#[tokio::test]
async fn two_servers_of_one_name_are_refused() {
    let (one, two) = (serve_as(any(), "twin", "a"), serve_as(any(), "twin", "b"));
    let both = [one.addr(), two.addr()];
    let err = Cluster::connect(both, "t").await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err:?}");
    for what in ["twin", &both[0].to_string(), &both[1].to_string()] {
        assert!(err.to_string().contains(what), "{err} without {what}");
    }

    // The others go on without them, in the zones they are in.
    let other = serve("b");
    let addrs = [both[0], both[1], other.addr()];
    let c = client(&addrs, "a", Duration::from_millis(100)).await;
    assert_eq!(c.live(), [&*other.name]);
    assert_eq!(c.zones(), ["a", "b"]);
    c.set("k", 1i64).await.unwrap();
    assert_eq!(c.get::<i64>("k").await.unwrap(), Some(1));
    let err = c.incr("k", 1).await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err:?}");
    // And with one of them, once the other is gone.
    two.stop().await;
    until(|| c.live().len() == 2).await;
    assert_eq!(c.live(), ["twin", &*other.name]);
    assert_eq!(c.incr("k", 1).await.unwrap(), 1);
}

#[tokio::test]
async fn one_server_at_two_addresses_is_connected_to_once_in_use() {
    let server = serve("a");
    let port = server.addr().port();
    let addrs = [format!("127.0.0.1:{port}"), format!("localhost:{port}")];
    let c = Cluster::connect(addrs, "t").await.unwrap();
    assert_eq!(c.live(), [&*server.name]);
    assert_eq!(c.incr("n", 1).await.unwrap(), 1);
    let two = [Bucket::new("x", 1, HOUR), Bucket::new("y", 1, HOUR)];
    assert!(c.take_tokens(&two).await.unwrap().allowed(), "it is one");
}

/// A server that answers AUTH and PING, and takes anything else for `op` and
/// closes the connection when it comes, alone or in a batch.
async fn hangs_up_on(op: Op, name: &'static str, zone: &'static str) -> SocketAddr {
    scripted(move |mut socket| async move {
        while let Some((asked, _)) = read_request(&mut socket).await {
            let reply = match Op::from_u8(asked) {
                Some(Op::Auth) => who_is(name, zone, 1),
                Some(Op::Ping) => frame(Status::Ok, b""),
                asked => {
                    assert!(asked == Some(op) || asked == Some(Op::Batch));
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    return;
                }
            };
            socket.write_all(&reply).await.unwrap();
        }
    })
    .await
}

/// A server that answers every request with `auth`, as one does that takes
/// the token.
async fn answers(auth: Vec<u8>) -> SocketAddr {
    scripted(move |mut socket| {
        let auth = auth.clone();
        async move {
            let mut buf = [0; 64];
            while socket.read(&mut buf).await.is_ok_and(|n| n > 0) {
                let _ = socket.write_all(&auth).await;
            }
        }
    })
    .await
}

#[tokio::test]
async fn a_server_that_does_not_say_who_it_is_is_refused() {
    let silent = answers(frame(Status::Ok, b"")).await;
    let err = Cluster::connect([silent], "t").await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err:?}");
    assert!(err.to_string().contains(&silent.to_string()), "{err}");
    let bad = answers(who_is("no spaces", "a", 1)).await;
    let err = Cluster::connect([bad], "t").await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err:?}");

    let new = serve("a");
    let c = Cluster::connect([silent, new.addr(), bad], "t")
        .await
        .unwrap();
    assert_eq!(c.live(), [&*new.name]);
}

/// The other zones get the value of a lease set once it was taken, which is
/// not to undo what the same client asked for in between.
#[tokio::test]
async fn a_lease_set_does_not_overtake_what_came_after_it() {
    let (_servers, addrs) = each(&["a", "b"]);
    let via = slow(addrs[0], Duration::from_millis(100)).await;
    let c = client(&[via, addrs[1]], "a", HOUR).await;
    let set = async |key: &str, token, given_up: bool| {
        // Sent, and not answered yet.
        let limit = Duration::from_millis(if given_up { 10 } else { 10_000 });
        let set = c.set(key, 1i64).lease(token).into_future();
        tokio::time::timeout(limit, set)
            .await
            .ok()
            .map(Result::unwrap)
    };
    let sent = || tokio::time::sleep(Duration::from_millis(20));

    assert_eq!(
        set("alone", win(&c, "alone").await, false).await,
        Some(true)
    );
    c.flush().await;
    assert_eq!(held(&addrs, "alone").await, [Some(1); 2]);

    // One that is refused takes nothing from the one before it.
    let token = win(&c, "twice").await;
    let (first, second) = tokio::join!(set("twice", token, false), async {
        sent().await;
        c.set("twice", 2i64).lease(token).await.unwrap()
    });
    assert_eq!((first, second), (Some(true), false));
    // Nor does an add that finds the value there.
    let token = win(&c, "add").await;
    let (first, second) = tokio::join!(set("add", token, false), async {
        sent().await;
        c.set("add", 2i64).if_absent().await.unwrap()
    });
    assert_eq!((first, second), (Some(true), false));
    // What changes only its time goes after it.
    for in_batch in [false, true] {
        let token = win(&c, "touch").await;
        put(addrs[1], "touch", 0).await;
        let (first, second) = tokio::join!(set("touch", token, false), async {
            sent().await;
            let mut batch = Batch::new();
            let slot = batch.expire("touch", HOUR);
            match in_batch {
                true => c.batch(batch).await.unwrap().get(slot).unwrap(),
                false => c.expire("touch", HOUR).await.unwrap(),
            }
        });
        assert_eq!((first, second), (Some(true), true));
        c.flush().await;
        for key in ["twice", "add", "touch"] {
            assert_eq!(held(&addrs, key).await, [Some(1); 2], "{key}");
        }
        for &addr in &addrs {
            let ttl = direct(addr).await.ttl("touch").await.unwrap();
            assert!(matches!(ttl, Some(Expiry::In(_))), "{ttl:?}");
        }
        c.del("touch").await.unwrap();
    }

    for given_up in [true, false] {
        let del_token = win(&c, "del").await;
        let batch_token = win(&c, "batch").await;
        let set_token = win(&c, "set").await;
        let (taken, deleted) = tokio::join!(set("del", del_token, given_up), async {
            sent().await;
            c.del("del").await.unwrap()
        });
        assert_eq!((taken, deleted), ((!given_up).then_some(true), true));
        let (_, out) = tokio::join!(set("batch", batch_token, given_up), async {
            sent().await;
            let mut batch = Batch::new();
            batch.del("batch");
            c.batch(batch).await
        });
        out.unwrap();
        tokio::join!(set("set", set_token, given_up), async {
            sent().await;
            c.set("set", 2i64).await.unwrap();
        });
        // What the lease set does last is not something to wait for.
        tokio::time::sleep(Duration::from_millis(200)).await;
        c.flush().await;
        assert_eq!(held(&addrs, "del").await, [None; 2]);
        assert_eq!(held(&addrs, "batch").await, [None; 2]);
        assert_eq!(held(&addrs, "set").await, [Some(2); 2]);
        c.del("set").await.unwrap();
    }
}

/// A call at home meanwhile only keeps the value of another zone's lease from the
/// others if it changed the key, which home takes a while to say.
#[tokio::test]
async fn a_lease_set_waits_for_what_home_decides() {
    let (_servers, addrs) = each(&["a", "b"]);
    let via = slow(addrs[0], Duration::from_millis(50)).await;
    let c = client(&[via, addrs[1]], "b", HOUR).await;
    let add = async |key: &str, in_batch: bool| {
        if !in_batch {
            return c.set(key, 2i64).if_absent().await.unwrap();
        }
        let mut batch = Batch::new();
        let slot = batch.add(key, 2i64).unwrap();
        c.batch(batch).await.unwrap().get(slot).unwrap()
    };
    for in_batch in [false, true] {
        // Refused, and as well if nobody waits to hear it.
        for given_up in [false, true] {
            let token = win(&c, "k").await;
            put(addrs[0], "k", 0).await;
            let limit = if given_up { Duration::ZERO } else { HOUR };
            let (set, added) = tokio::join!(
                c.set("k", 1i64).lease(token).into_future(),
                tokio::time::timeout(limit, add("k", in_batch))
            );
            assert!(set.unwrap());
            assert_eq!(added.ok(), (!given_up).then_some(false));
            c.flush().await;
            assert_eq!(held(&addrs, "k").await, [Some(1); 2], "{given_up}");
            c.del("k").await.unwrap();
        }

        // Taken: home has the last word.
        let token = win(&c, "k").await;
        let set = c.set("k", 1i64).lease(token).into_future();
        let (set, added) = tokio::join!(set, add("k", in_batch));
        assert_eq!((set.unwrap(), added), (true, true));
        c.flush().await;
        assert_eq!(held(&addrs, "k").await, [Some(2), None]);
        c.del("k").await.unwrap();

        // Refused, and written over by a later write.
        let token = win(&c, "k").await;
        put(addrs[0], "k", 0).await;
        let set = c.set("k", 1i64).lease(token).into_future();
        let (set, added, last) =
            tokio::join!(set, add("k", in_batch), c.set("k", 3i64).into_future());
        assert_eq!((set.unwrap(), added), (true, false));
        last.unwrap();
        c.flush().await;
        assert_eq!(held(&addrs, "k").await, [Some(3); 2]);
        c.del("k").await.unwrap();
    }

    // One that finds nothing to take.
    let token = win(&c, "k").await;
    let set = c.set("k", 1i64).lease(token).into_future();
    let (set, taken) = tokio::join!(set, c.getdel::<i64>("k"));
    assert_eq!((set.unwrap(), taken.unwrap()), (true, None));
    c.flush().await;
    assert_eq!(held(&addrs, "k").await, [Some(1); 2]);
}

/// Nor does one that is made on another thread, where it can come between any
/// two steps of the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_delete_and_a_lease_set_at_once_leave_the_zones_alike() {
    let (_servers, addrs) = each(&["a", "b"]);
    let via = slow(addrs[0], Duration::from_millis(50)).await;
    let c = client(&[via, addrs[1]], "a", HOUR).await;
    let (a, b) = (direct(addrs[0]).await, direct(addrs[1]).await);
    for i in 1..9u64 {
        let token = win(&c, "k").await;
        let other = c.clone();
        let del = tokio::spawn(async move {
            // It takes a while to put together.
            let mut batch = Batch::new();
            batch.del("k");
            for j in 0..10_000 {
                batch.del(format!("other:{j}"));
            }
            other.batch(batch).await.map(drop)
        });
        tokio::time::sleep(Duration::from_millis(i)).await;
        c.set("k", 1i64).lease(token).await.unwrap();
        del.await.unwrap().unwrap();
        c.flush().await;
        let left = b.get::<i64>("k").await.unwrap();
        assert_eq!(left, a.get::<i64>("k").await.unwrap(), "{i}");
        c.del("k").await.unwrap();
    }
}

/// Nothing more of a batch is sent once its caller has gone on, and what was
/// sent is ahead of what the caller asks then.
#[tokio::test]
async fn a_batch_given_up_does_not_undo_a_later_delete() {
    let (_servers, addrs) = each(&["a", "b"]);
    let via = slow(addrs[0], Duration::from_millis(100)).await;
    let c = client(&[via, addrs[1]], "a", HOUR).await;
    for wait in [0, 50] {
        for read_first in [true, false] {
            let mut batch = Batch::new();
            if read_first {
                batch.get::<i64>("k");
            }
            batch.set("k", 1i64).unwrap();
            let limit = Duration::from_millis(wait);
            let given_up = tokio::time::timeout(limit, c.batch(batch)).await;
            given_up.unwrap_err();
            c.del("k").await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            c.flush().await;
            assert_eq!(held(&addrs, "k").await, [None; 2]);
        }
    }
}

/// How a [`gate`] is.
#[derive(Clone, Copy, PartialEq)]
enum Way {
    Open,
    Stuck,
    Cut,
}

/// A way to `to` that lets nothing through any more once it is `Stuck`, and
/// hangs up when it is `Cut` then. It is open again to who connects next.
async fn gate(to: SocketAddr) -> (SocketAddr, tokio::sync::watch::Sender<Way>) {
    let (listener, addr) = listen().await;
    let way = tokio::sync::watch::Sender::new(Way::Open);
    let set = way.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut server = tokio::net::TcpStream::connect(to).await.unwrap();
            set.send_replace(Way::Open);
            let mut way = set.subscribe();
            tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut client, &mut server) => return,
                    _ = way.wait_for(|w| *w != Way::Open) => {}
                }
                let _ = way.wait_for(|w| *w == Way::Cut).await;
            });
        }
    });
    (addr, way)
}

/// A request that its connection never sent is sent again on the next one: not
/// behind what was asked later, if its caller gave up on it, and else such that
/// the zones agree on which was last.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_request_sent_again_undoes_no_later_write() {
    let (_servers, addrs) = each(&["a", "b"]);
    for first in ["set", "batch", "getdel", "set and add"] {
        let (via, way) = gate(addrs[0]).await;
        let c = alike([via, addrs[1]]).zone("a").connect().await.unwrap();
        c.set("k", 0i64).await.unwrap();
        c.flush().await;
        way.send_replace(Way::Stuck);
        let spawn_set = |key: &'static str, value: String| {
            let c = c.clone();
            tokio::spawn(async move { c.set(key, value).await })
        };
        let sent = || tokio::time::sleep(Duration::from_millis(50));
        // Fills the way, so that the rest stays with the client.
        let stuck = spawn_set("big", "x".repeat(16 << 20));
        sent().await;
        let limit = Duration::from_millis(50);
        let mut waits = None;
        match first {
            "set" => waits = Some(spawn_set("k", "1".into())),
            "batch" => {
                let mut batch = Batch::new();
                batch.set("k", "1").unwrap();
                let given_up = tokio::time::timeout(limit, c.batch(batch)).await;
                given_up.map(drop).unwrap_err();
            }
            "getdel" => {
                let given_up = tokio::time::timeout(limit, c.getdel::<i64>("k")).await;
                given_up.map(drop).unwrap_err();
            }
            _ => {
                let mut batch = Batch::new();
                batch.set("k", "1").unwrap();
                batch.add("k", "3").unwrap();
                // Takes longer to be sent again than what comes after it.
                for i in 0..20_000 {
                    batch.del(format!("other:{i}"));
                }
                let c = c.clone();
                let batch = async move { c.batch(batch).await.map(drop) };
                waits = Some(tokio::spawn(batch));
            }
        }
        sent().await;
        let second = spawn_set("k", "2".into());
        sent().await;
        way.send_replace(Way::Cut);
        stuck.await.unwrap().unwrap_err();
        second.await.unwrap().unwrap();
        let overlapped = waits.is_some();
        if let Some(waits) = waits {
            waits.await.unwrap().unwrap();
        }
        // What is still done of the first is not something to wait for.
        sent().await;
        c.flush().await;
        let mut held = Vec::new();
        for &addr in &addrs {
            held.push(direct(addr).await.get::<String>("k").await.unwrap());
        }
        if overlapped {
            // After a call at home there may be no other copy.
            let alike = held[0] == held[1] || first == "set and add" && held[1].is_none();
            assert!(held[0].is_some() && alike, "{first}: {held:?}");
        } else {
            // The other zone may have lost its copy, but has no other.
            assert_eq!(held[0].as_deref(), Some("2"), "{first}");
            assert_ne!(held[1].as_deref(), Some("1"), "{first}");
            let got = c.get::<String>("k").await.unwrap();
            assert_eq!(got.as_deref(), Some("2"), "{first}");
        }
    }
}

/// A call whose server turned out to be another finds out who has the key now,
/// which others need too: they do not wait for this caller to go on.
#[tokio::test]
async fn a_moved_call_left_unpolled_holds_up_no_other() {
    let one = serve_as(any(), "left-one", "a");
    let two = serve_as(any(), "left-two", "a");
    // It takes a while to say whether it is there.
    let far = slow(two.addr(), Duration::from_millis(300)).await;
    let c = client(&[one.addr(), far], "a", Duration::from_millis(200)).await;
    let key = find_key(|k| c.node_for(k) == "left-one");
    // Another server at that address, under a name that is taken.
    let addr = one.stop().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let twin = serve_as(addr, "left-two", "a");
    let mut left = Box::pin(c.get::<i64>(&key).into_future());
    tokio::select! {
        r = &mut left => panic!("{r:?}"),
        () = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    let addr = twin.stop().await;
    let _one = serve_as(addr, "left-one", "a");
    let start = std::time::Instant::now();
    loop {
        let next = tokio::time::timeout(Duration::from_secs(5), c.get::<i64>(&key)).await;
        if next.expect("held up").is_ok() {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(15), "never recovered");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(left);
}

/// Two tasks that share a client write a key at once: whichever was last, it
/// was last in every zone, as with a single server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_at_once_leave_the_zones_alike() {
    let (_servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "a", HOUR).await;
    let (a, b) = (direct(addrs[0]).await, direct(addrs[1]).await);
    for i in 0..600 {
        let key = format!("k{i}");
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let writers = [1i64, 2].map(|v| {
            let (c, key, barrier) = (c.clone(), key.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                if i % 2 == 0 {
                    return c.set(&key, v).await.unwrap();
                }
                let mut batch = Batch::new();
                batch.set(&key, v).unwrap();
                c.batch(batch).await.map(drop).unwrap();
            })
        });
        for w in writers {
            w.await.unwrap();
        }
        c.flush().await;
        let (in_a, in_b) = (a.get::<i64>(&key).await, b.get::<i64>(&key).await);
        assert_eq!(in_a.unwrap(), in_b.unwrap(), "{key}");
    }
}

/// And one of them that is a change at home: what copies the other zones have
/// then are not older than that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_and_a_change_at_home_at_once_leave_no_stale_copy() {
    let zones: Vec<_> = (0..24).map(|i| format!("z{i:02}")).collect();
    let (_servers, addrs) = each(&zones.iter().map(|z| &**z).collect::<Vec<_>>());
    let c = client(&addrs, "z00", HOUR).await;
    let (home, last) = (direct(addrs[0]).await, direct(addrs[23]).await);
    for i in 0..500 {
        let in_batch = i % 2 == 1;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let set = {
            let (c, barrier) = (c.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                let mut batch = Batch::new();
                batch.set("n", 100i64).unwrap();
                match in_batch {
                    true => c.batch(batch).await.map(drop),
                    false => c.set("n", 100i64).await,
                }
            })
        };
        barrier.wait().await;
        let mut batch = Batch::new();
        batch.incr("n", 1);
        match in_batch {
            true => drop(c.batch(batch).await.unwrap()),
            false => drop(c.incr("n", 1).await.unwrap()),
        }
        set.await.unwrap().unwrap();
        c.flush().await;
        if let Some(copy) = last.get::<i64>("n").await.unwrap() {
            assert_eq!(home.get("n").await.unwrap(), Some(copy), "{i}");
        }
    }
}

/// `flush` waits for what was behind when it was called, not for what others
/// go on to write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_ends_while_others_go_on_writing() {
    let (a, b) = (serve("a"), serve("b"));
    let far = slow(b.addr(), Duration::from_millis(5)).await;
    let c = client(&[a.addr(), far], "a", HOUR).await;
    let writer = tokio::spawn({
        let c = c.clone();
        async move {
            loop {
                c.set("other", 0).await.unwrap();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    c.set("mine", 1).await.unwrap();
    let flushed = tokio::time::timeout(Duration::from_secs(5), c.flush()).await;
    assert_eq!(held(&[b.addr()], "mine").await, [Some(1)]);
    writer.abort();
    flushed.expect("still waits, though `mine` is in every zone");
}

/// `flush` waits for what calls that were given up still have to tell the other
/// zones.
#[tokio::test]
async fn flush_waits_for_calls_given_up() {
    let (a, b) = (serve("a"), serve("b"));
    let far = slow(a.addr(), Duration::from_millis(100)).await;
    let c = client(&[far, b.addr()], "b", HOUR).await;
    c.set("n", 1).await.unwrap();
    c.flush().await;
    let call = tokio::time::timeout(Duration::from_millis(20), c.incr("n", 1).into_future());
    call.await.unwrap_err();
    c.flush().await;
    assert_eq!(held(&[a.addr(), b.addr()], "n").await, [Some(2), None]);
}

/// A call whose runtime shuts down under it fails, and does not panic: the
/// process of an application that aborts on one would end so whenever it ends
/// with calls under way.
#[test]
fn a_runtime_that_shuts_down_fails_calls_without_a_panic() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (_servers, addrs) = each(&["a", "b"]);
    let c = runtime.block_on(client(&addrs, "a", HOUR));
    let token = runtime.block_on(win(&c, "l"));
    // What a call finds that is polled last thing.
    let handle = runtime.handle().clone();
    drop(runtime);
    handle.block_on(async {
        let mut batch = Batch::new();
        batch.incr("n", 1);
        assert!(matches!(c.batch(batch).await, Err(Error::Closed)));
        assert!(matches!(c.incr("n", 1).await, Err(Error::Closed)));
        assert!(matches!(c.del("n").await, Err(Error::Closed)));
        let stored = c.set("l", 1).lease(token).await;
        assert!(matches!(stored, Err(Error::Closed)));
        assert!(matches!(c.ping().await, Err(Error::Closed)));
    });
}
