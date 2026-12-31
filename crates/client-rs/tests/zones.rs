//! A cluster of several zones over real servers: which one a client uses, what it
//! sees while zones come and go, and which servers are refused.

mod common;

use std::future::IntoFuture;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use oxicache_client::{Batch, Bucket, Cluster, Error, Expiry, Failover, Lease, LeaseToken, Tcp};
use oxicache_server::Options;
use oxicache_wire::Status;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use common::{
    Line, Served, after_one, alike, any, direct, each, find_key, frame, line, opts, refused,
    scripted, serve_as, serve_at, slow, taking, until, who_is, zones,
};

const HOUR: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_millis(100);
/// How long home has to be up again.
const HOME_AFTER: Duration = Duration::from_millis(400);

/// Drops a server after one failure, and goes home soon.
fn quick() -> Failover {
    Failover {
        home_after: HOME_AFTER,
        ..after_one(TICK)
    }
}

async fn client(of: &[(&str, &[SocketAddr])]) -> Cluster {
    let to = alike(zones(of)).failover(quick());
    to.connect().await.unwrap()
}

/// Call until the client is in `zone`.
async fn until_in(c: &Cluster, zone: &str) {
    let start = Instant::now();
    while c.get::<i64>("nothing").await.is_err() || c.zone() != zone {
        assert!(start.elapsed() < Duration::from_secs(20), "in {}", c.zone());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn win(c: &Cluster, key: &str) -> LeaseToken {
    match c.get::<i64>(key).lease(HOUR).await.unwrap() {
        Lease::Won(token) => token,
        other => panic!("{key}: {other:?}"),
    }
}

/// Nothing is asked of another zone, and no connection made to it.
#[tokio::test]
async fn a_client_uses_no_zone_but_its_home() {
    let (servers, addrs) = each(&["a", "a", "b", "b"]);
    let c = client(&[("a", &addrs[..2]), ("b", &addrs[2..])]).await;
    assert_eq!(c.zone(), "a");
    let mut batch = Batch::new();
    for i in 0..50 {
        let key = format!("key:{i}");
        c.set(&key, i).await.unwrap();
        assert_eq!(c.get(&key).await.unwrap(), Some(i));
        batch.del(&key);
    }
    c.batch(batch).await.unwrap();
    assert_eq!(c.get::<i64>("nothing").await.unwrap(), None);
    tokio::time::sleep(TICK * 3).await;
    let open = servers.iter().map(|s| s.server.open_connections());
    assert_eq!(open.collect::<Vec<_>>(), [1, 1, 0, 0]);
    // It is another client's home, wherever that is listed.
    let to = alike(zones(&[("a", &addrs[..2]), ("b", &addrs[2..])]));
    let other = to.home("b").connect().await.unwrap();
    assert_eq!(other.zone(), "b");
    other.set("k", 1).await.unwrap();
    assert_eq!(c.get::<i64>("k").await.unwrap(), None);
}

/// Home first, and then the others as they are listed, also those that were
/// used before; and home again once that was up for a while.
#[tokio::test]
async fn a_client_turns_to_the_first_zone_that_is_up() {
    let (mut servers, addrs) = each(&["a", "b", "c"]);
    let c = client(&[("a", &addrs[..1]), ("b", &addrs[1..2]), ("c", &addrs[2..])]).await;
    let third = servers.pop().unwrap();
    let second = servers.pop().unwrap();
    let first = servers.pop().unwrap();

    first.stop().await;
    until_in(&c, "b").await;
    c.set("k", 2).await.unwrap();
    second.stop().await;
    until_in(&c, "c").await;
    c.set("k", 3).await.unwrap();
    let second = serve_at(addrs[1], "b");
    tokio::time::sleep(HOME_AFTER * 2).await;
    assert_eq!(
        c.get::<i64>("k").await.unwrap(),
        Some(3),
        "it stays while it can"
    );
    third.stop().await;
    until_in(&c, "b").await;
    assert_eq!(
        c.get::<i64>("k").await.unwrap(),
        None,
        "a server that was empty"
    );

    let start = Instant::now();
    let first = serve_at(addrs[0], "a");
    until_in(&c, "a").await;
    assert!(start.elapsed() >= HOME_AFTER, "{:?}", start.elapsed());
    // The other one is left alone from then on.
    until(|| second.server.open_connections() == 0).await;
    assert_eq!(first.server.open_connections(), 1);
    // And home is what is tried first if both are there.
    first.stop().await;
    until_in(&c, "b").await;
    let _first = serve_at(addrs[0], "a");
    second.stop().await;
    let start = Instant::now();
    until_in(&c, "a").await;
    assert!(start.elapsed() < HOME_AFTER, "{:?}", start.elapsed());
}

/// Whoever finds the last server of a zone gone fails, but whoever comes after
/// waits for the client to be in the next one.
#[tokio::test]
async fn calls_wait_for_the_next_zone() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let far = slow(addrs[1], TICK * 2).await;
    let c = client(&[("a", &addrs[..1]), ("b", &[far])]).await;
    servers.remove(0).stop().await;
    let start = Instant::now();
    c.set("k", 0).await.unwrap_err();
    let calls = (0..20).map(|i| {
        let c = c.clone();
        tokio::spawn(async move {
            match i % 4 {
                0 => c.get::<i64>("nothing").await.map(drop),
                1 => c.set("k", i).await,
                2 => c.incr("n", 1).await.map(drop),
                _ => {
                    let mut batch = Batch::new();
                    batch.incr("n", 1);
                    c.batch(batch).await.map(drop)
                }
            }
        })
    });
    for call in calls.collect::<Vec<_>>() {
        call.await.unwrap().unwrap();
    }
    assert_eq!(c.zone(), "b");
    assert_eq!(c.incr("n", 0).await.unwrap(), 10);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn with_no_zone_up_calls_fail_until_one_is() {
    let (servers, addrs) = each(&["a", "b"]);
    let c = client(&[("a", &addrs[..1]), ("b", &addrs[1..])]).await;
    for server in servers {
        server.stop().await;
    }
    let is_down = async || c.get::<i64>("k").await.is_err();
    let start = Instant::now();
    while start.elapsed() < TICK * 5 {
        assert!(is_down().await);
    }
    let _second = serve_at(addrs[1], "b");
    until_in(&c, "b").await;
    let _first = serve_at(addrs[0], "a");
    until_in(&c, "a").await;
}

/// The one that is back first would get the load of all.
#[tokio::test]
async fn a_client_goes_home_once_half_of_it_is_back() {
    let (mut servers, addrs) = each(&["a", "a", "a", "b"]);
    let c = client(&[("a", &addrs[..3]), ("b", &addrs[3..])]).await;
    for server in servers.drain(..3) {
        server.stop().await;
    }
    until_in(&c, "b").await;
    let _first = serve_at(addrs[0], "a");
    tokio::time::sleep(HOME_AFTER * 3).await;
    c.get::<i64>("k").await.unwrap();
    assert_eq!(c.zone(), "b", "one of three");
    let start = Instant::now();
    let _second = serve_at(addrs[1], "a");
    until_in(&c, "a").await;
    assert!(start.elapsed() >= HOME_AFTER, "{:?}", start.elapsed());
}

/// No call waits for the pings that ask whether home is there, so a server may take
/// as long for them as any may, whichever answers first.
#[tokio::test]
async fn a_client_goes_home_to_servers_that_are_slow() {
    let (_servers, addrs) = each(&["a", "a", "a", "b"]);
    let (mut home, mut sets) = (Vec::new(), Vec::new());
    for (&addr, ms) in addrs.iter().zip([100, 600, 600]) {
        let (via, set) = line(addr).await;
        home.push(slow(via, Duration::from_millis(ms)).await);
        sets.push(set);
    }
    let c = client(&[("a", &home), ("b", &addrs[3..])]).await;
    for (to, zone) in [(Line::Cut, "b"), (Line::Up, "a")] {
        for set in &sets {
            set.send_replace(to);
        }
        until_in(&c, zone).await;
    }
}

/// A zone can be given up before its last servers have to carry it all.
#[tokio::test]
async fn a_zone_can_need_more_than_one_server() {
    let (mut servers, addrs) = each(&["a", "a", "a", "b", "b"]);
    let policy = Failover {
        min_up: NonZeroUsize::new(2).unwrap(),
        ..quick()
    };
    let of = zones(&[("a", &addrs[..3]), ("b", &addrs[3..])]);
    let c = alike(of).failover(policy).connect().await.unwrap();
    servers.remove(0).stop().await;
    while c.live().len() != 2 {
        let _ = c.ping().await;
    }
    until_in(&c, "a").await;
    servers.remove(0).stop().await;
    while c.zone() == "a" {
        let _ = c.ping().await;
    }
    servers.pop().unwrap().stop().await;
    let start = Instant::now();
    while !matches!(c.get::<i64>("k").await, Err(Error::NoZone)) {
        let _ = c.ping().await;
        assert!(start.elapsed() < Duration::from_secs(10));
    }
    let mut batch = Batch::new();
    batch.del("k");
    assert!(matches!(c.batch(batch).await, Err(Error::NoZone)));
    assert!(matches!(c.del("k").await, Err(Error::NoZone)));
    let _back = serve_at(addrs[1], "a");
    until_in(&c, "a").await;
}

/// A client that starts while home is down does so in another zone.
#[tokio::test]
async fn a_client_can_start_away_from_home() {
    let (mut servers, addrs) = each(&["a", "b"]);
    servers.remove(0).stop().await;
    let c = client(&[("a", &addrs[..1]), ("b", &addrs[1..])]).await;
    assert_eq!(c.zone(), "b");
    c.set("k", 1).await.unwrap();
    let _home = serve_at(addrs[0], "a");
    until_in(&c, "a").await;

    let nowhere = [serve_at(any(), "x").stop().await];
    let to = alike(zones(&[("a", &nowhere), ("b", &nowhere)]));
    let err = to.connect().await.unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err:?}");
}

/// One that refuses the token is as good as down, and so is a zone that has no
/// other.
#[tokio::test]
async fn a_client_can_start_away_from_a_home_that_refuses_it() {
    let picky = Served::bind_with(any(), "a", taking("other"));
    let (_servers, addrs) = each(&["b", "c"]);
    let home = [picky.addr()];
    let of = [("a", &home[..]), ("b", &addrs[..1]), ("c", &addrs[1..])];
    let c = client(&of).await;
    assert_eq!(c.zone(), "b");
    c.set("k", 1).await.unwrap();
    // Not if a client is to see what is wrong with a server.
    let strict = alike(zones(&of)).failover(None).connect().await;
    let err = strict.map(drop).unwrap_err();
    assert!(refused(&err, Status::Unauthorized), "{err:?}");

    let addr = picky.stop().await;
    let _home = serve_at(addr, "a");
    until_in(&c, "a").await;
}

/// If no zone is up, waiting may help where servers are down, but not where they
/// refuse the token: so that is the error, the first there was.
#[tokio::test]
async fn a_mistake_says_more_than_a_zone_that_is_down() {
    let picky = Served::bind_with(any(), "b", taking("other"));
    let misplaced = serve_at(any(), "b");
    let down = [serve_at(any(), "a").stop().await];
    let of = zones(&[
        ("a", &down),
        ("b", &[picky.addr()]),
        ("c", &[misplaced.addr()]),
    ]);
    let err = alike(of).connect().await.unwrap_err();
    assert!(refused(&err, Status::Unauthorized), "{err:?}");
}

/// One of another zone than it is listed in is left out, until it is what was said.
#[tokio::test]
async fn a_client_starts_without_a_server_of_another_zone() {
    let (mut servers, addrs) = each(&["a", "b", "b"]);
    let c = client(&[("a", &addrs[..2]), ("b", &addrs[2..])]).await;
    assert_eq!((c.zone(), c.live()), ("a", vec![servers[0].name.clone()]));
    c.set("k", 1).await.unwrap();
    let addr = servers.remove(1).stop().await;
    let _right = serve_at(addr, "a");
    until(|| c.live().len() == 2).await;
}

/// Mistakes in what a client was given are found when it starts, if it cannot do
/// without the server.
#[tokio::test]
async fn a_server_that_is_not_what_was_said_is_refused() {
    let (_servers, addrs) = each(&["a", "b"]);
    let err = async |of: &[(&str, &[SocketAddr])]| {
        let err = alike(zones(of)).connect().await.unwrap_err();
        assert!(matches!(err, Error::Identity(_)), "{err:?}");
        err.to_string()
    };
    let says = |addr| format!("{addr} is in zone \"b\" and not in \"a\"");
    let misplaced = err(&[("a", &addrs[1..])]).await;
    assert!(misplaced.contains(&says(addrs[1])), "{misplaced}");
    // Without a log it cannot.
    let logless = ["a", "b"].map(|z| Served::bind_with(any(), z, Options::new("t")));
    let both = logless.each_ref().map(Served::addr);
    let misplaced = err(&[("a", &both)]).await;
    assert!(misplaced.contains(&says(both[1])), "{misplaced}");
    // Of one zone it need not be said what it is called, but it has to be one.
    let c = Cluster::connect(&addrs[1..], "t").await.unwrap();
    assert_eq!(c.zone(), "b");
    // It would be that of whoever is up first, for each client another.
    let two = Cluster::connect(&addrs, "t").await.unwrap_err();
    assert!(matches!(two, Error::Identity(_)), "{two:?}");

    let mut opts = opts();
    opts.identity.has_log = false;
    let without = Served::bind_as(any(), "without", "a", opts);
    let home = [without.addr(), addrs[0]];
    let down = [serve_at(any(), "b").stop().await];
    let no_log = err(&[("a", &home), ("b", &down)]).await;
    assert!(no_log.contains("no invalidation log"), "{no_log}");
    let c = client(&[("a", &home), ("b", &addrs[1..])]).await;
    assert_eq!(c.zone(), "b", "one that can be started in");
    let alone = Cluster::connect([without.addr()], "t").await.unwrap();
    alone.set("k", 1).await.unwrap();
}

/// A server that comes back as one of another zone is not used any more.
#[tokio::test]
async fn a_server_that_changed_zones_is_not_used() {
    let (mut servers, addrs) = each(&["a", "a", "b"]);
    let c = client(&[("a", &addrs[..2]), ("b", &addrs[2..])]).await;
    let moved = servers.remove(1);
    let key = find_key(|k| c.node_for(k) == moved.name);
    let addr = moved.stop().await;
    let back = serve_at(addr, "b");
    until_in(&c, "a").await;
    let start = Instant::now();
    // Its connection is gone; the call that opens the next finds out.
    while c.set(&key, 1).await.is_err() || c.live().len() != 1 {
        assert!(start.elapsed() < Duration::from_secs(10));
    }
    assert_eq!(c.node_for(&key), servers[0].name);
    let held = direct(back.addr()).await.get::<i64>(&key).await.unwrap();
    assert_eq!(held, None);
    // And is again, once it is what it was.
    let addr = back.stop().await;
    let back = serve_at(addr, "a");
    until(|| c.live().len() == 2).await;
    assert_eq!(c.node_for(&key), back.name);
}

/// Nor is one that comes back without an invalidation log: the other zones would
/// not hear of what it is told to change.
#[tokio::test]
async fn a_server_that_lost_its_log_is_not_used() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let c = client(&[("a", &addrs[..1]), ("b", &addrs[1..])]).await;
    let addr = servers.remove(0).stop().await;
    let mut opts = opts();
    opts.identity.has_log = false;
    let back = Served::bind_with(addr, "a", opts);
    // For no call to fail, which would have it asked again who it is.
    tokio::time::sleep(TICK).await;
    c.set("k", 1).await.unwrap();
    assert_eq!(c.zone(), "b");
    let held = direct(back.addr()).await.get::<i64>("k").await.unwrap();
    assert_eq!(held, None);
}

/// Alone or in a batch, at home or away: a client reads what it wrote, as from a
/// single server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_zone_answers_as_one_server_does() {
    let (mut servers, addrs) = each(&["a", "a", "a", "b", "b"]);
    let (_one, one) = each(&["a"]);
    let alone = Cluster::connect(&one, "t").await.unwrap();
    let c = client(&[("a", &addrs[..3]), ("b", &addrs[3..])]).await;
    for zone in ["a", "b"] {
        assert_eq!(c.zone(), zone);
        let mut checks = tokio::task::JoinSet::new();
        for seed in 1..=4 {
            let (c, alone) = (c.clone(), alone.clone());
            let name = format!("{zone}{seed}");
            checks.spawn(async move { compare(&c, &alone, &name, seed).await });
        }
        while let Some(check) = checks.join_next().await {
            check.unwrap();
        }
        if zone == "a" {
            for server in servers.drain(..3) {
                server.stop().await;
            }
            until_in(&c, "b").await;
        }
    }
}

async fn compare(c: &Cluster, alone: &Cluster, name: &str, seed: u64) {
    let mut rng = seed;
    let mut next = move |n: u64| {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (rng >> 33) % n
    };
    for step in 0..1500 {
        let ops: Vec<_> = (0..if next(3) == 0 { 1 + next(12) } else { 0 })
            .map(|_| (next(9), format!("{name}:{}", next(5)), next(100) as i64))
            .collect();
        if ops.is_empty() {
            let (op, key, value) = (next(9), format!("{name}:{}", next(5)), next(100) as i64);
            let got = single(c, op, &key, value).await;
            let want = single(alone, op, &key, value).await;
            assert_eq!(got, want, "{name} step {step}: op {op} of {key}");
            continue;
        }
        let (got, want) = (batch(c, &ops).await, batch(alone, &ops).await);
        assert_eq!(got, want, "{name} step {step}: {ops:?}");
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

/// A server that is not up when the client connects joins when it is.
#[tokio::test]
async fn a_late_server_joins_when_it_answers() {
    let (mut servers, addrs) = each(&["a", "a"]);
    let late = servers.remove(0).stop().await;
    let c = client(&[("a", &addrs)]).await;
    assert_eq!(c.live().len(), 1);
    let _late = serve_at(late, "a");
    until(|| c.live().len() == 2).await;
    let key = find_key(|k| c.node_for(k) != servers[0].name);
    c.set(&key, 1).await.unwrap();
}

#[tokio::test]
async fn two_servers_of_one_name_are_refused() {
    let (one, two) = (serve_as(any(), "twin", "a"), serve_as(any(), "twin", "a"));
    let both = [one.addr(), two.addr()];
    let err = Cluster::connect(both, "t").await.unwrap_err();
    assert!(matches!(err, Error::Identity(_)), "{err:?}");
    for what in ["twin", &both[0].to_string(), &both[1].to_string()] {
        assert!(err.to_string().contains(what), "{err} without {what}");
    }

    // The others go on without them.
    let other = serve_at(any(), "a");
    let c = client(&[("a", &[both[0], both[1], other.addr()])]).await;
    assert_eq!(c.live(), [&*other.name]);
    c.set("k", 1).await.unwrap();
    assert_eq!(c.get::<i64>("k").await.unwrap(), Some(1));
    // And with one of them, once the other is gone.
    two.stop().await;
    until(|| c.live().len() == 2).await;
    assert_eq!(c.live(), ["twin", &*other.name]);
}

#[tokio::test]
async fn one_server_at_two_addresses_is_connected_to_once_in_use() {
    let server = serve_at(any(), "a");
    let port = server.addr().port();
    let addrs = [format!("127.0.0.1:{port}"), format!("localhost:{port}")];
    let c = Cluster::connect(addrs, "t").await.unwrap();
    assert_eq!(c.live(), [&*server.name]);
    assert_eq!(c.incr("n", 1).await.unwrap(), 1);
    let two = [Bucket::new("x", 1, HOUR), Bucket::new("y", 1, HOUR)];
    assert!(c.take_tokens(&two).await.unwrap().allowed(), "it is one");
}

/// It is all that can be up, however many a zone needs.
#[tokio::test]
async fn one_server_at_two_addresses_is_enough() {
    let server = serve_at(any(), "a");
    let port = server.addr().port();
    let addrs = [format!("127.0.0.1:{port}"), format!("localhost:{port}")];
    let policy = Failover {
        min_up: NonZeroUsize::new(2).unwrap(),
        ..quick()
    };
    let c = alike(addrs).failover(policy).connect().await.unwrap();
    assert_eq!(c.live(), [&*server.name]);
    c.set("k", 1).await.unwrap();
}

/// What works at home is to work in the next zone, so a take needs a route if any
/// zone has several servers.
#[tokio::test]
async fn a_take_needs_a_route_for_the_largest_zone() {
    let (_servers, addrs) = each(&["a", "b", "b"]);
    let c = client(&[("a", &addrs[..1]), ("b", &addrs[1..])]).await;
    let two = [Bucket::new("x", 1, HOUR), Bucket::new("y", 1, HOUR)];
    let refused = c.take_tokens(&two).await;
    assert!(matches!(refused, Err(Error::NoRoute(2))), "{refused:?}");
    assert!(c.take_tokens(&two).route("r").await.unwrap().allowed());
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

    let new = serve_at(any(), "a");
    let c = Cluster::connect([silent, new.addr(), bad], "t")
        .await
        .unwrap();
    assert_eq!(c.live(), [&*new.name]);
}

/// What an HTTP server says reads as an answer longer than any can be. That is
/// the wrong port, as is a server that does not speak the protocol at all.
#[tokio::test]
async fn a_port_of_something_else_is_a_mistake() {
    let without = Served::bind_with(any(), "a", Options::new("t"));
    let http = answers(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
    for with in [&[http][..], &[without.addr(), http]] {
        let c = alike(with).connect().await;
        let err = c.map(drop).unwrap_err();
        let is_it = matches!(err, Error::ResponseTooLarge(_) | Error::InvalidStatus(_));
        assert!(is_it, "{err:?}");
    }
    // But no reason not to use the others, if they have a log.
    let good = serve_at(any(), "a");
    let c = alike([good.addr(), http]).connect().await.unwrap();
    assert_eq!(c.live(), [&*good.name]);
}

/// One limit for all of a connect: a TLS server that never says a word is given up.
#[tokio::test]
async fn a_connect_is_given_up_after_its_limit() {
    let mute = scripted(|socket| async move {
        let _socket = socket;
        std::future::pending::<()>().await;
    })
    .await;
    let limit = Duration::from_millis(200);
    let tls = common::trusting("localhost");
    let start = Instant::now();
    let c = Cluster::builder([mute], move |_, _| {
        Tcp::new("t").tls(tls.clone()).connect_timeout(limit)
    });
    let c = c.connect().await;
    let Err(Error::Io(e)) = c else {
        panic!("it connected")
    };
    assert_eq!(e.kind(), std::io::ErrorKind::TimedOut, "{e}");
    assert!(start.elapsed() >= limit && start.elapsed() < limit * 8);
}

/// However many servers a batch is for, it is one request to who makes it.
#[tokio::test]
async fn a_batch_is_measured_before_it_is_split() {
    let (_servers, addrs) = each(&["a", "a"]);
    let c = client(&[("a", &addrs)]).await;
    let half = "x".repeat(oxicache_wire::MAX_FRAME / 2);
    let mut batch = Batch::new();
    for i in 0..3 {
        batch.set(format!("k{i}"), &half).unwrap();
    }
    let err = c.batch(batch).await.map(drop).unwrap_err();
    assert!(matches!(err, Error::RequestTooLarge(_)), "{err:?}");
}

/// A call whose server turned out to be another finds out who has the key now,
/// which others need too: they do not wait for this caller to go on.
#[tokio::test]
async fn a_moved_call_left_unpolled_holds_up_no_other() {
    let one = serve_as(any(), "left-one", "a");
    let two = serve_as(any(), "left-two", "a");
    // It takes a while to say whether it is there.
    let far = slow(two.addr(), Duration::from_millis(300)).await;
    let c = client(&[("a", &[one.addr(), far])]).await;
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
    let start = Instant::now();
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

/// A call whose runtime shuts down under it fails, and does not panic: the
/// process of an application that aborts on one would end so whenever it ends
/// with calls under way.
#[test]
fn a_runtime_that_shuts_down_fails_calls_without_a_panic() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (_servers, addrs) = each(&["a", "a", "b"]);
    let c = runtime.block_on(client(&[("a", &addrs[..2]), ("b", &addrs[2..])]));
    let token = runtime.block_on(win(&c, "l"));
    // What a call finds that is polled last thing.
    let handle = runtime.handle().clone();
    drop(runtime);
    handle.block_on(async {
        let mut batch = Batch::new();
        batch.incr("n", 1);
        batch.set("n", 1).unwrap();
        assert!(matches!(c.batch(batch).await, Err(Error::Closed)));
        assert!(matches!(c.incr("n", 1).await, Err(Error::Closed)));
        assert!(matches!(c.del("n").await, Err(Error::Closed)));
        let stored = c.set("l", 1).lease(token).await;
        assert!(matches!(stored, Err(Error::Closed)));
        assert!(matches!(c.ping().await, Err(Error::Closed)));
    });
}

/// A runtime that nobody drives between calls, as where each thread has its own.
fn of_a_thread() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_all().build().unwrap()
}

/// A connection is not left with the runtime whose call has made it anew: once
/// that is idle, all others would wait for it for good.
#[test]
fn a_call_from_an_idle_runtime_holds_up_no_other() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = serve_as(any(), "idle", "a");
    let c = runtime.block_on(client(&[("a", &[server.addr()])]));
    let addr = runtime.block_on(server.stop());
    let _server = serve_as(addr, "idle", "a");
    let idle = of_a_thread();
    idle.block_on(until_in(&c, "a"));
    let get = async { tokio::time::timeout(Duration::from_secs(10), c.get::<i64>("k")).await };
    assert_eq!(runtime.block_on(get).expect("held up").unwrap(), None);
}

/// Nor is what a call finds out about the servers, though it was given up.
#[test]
fn a_call_given_up_on_an_idle_runtime_holds_up_no_other() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let one = serve_as(any(), "idle-one", "a");
    let two = serve_as(any(), "idle-two", "a");
    // It takes a while to say whether it is there.
    let far = runtime.block_on(slow(two.addr(), Duration::from_millis(500)));
    let c = runtime.block_on(client(&[("a", &[one.addr(), far])]));
    let key = find_key(|k| c.node_for(k) == "idle-one");
    // Another server at that address, under a name that is taken.
    let addr = runtime.block_on(one.stop());
    let twin = serve_as(addr, "idle-two", "a");
    let idle = of_a_thread();
    idle.block_on(async {
        let ping = tokio::time::timeout(Duration::from_millis(700), c.ping());
        ping.await.expect_err("it was not to be over yet");
    });
    let addr = runtime.block_on(twin.stop());
    let _one = serve_as(addr, "idle-one", "a");
    let back = async { tokio::time::timeout(Duration::from_secs(15), until_in(&c, "a")).await };
    runtime.block_on(back).expect("held up");
    let start = Instant::now();
    while c.node_for(&key) != "idle-one" {
        assert!(start.elapsed() < Duration::from_secs(15), "held up");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The client goes on in the runtime of its callers once that it was made on has
/// ended: one kept for many tests is made in the first.
#[test]
fn a_client_outlives_its_runtime() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = serve_as(any(), "outlived", "a");
    let c = runtime.block_on(client(&[("a", &[server.addr()])]));
    drop(runtime);
    for n in 1..3 {
        assert_eq!(
            of_a_thread()
                .block_on(c.incr("n", 1).into_future())
                .unwrap(),
            n
        );
    }
}

/// `OXICACHE_ZONE` names the home zone where the client is not told: the same list
/// does for clients everywhere. Run by the test after this, with that set.
#[tokio::test]
#[ignore = "needs OXICACHE_ZONE"]
async fn home_is_what_the_environment_says() {
    let (_servers, addrs) = each(&["a", "b"]);
    let of = || zones(&[("a", &addrs[..1]), ("b", &addrs[1..])]);
    let listed = ["a", "b"].contains(&&*std::env::var("OXICACHE_ZONE").unwrap());
    let c = alike(of()).connect().await.unwrap();
    assert_eq!(c.zone(), if listed { "b" } else { "a" });
    let c = alike(of()).home("a").connect().await.unwrap();
    assert_eq!(c.zone(), "a", "what the client is told comes first");
    let c = Cluster::connect(&addrs[..1], "t").await.unwrap();
    assert_eq!(c.zone(), "a");
}

#[test]
fn the_environment_can_name_the_home_zone() {
    for zone in ["b", "elsewhere", ""] {
        let run = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "home_is_what_the_environment_says"])
            .env("OXICACHE_ZONE", zone)
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&run.stdout);
        assert!(run.status.success() && out.contains("1 passed"), "{out}");
    }
}
