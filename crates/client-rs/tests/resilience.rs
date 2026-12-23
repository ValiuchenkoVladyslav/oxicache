//! What a client of several servers does about one that fails and comes back:
//! each test is a failure that once went wrong.

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use oxicache_client::{Batch, Cluster, Confirm, Error, Expiry, Failover, Lease, Tcp};
use oxicache_server::Options;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use common::{Served, any, direct, slow, until};

const HOUR: Duration = Duration::from_secs(3600);
const MINUTE: Duration = Duration::from_secs(60);
const RETRY: Duration = Duration::from_millis(100);

fn serve(zone: &str) -> Served {
    serve_at(any(), zone)
}

fn serve_at(addr: SocketAddr, zone: &str) -> Served {
    Served::bind_with(addr, zone, Options::new(b"t".to_vec()))
}

/// A server in each of `zones`.
fn each(zones: &[&str]) -> (Vec<Served>, Vec<SocketAddr>) {
    let servers: Vec<_> = zones.iter().map(|z| serve(z)).collect();
    let addrs = servers.iter().map(Served::addr).collect();
    (servers, addrs)
}

fn builder(addrs: &[SocketAddr], zone: &str, retry: Duration) -> oxicache_client::Builder {
    let failover = Failover {
        failures: NonZeroU32::MIN,
        retry,
    };
    let silence = Duration::from_millis(500);
    Cluster::builder(addrs, move |_, _| Tcp::new("t").silence(silence))
        .zone(zone)
        .failover(failover)
}

async fn client(addrs: &[SocketAddr], zone: &str) -> Cluster {
    builder(addrs, zone, RETRY).connect().await.unwrap()
}

/// What each server holds under `key`, asked directly.
async fn held(addrs: &[SocketAddr], key: &str) -> Vec<Option<String>> {
    let mut held = Vec::new();
    for &addr in addrs {
        held.push(direct(addr).await.get(key).await.unwrap());
    }
    held
}

fn all(value: Option<&str>, n: usize) -> Vec<Option<String>> {
    vec![value.map(Into::into); n]
}

/// A way to a server.
#[derive(Clone, Copy, PartialEq)]
enum Line {
    Up,
    /// Connections are taken, and nothing comes of them.
    Hung,
    /// Every connection is closed at once.
    Cut,
}

/// A way to `to`, and what sets how it is.
async fn line(to: SocketAddr) -> (SocketAddr, watch::Sender<Line>) {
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

/// How long the server at `addr` keeps `key`.
async fn ttl(addr: SocketAddr, key: &str) -> Option<Expiry> {
    direct(addr).await.ttl(key).await.unwrap()
}

/// A zone that started empty sent every lease read to the source.
#[tokio::test]
async fn an_empty_zone_is_filled_from_the_other() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let writer = client(&addrs, "a").await;
    let keys: Vec<_> = (0..60).map(|i| format!("key:{i}")).collect();
    for (i, key) in keys.iter().enumerate() {
        let set = writer.set(key, "v");
        match i % 3 {
            0 => set.await.unwrap(),
            1 => set.ex(HOUR).await.unwrap(),
            _ => set.ex(Duration::from_secs(20)).await.unwrap(),
        }
    }
    writer.flush().await;
    let gone = servers.remove(1).stop().await;
    let _back = serve_at(gone, "b");
    assert_eq!(held(&addrs[1..], &keys[0]).await, [None]);

    let c = client(&addrs, "b").await;
    for key in &keys[..20] {
        match c.get::<String>(key).lease(HOUR).await.unwrap() {
            Lease::Hit(value) => assert_eq!(value, "v"),
            other => panic!("{key} is asked of the source: {other:?}"),
        }
    }
    for key in &keys[20..40] {
        assert_eq!(c.get::<String>(key).await.unwrap().as_deref(), Some("v"));
    }
    let mut batch = Batch::new();
    let slots: Vec<_> = keys[40..].iter().map(|k| batch.get::<String>(k)).collect();
    let out = c.batch(batch).await.unwrap();
    assert!(
        slots
            .iter()
            .all(|&s| out.get(s).unwrap().as_deref() == Some("v"))
    );

    c.flush().await;
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(held(&addrs[1..], key).await, all(Some("v"), 1), "{key}");
        let Some(Expiry::In(left)) = ttl(addrs[1], key).await else {
            panic!("{key}: the copy has no end")
        };
        let most = if i % 3 == 2 { 20 } else { 60 };
        assert!(left <= Duration::from_secs(most), "{key}: {left:?}");
        assert!(left > Duration::from_secs(most - 15), "{key}: {left:?}");
    }
    // What a copy has left is not what the key has.
    assert_eq!(c.ttl(&keys[0]).await.unwrap(), Some(Expiry::Never));
    match c.ttl(&keys[1]).await.unwrap() {
        Some(Expiry::In(left)) => assert!(left > 2 * MINUTE, "{left:?}"),
        other => panic!("{other:?}"),
    }
}

/// Nobody but the home zone keeps a counter: a copy would answer for it once
/// it has changed.
#[tokio::test]
async fn what_may_be_a_counter_is_not_copied() {
    let (_servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "b").await;
    assert_eq!(c.incr("n", 5).await.unwrap(), 5);
    assert_eq!(c.get::<i64>("n").await.unwrap(), Some(5));
    let mut batch = Batch::new();
    let slot = batch.get::<i64>("n");
    let out = c.batch(batch).await.unwrap();
    assert_eq!(out.get(slot).unwrap(), Some(5));
    c.flush().await;
    let in_b = direct(addrs[1]).await;
    assert_eq!(in_b.get::<i64>("n").await.unwrap(), None);

    // Nor does the home zone get one back that would soon be gone, counted on or
    // not: whoever has the lease stores it for good.
    let c = client(&addrs, "a").await;
    c.set("m", 100).await.unwrap();
    c.flush().await;
    direct(addrs[0]).await.del("m").await.unwrap();
    assert_eq!(c.get::<i64>("m").await.unwrap(), Some(100));
    let Lease::Won(token) = c.get::<i64>("m").lease(HOUR).await.unwrap() else {
        panic!("the home zone has it");
    };
    assert!(c.set("m", 100).lease(token).await.unwrap());
    assert_eq!(c.incr("m", 1).await.unwrap(), 101);
    assert_eq!(c.ttl("m").await.unwrap(), Some(Expiry::Never));
}

/// A copy does not take the place of what was written while it was fetched.
#[tokio::test]
async fn a_copy_replaces_nothing() {
    let (_servers, addrs) = each(&["a", "b"]);
    let via = slow(addrs[0], Duration::from_millis(100)).await;
    let c = builder(&[via, addrs[1]], "b", HOUR)
        .connect()
        .await
        .unwrap();
    for change in ["by another", "a set", "a delete"] {
        direct(addrs[0]).await.set("k", "old").await.unwrap();
        let read = tokio::spawn({
            let c = c.clone();
            async move { c.get::<String>("k").await }
        });
        // It has missed in its own zone, and waits for the other.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = match change {
            "by another" => {
                direct(addrs[1]).await.set("k", "new").await.unwrap();
                Some("new")
            }
            "a set" => {
                c.set("k", "new").await.unwrap();
                Some("new")
            }
            _ => {
                c.del("k").await.unwrap();
                None
            }
        };
        let got = read.await.unwrap().unwrap();
        assert_eq!(got.as_deref(), Some("old"), "{change} was not in time");
        c.flush().await;
        assert_eq!(held(&addrs[1..], "k").await, all(now, 1), "{change}");
        c.del("k").await.unwrap();
    }
}

/// Every so often one request was sent to a server that hangs, and waited for
/// as long as it takes to be sure.
#[tokio::test]
async fn no_request_waits_for_a_server_that_is_known_to_hang() {
    let (servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let c = client(&[addrs[0], via], "b").await;
    c.set("k", "v").await.unwrap();
    c.flush().await;
    let Lease::Won(token) = c.get::<String>("leased").lease(HOUR).await.unwrap() else {
        panic!("nobody has it");
    };
    set.send_replace(Line::Hung);
    assert_eq!(c.get::<String>("k").await.unwrap().as_deref(), Some("v"));
    assert_eq!(c.live(), [&*servers[0].name]);
    // Its lease is as good as gone.
    let asked = Instant::now();
    assert!(!c.set("leased", "v").lease(token).await.unwrap());
    assert!(asked.elapsed() < Duration::from_millis(250));

    // Longer than it takes for several pings to fail.
    let start = Instant::now();
    let mut longest = Duration::ZERO;
    while start.elapsed() < Duration::from_secs(2) {
        let asked = Instant::now();
        assert_eq!(c.get::<String>("k").await.unwrap().as_deref(), Some("v"));
        c.set("other", "v").await.unwrap();
        c.del("other").await.unwrap();
        longest = longest.max(asked.elapsed());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(longest < Duration::from_millis(250), "{longest:?}");

    // Nobody asks for anything, and still it is back.
    set.send_replace(Line::Up);
    until(|| c.live().len() == 2).await;
    assert_eq!(c.node_for("k"), servers[1].name);
}

/// The keys of a server that is down went to its neighbours, which kept what
/// they got after it was back.
#[tokio::test]
async fn a_dead_server_s_keys_are_read_by_the_other_zone_s_own_ring() {
    let (mut servers, addrs) = each(&["b", "b", "a", "a", "a"]);
    let c = client(&addrs, "b").await;
    let keys: Vec<_> = (0..60).map(|i| format!("key:{i}")).collect();
    for key in &keys {
        c.set(key, "1").await.unwrap();
    }
    c.flush().await;
    let dying = servers.remove(0);
    let (lost, kept): (Vec<_>, Vec<_>) = keys.iter().partition(|k| c.node_for(k) == dying.name);
    assert!(lost.len() > 5 && kept.len() > 5);
    let gone = dying.stop().await;
    for key in &keys {
        let got = c.get::<String>(key).await.unwrap();
        assert_eq!(got.as_deref(), Some("1"), "{key}");
        assert!(matches!(
            c.get::<String>(key).lease(HOUR).await.unwrap(),
            Lease::Hit(_)
        ));
    }
    for key in &lost {
        assert_eq!(c.node_for(key), c.node_in("a", key).unwrap());
        c.set(key, "2").await.unwrap();
        let got = c.get::<String>(key).await.unwrap();
        assert_eq!(got.as_deref(), Some("2"), "{key}");
    }
    c.flush().await;
    for key in &lost {
        assert_eq!(held(&addrs[1..2], key).await, all(None, 1), "{key}");
    }

    // Back, it has none of them, and neither has the other zone.
    let _back = serve_at(gone, "b");
    until(|| c.live().len() == 5).await;
    c.flush().await;
    for key in &lost {
        assert_eq!(held(&addrs, key).await, all(None, 5), "{key}");
    }
    for key in &kept {
        let got = c.get::<String>(key).await.unwrap();
        assert_eq!(got.as_deref(), Some("1"), "{key}");
    }
}

/// Counters, locks and rate limits go on at home without one of its servers.
#[tokio::test]
async fn at_home_the_neighbours_take_over() {
    let (mut servers, addrs) = each(&["a", "a", "b"]);
    let c = client(&addrs, "b").await;
    let dying = servers.remove(0);
    let mut names = (0..).map(|i| format!("n:{i}"));
    let key = names
        .find(|k| c.node_in("a", k).unwrap() == dying.name)
        .unwrap();
    dying.stop().await;
    // One call finds out.
    c.incr(&key, 1).await.unwrap_err();
    assert_eq!(c.incr(&key, 1).await.unwrap(), 1);
    assert_eq!(c.incr(&key, 1).await.unwrap(), 2);
    assert!(!c.set(&key, "lock").if_absent().await.unwrap());
    assert_eq!(c.get::<i64>(&key).await.unwrap(), Some(2));
}

/// A zone that was cut off kept serving what had been deleted meanwhile, and
/// the others copied it from there.
#[tokio::test]
async fn a_zone_that_was_cut_off_forgets_what_it_missed() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let c = client(&[addrs[0], via], "a").await;
    let in_a = client(&addrs, "a").await;
    let keys = ["del", "set", "expire", "persist", "batch", "leased"];
    for key in keys.iter().chain(&["untouched"]) {
        c.set(key, "old").await.unwrap();
    }
    c.flush().await;
    direct(addrs[0]).await.del("leased").await.unwrap();
    set.send_replace(Line::Cut);
    // That the zone does not confirm it is an error once.
    c.del("del").await.unwrap_err();
    until(|| c.live().len() == 1).await;
    c.set("set", "new").await.unwrap();
    c.expire("expire", HOUR).await.unwrap();
    c.persist("persist").await.unwrap();
    let mut batch = Batch::new();
    batch.del("batch");
    c.batch(batch).await.unwrap();
    match c.get::<String>("leased").lease(HOUR).await.unwrap() {
        Lease::Won(token) => assert!(c.set("leased", "new").lease(token).await.unwrap()),
        other => panic!("{other:?}"),
    }
    c.flush().await;

    // Another client still finds the old one there, and copies it.
    let got = in_a.get::<String>("del").await.unwrap();
    assert_eq!(got.as_deref(), Some("old"));
    in_a.flush().await;
    assert_eq!(held(&addrs, "del").await, all(Some("old"), 2));
    assert_eq!(held(&addrs[1..], "set").await, all(Some("old"), 1));

    set.send_replace(Line::Up);
    until(|| c.live().len() == 2).await;
    c.flush().await;
    for key in keys {
        assert_eq!(held(&addrs, key).await, all(None, 2), "{key}");
    }
    assert_eq!(held(&addrs, "untouched").await, all(Some("old"), 2));
}

/// A call that was given up is not one whose change is forgotten.
#[tokio::test]
async fn what_a_call_that_was_given_up_changed_is_remembered_too() {
    let (_servers, addrs) = each(&["a", "b"]);
    for in_batch in [false, true] {
        let (via, set) = line(addrs[1]).await;
        let c = client(&[addrs[0], via], "b").await;
        c.set("k", "old").await.unwrap();
        c.flush().await;
        set.send_replace(Line::Hung);
        let limit = Duration::from_millis(50);
        if in_batch {
            let mut batch = Batch::new();
            batch.del("k");
            let call = tokio::time::timeout(limit, c.batch(batch));
            assert!(call.await.is_err());
        } else {
            assert!(tokio::time::timeout(limit, c.del("k")).await.is_err());
        }
        until(|| c.live().len() == 1).await;
        assert_eq!(held(&addrs, "k").await, [None, Some("old".into())]);
        set.send_replace(Line::Up);
        until(|| c.live().len() == 2).await;
        c.flush().await;
        assert_eq!(held(&addrs, "k").await, all(None, 2));
    }
}

/// What a server has missed is deleted in every zone, whether it still has it or
/// not; but not what only the home zone decides.
#[tokio::test]
async fn an_empty_server_leaves_locks_and_counters_alone() {
    let (mut servers, addrs) = each(&["a", "b"]);
    let c = client(&addrs, "a").await;
    let gone = servers.remove(1).stop().await;
    let _ = c.del("nothing").await;
    until(|| c.live().len() == 1).await;
    c.set("k", "v").await.unwrap();
    c.set("n", 1i64).await.unwrap();
    assert_eq!(c.incr("n", 1).await.unwrap(), 2);
    assert!(c.set("lock", "me").if_absent().await.unwrap());
    let _back = serve_at(gone, "b");
    until(|| c.live().len() == 2).await;
    c.flush().await;
    assert_eq!(held(&addrs, "k").await, all(None, 2));
    assert_eq!(held(&addrs, "lock").await, [Some("me".into()), None]);
    assert_eq!(c.get::<i64>("n").await.unwrap(), Some(2));
}

/// The other zones do not wait for what the server that is back answers.
#[tokio::test]
async fn every_zone_is_told_at_once() {
    let (_servers, addrs) = each(&["a", "b", "c"]);
    let (via, set) = line(addrs[1]).await;
    let via = slow(via, Duration::from_millis(300)).await;
    let c = client(&[addrs[0], via, addrs[2]], "a").await;
    set.send_replace(Line::Cut);
    let _ = c.del("nothing").await;
    until(|| c.live().len() == 2).await;
    c.set("k", "v").await.unwrap();
    c.flush().await;
    let others = [addrs[0], addrs[2]];
    assert_eq!(held(&others, "k").await, all(Some("v"), 2));
    set.send_replace(Line::Up);
    while held(&others, "k").await != all(None, 2) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // It is not used before it has answered.
    assert_eq!(c.live().len(), 2);
    until(|| c.live().len() == 3).await;
}

/// Where the value that was set has run out there is nothing to delete, and what
/// is there by now is somebody else's.
#[tokio::test]
async fn what_has_run_out_is_not_deleted_elsewhere() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let c = client(&[addrs[0], via], "a").await;
    let keys = ["set", "early", "batch", "leased"];
    for key in keys {
        for of in ["short", "long"] {
            let key = format!("{of}:{key}");
            direct(addrs[1]).await.set(&key, "old").await.unwrap();
        }
    }
    set.send_replace(Line::Cut);
    let _ = c.del("nothing").await;
    until(|| c.live().len() == 1).await;
    let brief = Duration::from_millis(100);
    for (of, ttl) in [("short", brief), ("long", HOUR)] {
        let key = |key| format!("{of}:{key}");
        c.set(&key("set"), "v").ex(ttl).await.unwrap();
        let early = key("early");
        let set = c.set(&early, "v").ex(ttl).early(ttl / 2);
        set.await.unwrap();
        let mut batch = Batch::new();
        batch.set_ex(key("batch"), "v", ttl).unwrap();
        c.batch(batch).await.unwrap();
        let leased = key("leased");
        match c.get::<String>(&leased).lease(HOUR).await.unwrap() {
            Lease::Won(token) => {
                let set = c.set(&leased, "v").ex(ttl).lease(token);
                assert!(set.await.unwrap());
            }
            other => panic!("{other:?}"),
        }
    }
    c.flush().await;
    tokio::time::sleep(2 * brief).await;
    for key in keys {
        for of in ["short", "long"] {
            let key = format!("{of}:{key}");
            direct(addrs[0]).await.set(&key, "new").await.unwrap();
        }
    }
    set.send_replace(Line::Up);
    until(|| c.live().len() == 2).await;
    c.flush().await;
    for key in keys {
        let short = held(&addrs, &format!("short:{key}")).await;
        assert_eq!(short, [Some("new".into()), None], "{key}");
        let long = held(&addrs, &format!("long:{key}")).await;
        assert_eq!(long, all(None, 2), "{key}");
    }
}

/// As long as the server does not answer, the other zones keep what they have,
/// even if the client goes on using it.
#[tokio::test]
async fn nothing_is_deleted_before_the_server_answers() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let to = Cluster::builder([addrs[0], via], |_, _| Tcp::new("t"));
    let c = to.zone("a").failover(None).connect().await.unwrap();
    set.send_replace(Line::Cut);
    c.set("k", "v").await.unwrap();
    c.flush().await;
    // It is asked every second.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(held(&addrs, "k").await, [Some("v".into()), None]);
    set.send_replace(Line::Up);
    while held(&addrs, "k").await != all(None, 2) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// With one zone the neighbours stand in for a server, and neither its old
/// values are read once it is back, nor theirs when it is gone again.
#[tokio::test]
async fn the_servers_of_one_zone_forget_what_they_missed() {
    let (_servers, addrs) = each(&["a", "a"]);
    let (via, set) = line(addrs[0]).await;
    let c = client(&[via, addrs[1]], "a").await;
    let owner = c.live()[0].to_string();
    let mut names = (0..).map(|i| format!("k:{i}"));
    let key = names.find(|k| c.node_for(k) == owner).unwrap();
    let mut batch = Batch::new();
    c.set(&key, "old").await.unwrap();
    set.send_replace(Line::Cut);
    let _ = c.get::<String>(&key).await;
    until(|| c.live().len() == 1).await;
    c.set(&key, "new").await.unwrap();
    batch.get::<String>(&key);
    c.batch(batch).await.unwrap();
    assert_eq!(held(&addrs[1..], &key).await, all(Some("new"), 1));
    set.send_replace(Line::Up);
    until(|| c.live().len() == 2).await;
    c.flush().await;
    assert_eq!(c.get::<String>(&key).await.unwrap(), None);
    assert_eq!(held(&addrs, &key).await, all(None, 2));
}

/// Who cannot repeat what a zone missed can ask to hear of it.
#[tokio::test]
async fn a_change_can_wait_for_as_many_zones_as_are_asked_for() {
    let (mut servers, addrs) = each(&["a", "b", "c"]);
    let connect = |confirm| builder(&addrs, "a", HOUR).confirm(confirm).connect();
    let every = connect(Confirm::All).await.unwrap();
    let two = connect(Confirm::Zones(2)).await.unwrap();
    let three = connect(Confirm::Zones(3)).await.unwrap();
    let four = connect(Confirm::Zones(4)).await.unwrap();
    // Without a flush: it waited for them.
    every.set("k", "1").await.unwrap();
    assert_eq!(held(&addrs, "k").await, all(Some("1"), 3));
    three.set("k", "2").await.unwrap();
    assert_eq!(held(&addrs, "k").await, all(Some("2"), 3));
    assert!(every.del("k").await.unwrap());
    assert!(!every.del("k").await.unwrap());
    let missing = |e: Error| match e {
        Error::Unconfirmed(zones) => zones,
        other => panic!("{other}"),
    };
    assert_eq!(missing(four.set("k", "3").await.unwrap_err()), [""; 0]);

    let gone = servers.remove(1).stop().await;
    for c in [&every, &two, &three] {
        let _ = c.set("found out", "x").await;
        until(|| c.live().len() == 2).await;
    }
    for (c, enough) in [(&every, false), (&two, true), (&three, false)] {
        let check = |what: &str, result: Result<(), Error>| match result {
            Ok(()) => assert!(enough, "{what} said nothing"),
            Err(e) => {
                assert!(!enough, "{what}: {e}");
                assert_eq!(missing(e), ["b"], "{what}");
            }
        };
        check("set", c.set("k", "4").await);
        assert_eq!(held(&[addrs[0], addrs[2]], "k").await, all(Some("4"), 2));
        check("expire", c.expire("k", HOUR).await.map(drop));
        check("persist", c.persist("k").await.map(drop));
        let mut batch = Batch::new();
        batch.set("k", "5").unwrap();
        check("batch", c.batch(batch).await.map(drop));
        check("del", c.del("k").await.map(drop));
        match c.get::<String>("k").lease(HOUR).await.unwrap() {
            Lease::Won(token) => {
                let set = c.set("k", "6").lease(token).await;
                check("lease", set.map(|taken| assert!(taken)));
            }
            other => panic!("{other:?}"),
        }
        // What only one zone decides is not up to the others.
        c.incr("n", 1).await.unwrap();
        c.del("k").await.ok();
    }

    // One that has never said which zone it is in is missed by its address.
    let c = connect(Confirm::All).await.unwrap();
    let zones = missing(c.set("k", "7").await.unwrap_err());
    assert_eq!(zones, [gone.to_string()]);
}

/// Whoever writes all the time gets a server back all the same: there was always
/// more that it had missed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_client_gets_its_server_back() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let c = client(&[addrs[0], via], "a").await;
    set.send_replace(Line::Cut);
    let _ = c.del("nothing").await;
    until(|| c.live().len() == 1).await;
    let writers: Vec<_> = (0..64)
        .map(|w| {
            let c = c.clone();
            tokio::spawn(async move {
                let mut i = 0;
                loop {
                    c.set(&format!("{w}:{i}"), "v").await.unwrap();
                    i += 1;
                }
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(200)).await;
    set.send_replace(Line::Up);
    let start = Instant::now();
    while c.live().len() < 2 && start.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let took = start.elapsed();
    writers.iter().for_each(|w| w.abort());
    assert!(took < Duration::from_secs(2), "{took:?}");
}
