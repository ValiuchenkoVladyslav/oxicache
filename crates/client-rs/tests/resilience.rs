//! What a client of several servers does about one that fails and comes back:
//! each test is a failure that once went wrong.

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use oxicache_client::{Batch, Cluster, Confirm, Error, Expiry, Failover, Lease, Tcp};
use oxicache_server::Options;
use oxicache_wire::{self as wire, Op, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};

use common::{Line, Served, any, direct, line, slow, until, who_is};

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

/// The servers at `addrs`, each behind a way of its own.
async fn lines(addrs: &[SocketAddr]) -> (Vec<SocketAddr>, Vec<watch::Sender<Line>>) {
    let (mut vias, mut sets) = (Vec::new(), Vec::new());
    for &addr in addrs {
        let (via, set) = line(addr).await;
        vias.push(via);
        sets.push(set);
    }
    (vias, sets)
}

/// Ask for one key after the other until only `n` servers are used.
async fn find_out(c: &Cluster, n: usize) {
    let mut keys = (0..1000).map(|i| format!("nothing:{i}"));
    while c.live().len() != n {
        let key = keys.next().expect("they are asked");
        let _ = c.get::<String>(key).await;
    }
}

/// A key whose server is the one called `name`.
fn key_of(c: &Cluster, name: &str) -> String {
    let mut keys = (0..).map(|i| format!("key:{i}"));
    keys.find(|k| c.node_for(k) == name).unwrap()
}

/// The first of two servers to come back was told of a delete, and with that it
/// passed for done: the other one kept the old value, and gave it out.
#[tokio::test]
async fn a_delete_reaches_each_of_two_servers_that_missed_it() {
    let (servers, addrs) = each(&["a", "a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let c = client(&vias, "a").await;
    sets[0].send_replace(Line::Cut);
    find_out(&c, 2).await;
    let keys = (0..300).map(|i| format!("key:{i}"));
    let of_second: Vec<_> = keys.filter(|k| c.node_for(k) == servers[1].name).collect();
    sets[0].send_replace(Line::Up);
    until(|| c.live().len() == 3).await;
    // The second stands in for the first with it.
    let key = of_second.iter().find(|k| c.node_for(k) == servers[0].name);
    let key = key.unwrap();

    for (first, last) in [(1, 0), (0, 1)] {
        for &addr in &addrs[..2] {
            direct(addr).await.set(key, "old").await.unwrap();
        }
        sets[0].send_replace(Line::Cut);
        sets[1].send_replace(Line::Cut);
        find_out(&c, 1).await;
        c.del(key).await.unwrap();
        for (back, live) in [(first, 2), (last, 3)] {
            sets[back].send_replace(Line::Up);
            until(|| c.live().len() == live).await;
            c.flush().await;
        }
        assert_eq!(held(&addrs, key).await, all(None, 3), "{first} first");
    }
}

/// What a neighbour did with a key passed for something its own server had seen.
#[tokio::test]
async fn a_server_forgets_what_its_neighbour_changed() {
    let (servers, addrs) = each(&["a", "a", "b"]);
    let (via, set) = line(addrs[0]).await;
    let c = client(&[via, addrs[1], addrs[2]], "a").await;
    let key = &key_of(&c, &servers[0].name);
    for change in ["count", "take", "lock"] {
        direct(addrs[0]).await.set(key, "old").await.unwrap();
        set.send_replace(Line::Cut);
        find_out(&c, 2).await;
        c.set(key, 100).await.unwrap();
        match change {
            "count" => assert_eq!(c.incr(key, 1).await.unwrap(), 101),
            "take" => assert_eq!(c.getdel::<i64>(key).await.unwrap(), Some(100)),
            _ => {
                c.del(key).await.unwrap();
                assert!(c.set(key, 7).if_absent().await.unwrap());
            }
        }
        set.send_replace(Line::Up);
        until(|| c.live().len() == 3).await;
        c.flush().await;
        assert_eq!(held(&addrs, key).await, all(None, 3), "{change}");
    }
}

/// A server was told the last it had missed in one batch, and used with whatever
/// did not fit into that.
#[tokio::test]
async fn a_server_is_told_all_it_has_missed_before_it_is_used() {
    const KEYS: usize = 9000;
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let via = slow(via, Duration::from_millis(500)).await;
    let failover = Failover {
        failures: NonZeroU32::MIN,
        retry: RETRY,
    };
    let tcp = |_: &str, _| Tcp::new("t").silence(Duration::from_millis(2500));
    let c = Cluster::builder([addrs[0], via], tcp)
        .zone("b")
        .failover(failover)
        .connect()
        .await
        .unwrap();
    let mut old = Batch::new();
    for i in 0..KEYS {
        old.set(i.to_string(), 1).unwrap();
    }
    let (in_a, in_b) = (direct(addrs[0]).await, direct(addrs[1]).await);
    in_b.batch(old).await.unwrap();
    set.send_replace(Line::Cut);
    find_out(&c, 1).await;
    c.set("first", 1).await.unwrap();
    set.send_replace(Line::Up);
    // Being told of that one it misses more.
    while in_a.get::<i64>("first").await.unwrap().is_some() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut gone = Batch::new();
    for i in 0..KEYS {
        gone.del(i.to_string());
    }
    c.batch(gone).await.unwrap();
    until(|| c.live().len() == 2).await;
    let mut read = Batch::new();
    let slots: Vec<_> = (0..KEYS).map(|i| read.get::<i64>(i.to_string())).collect();
    let out = c.batch(read).await.unwrap();
    let back = slots.iter().filter(|&&s| out.get(s).unwrap().is_some());
    assert_eq!(back.count(), 0);
}

/// With every server down a read goes to one that may be back, and has not been
/// told anything yet.
#[tokio::test]
async fn a_server_that_is_asked_while_it_is_down_is_told_first() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (vias, sets) = lines(&addrs).await;
    // No ping during the test.
    let c = builder(&vias, "b", MINUTE).connect().await.unwrap();
    for batch in [false, true] {
        direct(addrs[1]).await.set("k", "old").await.unwrap();
        sets[1].send_replace(Line::Cut);
        find_out(&c, 1).await;
        c.del("k").await.unwrap();
        sets[0].send_replace(Line::Cut);
        find_out(&c, 0).await;
        sets[1].send_replace(Line::Up);
        let got = if batch {
            let mut read = Batch::new();
            let slot = read.get::<String>("k");
            c.batch(read).await.unwrap().get(slot).unwrap()
        } else {
            c.get::<String>("k").await.unwrap()
        };
        assert_eq!(got, None, "in a batch: {batch}");
        sets[0].send_replace(Line::Up);
        c.ping().await.unwrap();
        c.flush().await;
    }
}

/// A read that found out about a server that hangs asked it a second time, and
/// waited for that too.
#[tokio::test]
async fn a_read_waits_once_for_a_server_that_hangs() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let silence = Duration::from_secs(2);
    let tcp = move |_: &str, _| Tcp::new("t").silence(silence);
    // One failure is not enough for it to be down.
    let c = Cluster::builder([addrs[0], via], tcp)
        .zone("b")
        .connect()
        .await
        .unwrap();
    c.set("k", "v").await.unwrap();
    c.flush().await;
    set.send_replace(Line::Hung);
    let asked = Instant::now();
    assert_eq!(c.get::<String>("k").await.unwrap().as_deref(), Some("v"));
    let took = asked.elapsed();
    assert!(took >= silence / 2, "it did not hang: {took:?}");
    assert!(took < silence * 2, "{took:?}");
}

/// Two calls that failed one after the other: the second passed for one that
/// had replaced what the first was to delete.
#[tokio::test]
async fn a_delete_is_remembered_after_another_change_that_failed() {
    for batch in [false, true] {
        let (_servers, addrs) = each(&["a", "b"]);
        let (via, set) = line(addrs[0]).await;
        let c = Cluster::builder([via, addrs[1]], |_, _| Tcp::new("t"))
            .zone("a")
            .failover(None)
            .connect()
            .await
            .unwrap();
        c.set("k", "old").await.unwrap();
        c.flush().await;
        set.send_replace(Line::Cut);
        c.del("k").await.unwrap_err();
        if batch {
            let mut take = Batch::new();
            take.getdel::<String>("k");
            c.batch(take).await.unwrap_err();
        } else {
            c.set("k", "lock").if_absent().await.unwrap_err();
        }
        set.send_replace(Line::Up);
        let start = Instant::now();
        while held(&addrs, "k").await != all(None, 2) {
            assert!(start.elapsed() < Duration::from_secs(10), "{batch}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// A neighbour that had stood in for a server, and was down itself when that one
/// came back, kept what it had written in its place for the next time.
#[tokio::test]
async fn a_neighbour_that_goes_down_too_forgets_what_it_stood_in_with() {
    let (servers, addrs) = each(&["a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let c = client(&vias, "a").await;
    let key = &key_of(&c, &servers[0].name);
    sets[0].send_replace(Line::Cut);
    find_out(&c, 1).await;
    c.set(key, "old").await.unwrap();
    sets[1].send_replace(Line::Cut);
    find_out(&c, 0).await;
    for (back, live) in [(0, 1), (1, 2)] {
        sets[back].send_replace(Line::Up);
        until(|| c.live().len() == live).await;
        c.flush().await;
    }
    assert_eq!(held(&addrs, key).await, all(None, 2));
}

/// A neighbour that had stood in for a server was down as well when the key was
/// deleted, came back first, and gave out what it had: only the key's own server
/// was known to have missed the delete.
#[tokio::test]
async fn a_neighbour_that_is_down_too_misses_what_comes_next() {
    let (servers, addrs) = each(&["a", "a", "b"]);
    let (vias, sets) = lines(&addrs).await;
    let c = client(&vias, "a").await;
    let key = &key_of(&c, &servers[0].name);
    sets[0].send_replace(Line::Cut);
    find_out(&c, 2).await;
    c.set(key, "old").await.unwrap();
    c.flush().await;
    assert_eq!(held(&addrs[1..], key).await, all(Some("old"), 2));
    sets[1].send_replace(Line::Cut);
    find_out(&c, 1).await;
    assert!(c.del(key).await.unwrap());
    sets[1].send_replace(Line::Up);
    until(|| c.live().len() == 2).await;
    assert_eq!(c.get::<String>(key).await.unwrap(), None);
}

/// A key that goes to these servers of zone `a`, each while those before it are
/// down.
async fn key_over(names: &[&str]) -> String {
    let mut keys: Vec<_> = (0..10_000).map(|i| format!("key:{i}")).collect();
    for i in 0..names.len() {
        let bind = |name: &&str| Served::bind_as(any(), name, "a", Options::new(b"t".to_vec()));
        let left: Vec<_> = names[i..].iter().map(bind).collect();
        let addrs: Vec<_> = left.iter().map(Served::addr).collect();
        let c = client(&addrs, "a").await;
        keys.retain(|k| c.node_for(k) == names[i]);
    }
    keys.swap_remove(0)
}

/// The names of `servers`.
fn names(servers: &[Served]) -> Vec<&str> {
    servers.iter().map(|s| &*s.name).collect()
}

/// A server that was asked while it was down made up for what it had missed, and
/// with that nobody told the one that had stood in for it.
#[tokio::test]
async fn a_server_that_is_told_first_is_not_the_only_one() {
    let (servers, addrs) = each(&["a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let key = &key_over(&names(&servers)).await;
    for batch in [false, true] {
        // No ping during the test.
        let c = builder(&vias, "a", MINUTE).connect().await.unwrap();
        sets[0].send_replace(Line::Cut);
        find_out(&c, 1).await;
        c.set(key, "old").await.unwrap();
        sets[1].send_replace(Line::Cut);
        find_out(&c, 0).await;
        sets[0].send_replace(Line::Up);
        if batch {
            let mut write = Batch::new();
            write.set(key, "new").unwrap();
            c.batch(write).await.unwrap();
        } else {
            c.set(key, "new").await.unwrap();
        }
        sets[1].send_replace(Line::Up);
        c.ping().await.unwrap();
        c.flush().await;
        let want = [Some("new".into()), None];
        assert_eq!(held(&addrs, key).await, want, "in a batch: {batch}");
    }
}

/// What another client has put there since is not what was missed.
#[tokio::test]
async fn what_a_server_was_told_first_it_is_not_told_again() {
    let (_servers, addrs) = each(&["a"]);
    let (via, set) = line(addrs[0]).await;
    let via = slow(via, Duration::from_millis(300)).await;
    let c = builder(&[via], "a", MINUTE).connect().await.unwrap();
    let other = direct(addrs[0]).await;
    for batch in [false, true] {
        other.set("k", "old").await.unwrap();
        set.send_replace(Line::Cut);
        find_out(&c, 0).await;
        c.del("k").await.unwrap_err();
        set.send_replace(Line::Up);
        let take = tokio::spawn({
            let c = c.clone();
            async move {
                if batch {
                    let mut take = Batch::new();
                    let slot = take.getdel::<String>("k");
                    c.batch(take).await.unwrap().get(slot).unwrap()
                } else {
                    c.getdel::<String>("k").await.unwrap()
                }
            }
        });
        while other.get::<String>("k").await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // It is done, and its answer is on its way.
        tokio::time::sleep(Duration::from_millis(50)).await;
        other.set("k", "other").await.unwrap();
        assert_eq!(take.await.unwrap(), None);
        c.ping().await.unwrap();
        c.flush().await;
        let left = held(&addrs, "k").await;
        assert_eq!(left, all(Some("other"), 1), "in a batch: {batch}");
    }
}

/// With as many confirmations as asked for, a delete did not wait for the zone that
/// alone had the key, and said there was none.
#[tokio::test]
async fn a_delete_finds_what_only_the_home_zone_has() {
    let (_servers, addrs) = each(&["a", "b", "c"]);
    let home = slow(addrs[0], Duration::from_millis(200)).await;
    let c = builder(&[home, addrs[1], addrs[2]], "b", RETRY)
        .confirm(Confirm::Zones(1))
        .connect()
        .await
        .unwrap();
    c.incr("n", 1).await.unwrap();
    assert!(c.del("n").await.unwrap());
    assert!(!c.del("n").await.unwrap());
}

/// With one zone nobody noted that the key's own server had missed what was stored
/// with a lease of its neighbour; nor, if it was back by then, that the neighbour
/// kept it.
#[tokio::test]
async fn a_lease_of_a_neighbour_is_missed_by_the_key_s_own_server() {
    let (servers, addrs) = each(&["a", "a"]);
    let (first, set) = line(addrs[0]).await;
    let second = slow(addrs[1], Duration::from_millis(300)).await;
    let key = &key_over(&names(&servers)).await;
    let c = client(&[first, second], "a").await;
    for back in [false, true] {
        direct(addrs[0]).await.set(key, "old").await.unwrap();
        set.send_replace(Line::Cut);
        find_out(&c, 1).await;
        let Lease::Won(token) = c.get::<String>(key).lease(HOUR).await.unwrap() else {
            panic!("nobody has it");
        };
        let taken = if back {
            let key_there = key.clone();
            let (c, key) = (c.clone(), key.clone());
            let store = tokio::spawn(async move { c.set(&key, "new").lease(token).await.unwrap() });
            while held(&addrs[1..], &key_there).await != all(Some("new"), 1) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            store
        } else {
            tokio::spawn(std::future::ready(
                c.set(key, "new").lease(token).await.unwrap(),
            ))
        };
        set.send_replace(Line::Up);
        until(|| c.live().len() == 2).await;
        assert!(taken.await.unwrap());
        c.flush().await;
        until(|| c.live().len() == 2).await;
        c.flush().await;
        assert_eq!(held(&addrs, key).await, all(None, 2), "back: {back}");
    }
}

/// A copy had all the time the original had when its server was asked, however long
/// the answer took.
#[tokio::test]
async fn a_copy_does_not_outlive_the_original() {
    let (_servers, addrs) = each(&["a", "b"]);
    let delay = Duration::from_millis(400);
    let via = slow(addrs[0], delay).await;
    let c = client(&[via, addrs[1]], "b").await;
    let keys = ["one", "leased", "batch"];
    let original = direct(addrs[0]).await;
    for key in keys {
        let set = original.set(key, "v").ex(Duration::from_secs(20));
        set.await.unwrap();
        match key {
            "one" => _ = c.get::<String>(key).await.unwrap(),
            "leased" => _ = c.get::<String>(key).lease(HOUR).await.unwrap(),
            _ => {
                let mut read = Batch::new();
                read.get::<String>(key);
                c.batch(read).await.unwrap();
            }
        }
        c.flush().await;
        let mut left = Vec::new();
        for &addr in &addrs {
            match ttl(addr, key).await {
                Some(Expiry::In(ttl)) => left.push(ttl),
                other => panic!("{key}: {other:?}"),
            }
        }
        // Counted from the answer on, it would have all of `delay` more. Some
        // milliseconds more it may have: the servers' clock is up to a tick behind,
        // and nobody knows how long the copy itself is on its way.
        assert!(left[1] < left[0] + delay / 2, "{key}: {left:?}");
    }
}

#[tokio::test]
async fn flush_waits_until_a_server_that_is_back_was_told() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[1]).await;
    let via = slow(via, Duration::from_millis(300)).await;
    let c = client(&[addrs[0], via], "a").await;
    direct(addrs[1]).await.set("k", "old").await.unwrap();
    set.send_replace(Line::Cut);
    c.set("k", "new").await.unwrap();
    c.flush().await;
    until(|| c.live().len() == 1).await;
    set.send_replace(Line::Up);
    // It has done it, and its answer is on its way.
    while held(&addrs[1..], "k").await != all(None, 1) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(c.live().len(), 1, "not in time");
    c.flush().await;
    assert_eq!(c.live().len(), 2);
}

/// A server that stood in for another kept what it had, as the delete for it was
/// lost while something newer went to that other: that passed for the last word at
/// both.
#[tokio::test]
async fn what_is_set_meanwhile_does_not_undo_a_delete_that_is_lost() {
    let (servers, addrs) = each(&["a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let key = &key_over(&names(&servers)).await;
    for (own, lost) in [(false, Line::Hung), (false, Line::Cut), (true, Line::Hung)] {
        let c = client(&vias, "a").await;
        sets[0].send_replace(Line::Cut);
        find_out(&c, 1).await;
        c.set(key, "old").await.unwrap();
        sets[1].send_replace(lost);
        let del = own.then(|| {
            let (c, key) = (c.clone(), key.clone());
            tokio::spawn(async move { c.del(&key).await })
        });
        tokio::task::yield_now().await;
        sets[0].send_replace(Line::Up);
        until(|| c.live().contains(&servers[0].name)).await;
        c.set(key, "new").await.unwrap();
        if let Some(del) = del {
            del.await.unwrap().unwrap_err();
        }
        c.flush().await;
        sets[1].send_replace(Line::Up);
        until(|| c.live().len() == 2).await;
        c.flush().await;
        let left = held(&addrs[1..], key).await;
        assert_eq!(left, all(None, 1), "its own: {own}");
        assert_eq!(c.get::<String>(key).await.unwrap().as_deref(), Some("new"));
    }
}

/// A server that stood in for two, whichever of them is back first; and what that
/// one was given since is not deleted with what the other missed.
#[tokio::test]
async fn a_neighbour_that_stood_in_for_two_forgets_it() {
    let (servers, addrs) = each(&["a", "a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let key = &key_over(&names(&servers)).await;
    let c = client(&vias, "a").await;
    for (first, last) in [(0, 1), (1, 0)] {
        sets[0].send_replace(Line::Cut);
        sets[1].send_replace(Line::Cut);
        find_out(&c, 1).await;
        c.set(key, "old").await.unwrap();
        assert_eq!(held(&addrs[2..], key).await, all(Some("old"), 1));
        sets[first].send_replace(Line::Up);
        until(|| c.live().len() == 2).await;
        c.set(key, "new").await.unwrap();
        sets[last].send_replace(Line::Up);
        until(|| c.live().len() == 3).await;
        c.flush().await;
        let kept = (first == 0).then(|| "new".into());
        assert_eq!(held(&addrs, key).await, [kept, None, None], "{first} first");
        c.del(key).await.unwrap();
    }
}

/// Another server at the address has missed nothing of what the one before did.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn another_server_at_the_address_is_no_reason_to_delete_anything() {
    for retry in [RETRY, MINUTE].repeat(10) {
        let (mut servers, addrs) = each(&["a", "b"]);
        let c = builder(&addrs, "a", retry).connect().await.unwrap();
        let gone = servers.remove(1).stop().await;
        find_out(&c, 1).await;
        c.set("k", "v").await.unwrap();
        let name = format!("{}-other", servers[0].name);
        let _other = Served::bind_as(gone, &name, "b", Options::new(b"t".to_vec()));
        until(|| {
            let asks = c.clone();
            tokio::spawn(async move { asks.ping().await });
            c.live().contains(&name)
        })
        .await;
        c.flush().await;
        assert_eq!(held(&addrs[..1], "k").await, all(Some("v"), 1));
    }
}

/// What a scripted server is asked next.
async fn asked(socket: &mut TcpStream) -> Option<Op> {
    let mut header = [0; wire::HEADER_LEN];
    socket.read_exact(&mut header).await.ok()?;
    let (op, len) = wire::decode_header(&header);
    socket.read_exact(&mut vec![0; len]).await.ok()?;
    Op::from_u8(op)
}

async fn answer(socket: &mut TcpStream, op: Op) {
    let frame = match op {
        Op::Auth => who_is("a-0", "a", 1),
        Op::Get => wire::encode_header(Status::NotFound as u8, 0).to_vec(),
        _ => wire::encode_header(Status::Ok as u8, 0).to_vec(),
    };
    socket.write_all(&frame).await.unwrap();
}

/// The answer to something else put a server back into use while it was told what
/// it had missed. That was lost, and nobody told it again: it kept its old values
/// for good.
#[tokio::test]
async fn a_server_that_is_used_before_it_was_told_is_told_again() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (pinged, close, told) = (Notify::new(), Notify::new(), Notify::new());
    let server = async {
        // Gone with the first write.
        let (mut socket, _) = listener.accept().await.unwrap();
        while let Some(op) = asked(&mut socket).await.filter(|&op| op != Op::Set) {
            answer(&mut socket, op).await;
        }
        drop(socket);
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(asked(&mut socket).await, Some(Op::Auth));
        answer(&mut socket, Op::Auth).await;
        assert_eq!(asked(&mut socket).await, Some(Op::Ping));
        pinged.notify_one();
        assert_eq!(asked(&mut socket).await, Some(Op::Get));
        answer(&mut socket, Op::Ping).await;
        // What it has missed, which is lost.
        assert_eq!(asked(&mut socket).await, Some(Op::Batch));
        answer(&mut socket, Op::Get).await;
        close.notified().await;
        drop(socket);
        let (mut socket, _) = listener.accept().await.unwrap();
        while let Some(op) = asked(&mut socket).await.filter(|&op| op != Op::Batch) {
            answer(&mut socket, op).await;
        }
        told.notify_one();
        std::future::pending::<()>().await;
    };
    let test = async {
        let c = client(&[addr], "a").await;
        c.set("k", "new").await.unwrap_err();
        assert!(c.live().is_empty());
        pinged.notified().await;
        assert_eq!(c.get::<String>("other").await.unwrap(), None);
        assert_eq!(c.live(), ["a-0"]);
        close.notify_one();
        let told = tokio::time::timeout(Duration::from_secs(10), told.notified());
        told.await.expect("nobody tells it again");
    };
    tokio::select! {
        () = server => {}
        () = test => {}
    }
}
