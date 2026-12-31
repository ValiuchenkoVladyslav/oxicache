//! Updates whose answer is lost: what another server is told of them, so that
//! nobody keeps an old value.

mod common;

use std::future::IntoFuture;
use std::time::{Duration, Instant};

use oxicache_client::{Batch, Bucket, Cluster, Error, Expiry, Failover, Lease, LeaseToken};
use oxicache_wire::Op;

use common::{
    Asked, Line, after_one, alike, direct, each, find_key, line, lines, name_at, recorder, until,
    zones,
};

const HOUR: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_millis(100);

fn is_update(op: Op) -> bool {
    use Op::{Del, Expire, GetDel, Set, SetEx, SetXf};
    matches!(op, Set | SetEx | SetXf | Del | GetDel | Expire)
}

/// What was asked since the last time.
fn taken(asked: &Asked) -> Vec<(Op, String)> {
    std::mem::take(&mut asked.lock())
}

/// Two servers of a zone, "hangs" and "takes", of which the first is lost with
/// every request it is sent, and what each was asked; and a key of the first.
async fn two(has_log: bool) -> (Cluster, Asked, Asked, String) {
    let (hangs, asked) = recorder("hangs", "a", has_log, |_| true).await;
    let (takes, told) = recorder("takes", "a", has_log, |_| false).await;
    let c = Cluster::connect([hangs, takes], "t").await.unwrap();
    let key = find_key(|k| c.node_for(k) == "hangs");
    (c, asked, told, key)
}

/// Every call that changes a key once, and which op that is; whether it failed.
async fn change(c: &Cluster, key: &str, op: Op) -> Result<(), Error> {
    let sec = Duration::from_secs(1);
    match op {
        Op::Set => c.set(key, 1).await,
        Op::SetEx => c.set(key, 1).ex(sec).await,
        Op::SetXf => c.set(key, 1).ex(HOUR).early(sec).await,
        Op::Del => c.del(key).await.map(drop),
        Op::GetDel => c.getdel::<i64>(key).await.map(drop),
        Op::Expire => c.expire(key, sec).await.map(drop),
        Op::Persist => c.persist(key).await.map(drop),
        Op::Incr => c.incr(key, 1).await.map(drop),
        Op::Decr => c.decr(key, 1).await.map(drop),
        Op::Add => c.set(key, 1).if_absent().await.map(drop),
        Op::LeaseGet => c.get::<i64>(key).lease(HOUR).await.map(drop),
        Op::LeaseSet => c.set(key, 1).lease(LeaseToken::new(7)).await.map(drop),
        Op::Take => c.take_tokens(&[Bucket::new(key, 1, HOUR)]).await.map(drop),
        other => panic!("{other:?}"),
    }
}

/// The server may have made the change without writing it to the log. The next one
/// is asked for a DEL, which it writes there; a SET could undo what somebody else
/// has set since. Whatever does not make other copies wrong only fails.
#[tokio::test]
async fn an_update_that_was_not_answered_is_deleted_by_the_next_server() {
    for op in [
        Op::Set,
        Op::SetEx,
        Op::SetXf,
        Op::Del,
        Op::GetDel,
        Op::Expire,
        Op::Persist,
        Op::Incr,
        Op::Decr,
        Op::Add,
        Op::LeaseGet,
        Op::LeaseSet,
        Op::Take,
    ] {
        let (c, asked, told, key) = two(true).await;
        let result = change(&c, &key, op).await;
        assert_eq!(taken(&asked), [(op, key.clone())]);
        let deleted = [(Op::Del, key)];
        let told = taken(&told);
        assert_eq!(
            told,
            if is_update(op) { &deleted[..] } else { &[] },
            "{op:?}"
        );
        // What it was to do is done if that was to delete.
        match op {
            Op::Del => result.unwrap(),
            _ => assert!(matches!(result, Err(Error::Closed)), "{op:?}: {result:?}"),
        }
    }
}

/// Without a log no other server can: the one that has the key is asked again,
/// if it is still there.
#[tokio::test]
async fn without_a_log_the_server_itself_deletes_it() {
    let (c, asked, told, key) = two(false).await;
    change(&c, &key, Op::Set).await.unwrap_err();
    assert_eq!(taken(&asked), [(Op::Set, key.clone()), (Op::Del, key)]);
    assert_eq!(taken(&told), []);
}

/// Nor is one without a log of any help to one that has it, as while a cluster is
/// given one: it would tell nobody.
#[tokio::test]
async fn a_server_without_a_log_is_passed_over() {
    let (hangs, asked) = recorder("hangs", "a", true, |op| op == Op::Set).await;
    let (without, too) = recorder("without", "a", false, |_| false).await;
    let c = Cluster::connect([hangs, without], "t").await.unwrap();
    let key = find_key(|k| c.node_for(k) == "hangs");
    change(&c, &key, Op::Set).await.unwrap_err();
    let deleted = [(Op::Set, key.clone()), (Op::Del, key.clone())];
    assert_eq!(taken(&asked), deleted);
    assert_eq!(taken(&too), []);

    let (with, told) = recorder("with", "a", true, |_| false).await;
    let c = Cluster::connect([hangs, without, with], "t").await.unwrap();
    let two = Cluster::connect([without, with], "t").await.unwrap();
    let key = find_key(|k| c.node_for(k) == "hangs" && two.node_for(k) == "without");
    change(&c, &key, Op::Set).await.unwrap_err();
    assert_eq!(taken(&asked), [(Op::Set, key.clone())]);
    assert_eq!(taken(&too), []);
    assert_eq!(taken(&told), [(Op::Del, key)]);
}

/// As is one that is all there is, with a log or without.
#[tokio::test]
async fn the_only_server_is_asked_again() {
    for has_log in [true, false] {
        let (addr, asked) = recorder("only", "a", has_log, |op| op == Op::Set).await;
        let c = Cluster::connect([addr], "t").await.unwrap();
        c.set("k", 1).await.unwrap_err();
        let k = || "k".to_owned();
        assert_eq!(taken(&asked), [(Op::Set, k()), (Op::Del, k())]);
        assert!(!c.live().is_empty());

        let (addr, asked) = recorder("deaf", "a", has_log, |_| true).await;
        let c = Cluster::connect([addr], "t").await.unwrap();
        let start = Instant::now();
        c.del("k").await.unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(5), "it gives up");
        assert_eq!(taken(&asked), [(Op::Del, k()), (Op::Del, k())]);
    }
}

/// The next server may be lost too. Then it is the one after that.
#[tokio::test]
async fn servers_are_asked_until_one_deletes_it() {
    let (first, asked) = recorder("first", "a", true, |_| true).await;
    let (second, too) = recorder("second", "a", true, |_| true).await;
    let (third, told) = recorder("third", "a", true, |_| false).await;
    // The first has it, and the second if there is no first.
    let without = Cluster::connect([second, third], "t").await.unwrap();
    let c = Cluster::connect([first, second, third], "t").await.unwrap();
    let key = find_key(|k| c.node_for(k) == "first" && without.node_for(k) == "second");
    c.set(&key, 1).await.unwrap_err();
    assert_eq!(taken(&asked), [(Op::Set, key.clone())]);
    assert_eq!(taken(&too), [(Op::Del, key.clone())]);
    assert_eq!(taken(&told), [(Op::Del, key)]);
}

/// A batch is an update of each key it changes, and those of a server that did
/// not answer are deleted together.
#[tokio::test]
async fn each_update_of_a_batch_is_made_up_for() {
    let (c, asked, told, _) = two(true).await;
    let keys: Vec<_> = (0..40).map(|i| format!("key:{i}")).collect();
    let mut batch = Batch::new();
    let mut items = Vec::new();
    for key in &keys {
        batch.set(key, 1).unwrap();
        batch.incr(format!("n:{key}"), 1);
        batch.get::<i64>(format!("r:{key}"));
        items.extend([key.clone(), format!("n:{key}"), format!("r:{key}")]);
    }
    let out = c.batch(batch).await.unwrap();
    for (i, item) in items.iter().enumerate() {
        let is_lost = c.node_for(item) == "hangs";
        assert_eq!(out.status(i).is_none(), is_lost, "{item}");
    }
    let on = |name: &str| {
        let of = keys.iter().filter(|k| c.node_for(k) == name);
        of.cloned().collect::<Vec<_>>()
    };
    let only = |asked: &[(Op, String)], op: Op| {
        let of = asked.iter().filter(|(o, _)| *o == op);
        of.map(|(_, k)| k.clone()).collect::<Vec<_>>()
    };
    let (asked, told) = (taken(&asked), taken(&told));
    assert_eq!(only(&asked, Op::Set), on("hangs"));
    assert_eq!(only(&asked, Op::Del), [""; 0]);
    assert_eq!(only(&told, Op::Set), on("takes"));
    assert_eq!(only(&told, Op::Del), on("hangs"));

    // Of nothing but deletes, those are the answers.
    let (c, asked, told, _) = two(true).await;
    let mut batch = Batch::new();
    let slots: Vec<_> = keys.iter().map(|key| batch.del(key)).collect();
    let out = c.batch(batch).await.unwrap();
    assert!(slots.iter().all(|&slot| out.get(slot).unwrap()));
    assert_eq!(taken(&asked).len(), on("hangs").len());
    assert_eq!(taken(&told).len(), keys.len());

    // One server's alone, which is sent as it was built.
    let (c, _asked, told, key) = two(true).await;
    let mut batch = Batch::new();
    let (first, second) = (batch.del(&key), batch.del(&key));
    let out = c.batch(batch).await.unwrap();
    assert!(out.get(first).unwrap() && out.get(second).unwrap());
    assert_eq!(taken(&told), [(Op::Del, key.clone()), (Op::Del, key)]);
}

/// What a server did not confirm is an error in its own slot, of the call only if
/// that was all there was.
#[tokio::test]
async fn what_a_batch_lost_is_told_by_its_slots() {
    let (c, _asked, told, key) = two(true).await;
    let other = find_key(|k| c.node_for(k) == "takes");
    let mut batch = Batch::new();
    let set = batch.set(&key, 1).unwrap();
    let removed = batch.del(&key);
    let kept = batch.set(&other, 1).unwrap();
    let counted = batch.incr(&key, 1);
    let out = c.batch(batch).await.unwrap();
    assert!(matches!(out.get(set), Err(Error::Closed)));
    assert!(matches!(out.get(counted), Err(Error::Closed)));
    assert!(out.get(removed).unwrap());
    out.get(kept).unwrap();
    let of = |op, key: &String| (op, key.clone());
    let expected = [of(Op::Set, &other), of(Op::Del, &key), of(Op::Del, &key)];
    assert_eq!(taken(&told), expected);

    // Alone: no server answered its share.
    let (c, _asked, told, key) = two(true).await;
    let mut batch = Batch::new();
    batch.set(&key, 1).unwrap();
    batch.del(&key);
    let result = c.batch(batch).await;
    assert!(matches!(result, Err(Error::Closed)), "{result:?}");
    assert_eq!(taken(&told), [of(Op::Del, &key), of(Op::Del, &key)]);
}

/// Reads and counters alone have nothing to make up for.
#[tokio::test]
async fn a_batch_without_updates_only_fails() {
    let (c, asked, told, key) = two(true).await;
    let mut batch = Batch::new();
    batch.incr(&key, 1);
    batch.add(&key, 1).unwrap();
    c.batch(batch).await.unwrap_err();
    assert_eq!(taken(&asked).len(), 2);
    assert_eq!(taken(&told), []);
}

/// A caller that gave up, as with a timeout, does not learn what became of its
/// update: it is made up for all the same.
#[tokio::test]
async fn an_update_that_nobody_waits_for_is_made_up_for_too() {
    for is_batch in [false, true] {
        let (_servers, addrs) = each(&["a", "a"]);
        let (vias, sets) = lines(&addrs).await;
        let c = alike(vias).failover(after_one(TICK)).connect().await;
        let c = c.unwrap();
        let key = find_key(|k| c.node_for(k) == name_at(addrs[0]));
        // An old copy that the next server would be left with.
        direct(addrs[1]).await.set(&key, "old").await.unwrap();
        sets[0].send_replace(Line::Hung);
        if is_batch {
            let mut batch = Batch::new();
            batch.set(&key, "new").unwrap();
            let call = tokio::time::timeout(TICK, c.batch(batch));
            call.await.map(drop).unwrap_err();
        } else {
            let call = tokio::time::timeout(TICK, c.set(&key, "new").into_future());
            call.await.unwrap_err();
        }
        sets[0].send_replace(Line::Cut);
        let next = direct(addrs[1]).await;
        let start = Instant::now();
        while next.get::<String>(&key).await.unwrap().is_some() {
            assert!(start.elapsed() < Duration::from_secs(10), "it is not told");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Nor does it matter where the call is dropped: here, by a thread of no runtime.
#[tokio::test]
async fn an_update_dropped_outside_a_runtime_is_made_up_for() {
    let (_servers, addrs) = each(&["a", "a"]);
    let (vias, sets) = lines(&addrs).await;
    let c = alike(vias).failover(after_one(TICK)).connect().await;
    let c = c.unwrap();
    let key = find_key(|k| c.node_for(k) == name_at(addrs[0]));
    let next = direct(addrs[1]).await;
    next.set(&key, "old").await.unwrap();
    sets[0].send_replace(Line::Hung);
    let (of, on) = (key.clone(), c.clone());
    let mut call = Box::pin(async move { on.set(&of, "new").await });
    tokio::time::timeout(TICK, &mut call).await.unwrap_err();
    std::thread::spawn(move || drop(call)).join().unwrap();
    sets[0].send_replace(Line::Cut);
    let start = Instant::now();
    while next.get::<String>(&key).await.unwrap().is_some() {
        assert!(start.elapsed() < Duration::from_secs(10), "it is not told");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A server is who it is in its zone: that another zone has one of the same name
/// makes no difference.
#[tokio::test]
async fn a_namesake_in_the_next_zone_is_another_server() {
    let (hangs, asked) = recorder("s1", "a", true, |_| true).await;
    let (next, told) = recorder("s1", "b", true, |_| false).await;
    let of = zones(&[("a", &[hangs]), ("b", &[next])]);
    let to = alike(of).failover(after_one(HOUR));
    let c = to.connect().await.unwrap();
    change(&c, "k", Op::Set).await.unwrap_err();
    assert_eq!(taken(&asked), [(Op::Set, "k".into())]);
    assert_eq!(taken(&told), [(Op::Del, "k".into())]);
    assert_eq!(c.zone(), "b");
    assert_eq!(c.node_for("k"), "s1");
    change(&c, "k", Op::Set).await.unwrap();
    assert_eq!(taken(&told), [(Op::Set, "k".into())]);
}

/// With the last server of a zone gone, one of the next zone is told.
#[tokio::test]
async fn an_update_lost_with_its_zone_is_made_up_for_in_the_next() {
    let (_servers, addrs) = each(&["a", "b"]);
    let (via, set) = line(addrs[0]).await;
    let of = zones(&[("a", &[via]), ("b", &addrs[1..])]);
    let policy = Failover {
        home_after: Duration::ZERO,
        ..after_one(TICK)
    };
    let c = alike(of).failover(policy).connect().await.unwrap();
    for op in [Op::Set, Op::Del, Op::GetDel, Op::Expire] {
        let next = direct(addrs[1]).await;
        next.set("k", "old").await.unwrap();
        until(|| c.zone() == "a").await;
        set.send_replace(Line::Cut);
        let result = change(&c, "k", op).await;
        assert_eq!(result.is_ok(), op == Op::Del, "{op:?}: {result:?}");
        assert_eq!(c.zone(), "b");
        assert_eq!(next.get::<String>("k").await.unwrap(), None, "{op:?}");
        set.send_replace(Line::Up);
    }
}

/// So it is if it takes more failures to give the zone up than the update met with.
#[tokio::test]
async fn an_update_is_made_up_for_once_its_zone_is_left() {
    let (_servers, addrs) = each(&["a", "a", "b"]);
    let (vias, sets) = lines(&addrs[..2]).await;
    let of = zones(&[("a", &vias), ("b", &addrs[2..])]);
    let policy = Failover {
        failures: Failover::default().failures,
        ..after_one(HOUR)
    };
    let c = alike(of).failover(policy).connect().await.unwrap();
    let next = direct(addrs[2]).await;
    next.set("k", "old").await.unwrap();
    for set in &sets {
        set.send_replace(Line::Cut);
    }
    change(&c, "k", Op::Set).await.unwrap_err();
    assert_eq!(c.zone(), "b");
    assert_eq!(next.get::<String>("k").await.unwrap(), None);
}

/// A server that refuses an update has told what became of it.
#[tokio::test]
async fn what_a_server_refuses_is_not_made_up_for() {
    let (servers, addrs) = each(&["a", "a"]);
    let c = Cluster::connect(&addrs, "t").await.unwrap();
    let key = find_key(|k| c.node_for(k) == servers[0].name);
    let next = direct(addrs[1]).await;
    next.set(&key, 1).await.unwrap();
    // More than the server holds.
    let result = c.set(&key, "x".repeat(4 << 20)).await;
    assert!(matches!(result, Err(Error::Status { .. })), "{result:?}");
    assert_eq!(next.get::<i64>(&key).await.unwrap(), Some(1));
    // Nor what was never sent.
    let result = c.set(&key, "x".repeat(65 << 20)).await;
    assert!(
        matches!(result, Err(Error::RequestTooLarge(_))),
        "{result:?}"
    );
    assert_eq!(next.get::<i64>(&key).await.unwrap(), Some(1));
}

/// A request that its connection never sent is sent again on the next one, but not
/// behind what was asked later, if its caller gave up on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_request_sent_again_undoes_no_later_write() {
    let (_servers, addrs) = each(&["a"]);
    for first in ["set", "batch", "getdel"] {
        let (via, set) = line(addrs[0]).await;
        let c = Cluster::connect([via], "t").await.unwrap();
        c.set("k", "0").await.unwrap();
        set.send_replace(Line::Hung);
        let spawn_set = |key: &'static str, value: String| {
            let c = c.clone();
            tokio::spawn(async move { c.set(key, value).await })
        };
        let sent = || tokio::time::sleep(Duration::from_millis(50));
        // Fills the way, so that the rest stays with the client.
        let stuck = spawn_set("big", "x".repeat(16 << 20));
        sent().await;
        let limit = Duration::from_millis(50);
        match first {
            "set" => {
                let given_up = tokio::time::timeout(limit, c.set("k", "1").into_future()).await;
                given_up.map(drop).unwrap_err();
            }
            "batch" => {
                let mut batch = Batch::new();
                batch.set("k", "1").unwrap();
                let given_up = tokio::time::timeout(limit, c.batch(batch)).await;
                given_up.map(drop).unwrap_err();
            }
            _ => {
                let call = c.getdel::<String>("k").into_future();
                tokio::time::timeout(limit, call)
                    .await
                    .map(drop)
                    .unwrap_err();
            }
        }
        let second = spawn_set("k", "2".into());
        sent().await;
        set.send_replace(Line::Up);
        stuck.await.unwrap().unwrap_err();
        second.await.unwrap().unwrap();
        // The first is deleted, if at all, and never there.
        for _ in 0..20 {
            let got = c.get::<String>("k").await.unwrap();
            assert_ne!(got.as_deref(), Some("1"), "{first}");
            assert_ne!(got.as_deref(), Some("0"), "{first}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// A lease is of the server that gave it: the one that has the key next refuses
/// what is stored with it, and its value stays out.
#[tokio::test]
async fn a_lease_of_another_server_stores_nothing() {
    let (mut servers, addrs) = each(&["a", "a"]);
    let c = alike(&addrs[..]).failover(after_one(HOUR)).connect().await;
    let c = c.unwrap();
    let key = find_key(|k| c.node_for(k) == servers[0].name);
    let Lease::Won(token) = c.get::<i64>(&key).lease(HOUR).await.unwrap() else {
        panic!("nobody else asks");
    };
    servers.remove(0).stop().await;
    while c.live().len() > 1 {
        let _ = c.get::<i64>(&key).await;
    }
    assert!(!c.set(&key, 1).lease(token).await.unwrap());
    assert_eq!(c.get::<i64>(&key).await.unwrap(), None);
    assert_eq!(c.ttl(&key).await.unwrap(), None::<Expiry>);
}
