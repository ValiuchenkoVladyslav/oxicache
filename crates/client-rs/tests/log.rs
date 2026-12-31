//! Zones whose servers share an invalidation log, and clients of them: that no
//! server keeps a value that the data has moved on from, whatever fails.

mod common;

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use oxicache_client::{Cluster, Failover, Lease, Tcp};
use oxicache_server::log::memory::Broker as Memory;
use oxicache_server::log::{Broker, Following, RETENTION, Settings, Starting};
use oxicache_server::{Cache, Options};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;

use common::{Line, Served, after_one, any, direct, find_key, lines, zones};

const HOUR: Duration = Duration::from_secs(3600);
const TICK: Duration = Duration::from_millis(100);

/// A server that takes part in a log.
struct Logged {
    served: Served,
    following: Following,
}

impl Logged {
    fn start(broker: &Memory, name: &str, zone: &str) -> Self {
        Self::taking("t", broker, name, zone)
    }

    /// One that takes that token.
    fn taking(token: &str, broker: &Memory, name: &str, zone: &str) -> Self {
        let n = |n: usize| n.try_into().unwrap();
        let cache = Arc::new(Cache::new(n(4 << 20), n(2)));
        let settings = Settings {
            broker: Broker::Memory(broker.clone()),
            prefix: "t".into(),
            replicas: 1,
            queue: 1 << 20,
            retention: RETENTION,
        };
        let starting = Starting::new(settings, name, zone).unwrap();
        let following = starting.follow(&cache, None).unwrap();
        let opts = Options::new(token).log(Some(following.log()));
        let served = Served::bind(any(), name, zone, opts, cache);
        following.back();
        Self { served, following }
    }
}

/// How the servers of two zones are called and where they are.
const SERVERS: [(&str, &str); 5] = [
    ("a-0", "a"),
    ("a-1", "a"),
    ("a-2", "a"),
    ("b-0", "b"),
    ("b-1", "b"),
];

/// Wait until every server has `want` under `key`, asked directly.
async fn until_all_have<T>(servers: &[Logged], key: &str, want: Option<T>)
where
    T: DeserializeOwned + PartialEq + Debug,
{
    let start = Instant::now();
    for server in servers {
        let c = direct(server.served.addr()).await;
        while c.get::<T>(key).await.unwrap() != want {
            assert!(start.elapsed() < Duration::from_secs(10), "{want:?}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_in_one_zone_reaches_the_others() {
    let broker = Memory::new();
    let servers = [("a-0", "a"), ("b-0", "b")].map(|(n, z)| Logged::start(&broker, n, z));
    let addrs = [0, 1].map(|i| [servers[i].served.addr()]);
    let mut clients = Vec::new();
    for home in ["a", "b"] {
        let to = common::alike(zones(&[("a", &addrs[0]), ("b", &addrs[1])]));
        clients.push(to.home(home).connect().await.unwrap());
    }
    let [a, b] = &clients[..] else { unreachable!() };
    // What was only read leaves the other zone's copy alone.
    for c in [a, b] {
        let Lease::Won(token) = c.get::<String>("k").lease(HOUR).await.unwrap() else {
            panic!("it is another zone's");
        };
        assert!(c.set("k", "1").lease(token).await.unwrap());
    }
    until_all_have(&servers, "k", Some("1".to_string())).await;
    tokio::time::sleep(TICK).await;
    until_all_have(&servers, "k", Some("1".to_string())).await;
    // What was changed does not.
    a.set("k", "2").await.unwrap();
    until_all_have::<String>(&servers[1..], "k", None).await;
    assert_eq!(a.get::<String>("k").await.unwrap().unwrap(), "2");
    b.del("k").await.unwrap();
    until_all_have::<String>(&servers, "k", None).await;
    // Counters are each zone's own, until one is deleted.
    for (c, by) in [(a, 5), (b, 7)] {
        assert_eq!(c.incr("n", by).await.unwrap(), by);
    }
    tokio::time::sleep(TICK).await;
    assert_eq!(a.incr("n", 0).await.unwrap(), 5);
    a.del("n").await.unwrap();
    until_all_have::<i64>(&servers, "n", None).await;
}

/// One client is refused by a server that another one goes on using, so they change
/// a key at different servers. Neither reads what the other has replaced, nor
/// stores what it read before that. What is counted, each counts for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_of_different_servers_read_no_old_value() {
    let broker = Memory::new();
    let servers = [("a-0", "t"), ("a-1", "other")]
        .map(|(name, token)| Logged::taking(token, &broker, name, "a"));
    let addrs = servers.each_ref().map(|s| s.served.addr());
    let all = Cluster::builder(addrs, move |_, port| {
        Tcp::new(if port == addrs[1].port() {
            "other"
        } else {
            "t"
        })
    });
    let all = all.connect().await.unwrap();
    let some = Cluster::connect(addrs, "t").await.unwrap();
    assert_eq!((all.live().len(), some.live().len()), (2, 1));
    let key = find_key(|k| all.node_for(k) == "a-1");
    let is_gone = async |c: &Cluster, key: &str| {
        let start = Instant::now();
        while c.get::<i64>(key).await.unwrap().is_some() {
            assert!(start.elapsed() < Duration::from_secs(10), "{key}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    all.set(&key, 1).await.unwrap();
    some.set(&key, 2).await.unwrap();
    is_gone(&all, &key).await;
    all.set(&key, 3).await.unwrap();
    is_gone(&some, &key).await;

    let Lease::Won(token) = some.get::<i64>(&key).lease(HOUR).await.unwrap() else {
        panic!("it is gone");
    };
    some.set("last", 1).await.unwrap();
    all.set(&key, 4).await.unwrap();
    let start = Instant::now();
    while servers[1].following.log().queued() > 0 {
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    all.del("last").await.unwrap();
    is_gone(&some, "last").await;
    // That is after it in the log.
    assert!(!some.set(&key, 3).lease(token).await.unwrap());
    assert_eq!(all.get(&key).await.unwrap(), Some(4));

    let count = find_key(|k| all.node_for(k) == "a-1" && k != key);
    let lock = find_key(|k| all.node_for(k) == "a-1" && k != key && k != count);
    for c in [&all, &some] {
        assert_eq!(c.incr(&count, 1).await.unwrap(), 1);
        assert!(c.set(&lock, 1).if_absent().await.unwrap(), "both have it");
    }
}

/// Readers fill the cache from the data, and writers change that and delete the
/// key, while servers and the log are cut off, hang and come back, a whole zone
/// now and then. After that, no server has a value other than the last.
///
/// It goes faster than clients can keep up with: now and then one finds no zone up,
/// and a delete fails. It is repeated then, as whoever calls has to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_server_keeps_an_old_value() {
    const KEYS: u64 = 200;
    let broker = Memory::new();
    let servers = SERVERS.map(|(name, zone)| Logged::start(&broker, name, zone));
    let addrs = servers.each_ref().map(|s| s.served.addr());
    let (vias, sets) = lines(&addrs).await;
    let policy = Failover {
        home_after: TICK * 2,
        ..after_one(TICK)
    };
    let mut clients = Vec::new();
    for home in ["a", "a", "b", "b"] {
        let of = zones(&[("a", &vias[..3]), ("b", &vias[3..])]);
        let to = Cluster::builder(of, |_, _| Tcp::new("t").silence(TICK * 3));
        clients.push(to.home(home).failover(policy).connect().await.unwrap());
    }

    let data: Arc<Mutex<HashMap<String, u64>>> = Arc::default();
    let is_over = Arc::new(AtomicBool::new(false));
    let counts = Arc::new([const { AtomicU64::new(0) }; 4]);
    let mut tasks = tokio::task::JoinSet::new();
    for (i, c) in clients.iter().enumerate() {
        for n in 0..8u64 {
            let (c, data) = (c.clone(), data.clone());
            let (is_over, counts) = (is_over.clone(), counts.clone());
            tasks.spawn(async move {
                let mut rng = Rng(i as u64 * 100 + n + 1);
                while !is_over.load(Relaxed) {
                    let key = format!("key:{}", rng.below(KEYS));
                    if n == 0 {
                        *data.lock().entry(key.clone()).or_default() += 1;
                        while c.del(&key).await.is_err() {
                            counts[1].fetch_add(1, Relaxed);
                            tokio::time::sleep(TICK).await;
                        }
                        counts[0].fetch_add(1, Relaxed);
                        tokio::time::sleep(Duration::from_micros(rng.below(2000))).await;
                        continue;
                    }
                    let Ok(got) = c.get::<u64>(&key).lease(HOUR).await else {
                        continue;
                    };
                    if let Lease::Won(token) = got {
                        let read = data.lock().get(&key).copied().unwrap_or_default();
                        // Whatever happens in between is not to be undone.
                        tokio::time::sleep(Duration::from_micros(rng.below(3000))).await;
                        let stored = c.set(&key, read).lease(token).await;
                        counts[2 + usize::from(!matches!(stored, Ok(true)))].fetch_add(1, Relaxed);
                    } else {
                        tokio::time::sleep(Duration::from_micros(rng.below(500))).await;
                    }
                }
            });
        }
    }

    let mut rng = Rng(99);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(6) {
        tokio::time::sleep(Duration::from_millis(20 + rng.below(80))).await;
        let to = [Line::Up, Line::Hung, Line::Cut][rng.below(3) as usize];
        match rng.below(10) {
            0 => broker.set_down(true),
            1 | 2 => broker.set_down(false),
            // A whole zone, with the other one up.
            3 => {
                let (down, up) = [(0..3, 3..5), (3..5, 0..3)][rng.below(2) as usize].clone();
                up.for_each(|i| sets[i].send_modify(|l| *l = Line::Up));
                down.for_each(|i| sets[i].send_modify(|l| *l = to));
            }
            // A server, but not the last one there is.
            _ => {
                let i = rng.below(5) as usize;
                let up = |i: usize| *sets[i].borrow() == Line::Up;
                if to == Line::Up || (0..5).any(|other| other != i && up(other)) {
                    sets[i].send_replace(to);
                }
            }
        }
    }
    is_over.store(true, Relaxed);
    sets.iter()
        .for_each(|set| set.send_modify(|l| *l = Line::Up));
    broker.set_down(false);
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }
    let counts = counts.each_ref().map(|n| n.load(Relaxed));
    let [deleted, failed, stored, refused] = counts;
    println!("deleted {deleted}, failed {failed}, stored {stored}, refused {refused}");
    assert!(deleted > 500 && stored > 500, "{counts:?}");
    assert!(failed * 100 < deleted, "there was nearly always a server");

    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let mut old = Vec::new();
        let queued = servers.iter().map(|s| s.following.log().queued());
        let queued: usize = queued.sum();
        for (server, (name, _)) in servers.iter().zip(SERVERS) {
            let c = direct(server.served.addr()).await;
            for i in 0..KEYS {
                let key = format!("key:{i}");
                let want = data.lock().get(&key).copied().unwrap_or_default();
                let got = c.get::<u64>(&key).await.unwrap();
                if got.is_some_and(|got| got != want) {
                    old.push(format!("{name}: {key} is {got:?} and not {want}"));
                }
            }
        }
        if old.is_empty() && queued == 0 {
            break;
        }
        assert!(Instant::now() < end, "{queued} queued, {old:#?}");
        tokio::time::sleep(TICK).await;
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}
