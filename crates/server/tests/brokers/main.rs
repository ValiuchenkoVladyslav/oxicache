//! The invalidation log on real brokers, while these and the connections to
//! them fail. Not run unless asked for, as they need the brokers' programs:
//!
//! ```sh
//! NATS_SERVER=…/nats-server KAFKA_HOME=…/kafka cargo test -p oxicache-server --test brokers -- --ignored
//! ```

mod cluster;
mod whole;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cluster::{Cluster, Kind, PASSWORD, Secured, USER, Way};
use oxicache_core::Cache;
use oxicache_server::log::{
    self, Broker, Error, Following, Login, Marks, Sasl, Settings, Starting,
};

/// Stays in every cache, unless it is emptied.
const WITNESS: &[u8] = b"witness";

fn settings(brokers: &Cluster, way: Way) -> Settings {
    let at = log::Cluster {
        servers: brokers.servers(way),
        tls: None,
        login: None,
    };
    Settings {
        broker: match brokers.kind() {
            Kind::Nats => Broker::Nats(at),
            Kind::Kafka => Broker::Kafka(at),
        },
        prefix: "t".into(),
        replicas: brokers.len(),
        queue: 64 << 20,
        retention: log::RETENTION,
    }
}

fn cache() -> Arc<Cache> {
    let n = |n| NonZeroUsize::new(n).unwrap();
    // Nothing is to be evicted: what is gone was deleted.
    Arc::new(Cache::new(n(256 << 20), n(4)))
}

/// The server `name` of zone z1.
fn starting(settings: Settings, name: &str) -> Starting {
    Starting::new(settings, name, "z1").unwrap()
}

/// A server without its front ends.
struct Server {
    cache: Arc<Cache>,
    following: Following,
}

impl Server {
    fn start(settings: Settings, name: &str, zone: &str) -> Self {
        let cache = cache();
        cache.set(WITNESS, b"").unwrap();
        let starting = Starting::new(settings, name, zone).unwrap();
        assert!(starting.check(None).unwrap().is_none());
        let following = starting.follow(&cache, None).unwrap();
        following.back();
        Self { cache, following }
    }

    /// Update `key`, which `others` have an old value of.
    fn update(&self, key: &str, others: &[&Self]) {
        for o in others {
            o.cache.set(key.as_bytes(), b"old").unwrap();
        }
        self.cache.set(key.as_bytes(), b"new").unwrap();
        self.following.log().changed(key.as_bytes());
    }

    fn has(&self, key: &str) -> bool {
        self.cache.get(key.as_bytes()).is_some()
    }

    /// Leave, and return the note to come back with.
    fn leave(self) -> Vec<u8> {
        assert!(self.following.away());
        self.following.finish()
    }
}

#[track_caller]
fn within(long: Duration, what: &str, f: impl Fn() -> bool) {
    let end = Instant::now() + long;
    while !f() {
        assert!(Instant::now() < end, "not within {long:?}: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[track_caller]
fn soon(what: &str, f: impl Fn() -> bool) {
    within(Duration::from_secs(30), what, f);
}

/// A key set at each of `servers` is gone from the others: they are connected.
fn connected(servers: &[&Server], round: &str) {
    for (i, s) in servers.iter().enumerate() {
        let others: Vec<&Server> = servers
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(_, s)| *s)
            .collect();
        let key = format!("connected {round} {i}");
        s.update(&key, &others);
        soon("connected", || others.iter().all(|o| !o.has(&key)));
    }
}

/// Three servers in two zones update keys all the while that `fail` has brokers
/// and connections fail. Afterwards no old value is left.
fn nothing_is_missed(kind: Kind) {
    let mut brokers = Cluster::start::<3>(kind, &format!("faults-{kind:?}"), Secured::default());
    let servers = [
        ("a", "z1", Way::A),
        ("b", "z1", Way::B),
        // Called as another is in its own zone, which must not matter.
        ("a", "z2", Way::B),
    ]
    .map(|(name, zone, way)| Server::start(settings(&brokers, way), name, zone));
    let [a, b, c] = &servers;
    connected(&[a, b, c], "at first");
    // As many keys and as long ones as go into a message, and more.
    let long = (0..20).map(|i| format!("{i:0>65535}"));
    let keys: Vec<_> = long
        .chain((0..20_000).map(|i| format!("early{i}")))
        .collect();
    keys.iter().for_each(|key| a.update(key, &[b, c]));
    soon("all are gone", || {
        !keys.iter().any(|k| b.has(k) || c.has(k))
    });
    if kind == Kind::Kafka {
        // Have it compact what there is now, not in an hour.
        for log in ["t-general", "t-zone-z1", "t-state-z1"] {
            brokers.kafka_tool(
                "kafka-configs.sh",
                &[
                    "--alter",
                    "--topic",
                    log,
                    "--add-config",
                    "segment.ms=1000,min.cleanable.dirty.ratio=0.01",
                ],
            );
        }
    }
    let done = std::sync::atomic::AtomicBool::new(false);
    let written = std::thread::scope(|s| {
        let writer = s.spawn(|| {
            let mut n = 0;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                for _ in 0..20 {
                    let (by, others) = match n % 3 {
                        0 => (a, [b, c]),
                        1 => (b, [a, c]),
                        _ => (c, [a, b]),
                    };
                    by.update(&format!("k{n}"), &others);
                    // And one that is updated over and over, for compaction.
                    let log = by.following.log();
                    log.changed(format!("again{}", n % 100).as_bytes());
                    n += 1;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            n
        });
        let pause = |ms| std::thread::sleep(Duration::from_millis(ms));
        for way in [Way::A, Way::B, Way::B, Way::A] {
            pause(700);
            brokers.cut(way);
        }
        for i in 0..3 {
            pause(500);
            brokers.freeze(i, Duration::from_secs(3));
        }
        for i in 0..3 {
            pause(500);
            brokers.kill(i);
            pause(3_000);
            brokers.start_one(i);
            brokers.wait(i);
            pause(3_000);
        }
        brokers.kill_all();
        pause(1_000);
        brokers.start_all();
        pause(2_000);
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap()
    });
    let new = |n: usize, s: usize| n % 3 == s;
    within(Duration::from_secs(60), "all are read", || {
        // The last ones first: they are the last to go.
        (0..written).rev().all(|n| {
            let key = format!("k{n}");
            servers
                .iter()
                .enumerate()
                .all(|(i, s)| s.has(&key) == new(n, i))
        })
    });
    for s in &servers {
        assert!(s.cache.get(WITNESS).is_some(), "emptied");
    }
    println!("{kind:?}: {} deliveries, none missed", 2 * written);
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn nothing_is_missed_on_nats() {
    nothing_is_missed(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn nothing_is_missed_on_kafka() {
    nothing_is_missed(Kind::Kafka);
}

/// All brokers come back with older disks, which have none of the last entries.
/// What is written then is read, though its numbers were read before.
fn older_disks(kind: Kind) {
    let mut brokers = Cluster::start::<1>(kind, &format!("older-{kind:?}"), Secured::default());
    let a = Server::start(settings(&brokers, Way::A), "a", "z1");
    let b = Server::start(settings(&brokers, Way::B), "b", "z1");
    connected(&[&a, &b], "at first");
    brokers.keep();
    connected(&[&a, &b], "with the disks that are kept");
    for i in 0..50 {
        let key = format!("lost{i}");
        a.update(&key, &[&b]);
        soon("read before it is lost", || !b.has(&key));
    }
    // Nobody is there to read what is written first.
    brokers.close(Way::B, true);
    brokers.go_back();
    for i in 0..100 {
        let key = format!("new{i}");
        a.update(&key, &[&b]);
        // Each on its own, for as many numbers as there were.
        std::thread::sleep(Duration::from_millis(20));
    }
    soon("written", || a.following.log().queued() == 0);
    assert!(b.has("new0"));
    brokers.close(Way::B, false);
    soon("read", || (0..100).all(|i| !b.has(&format!("new{i}"))));
    assert!(a.has("witness") && b.has("witness"), "emptied");

    // A server that was away while that happened cannot know what it missed.
    brokers.keep();
    connected(&[&a, &b], "again");
    let note = b.leave();
    brokers.go_back();
    let start = starting(settings(&brokers, Way::B), "b");
    assert!(start.check(Some(&note)).unwrap().is_none());
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn older_disks_of_nats() {
    older_disks(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn older_disks_of_kafka() {
    older_disks(Kind::Kafka);
}

/// Entries expire before a server read them: while it is away, and while it is cut
/// off.
fn expiry(kind: Kind) {
    let brokers = Cluster::start::<1>(kind, &format!("expiry-{kind:?}"), Secured::default());
    let short = |way| Settings {
        retention: Duration::from_secs(6),
        ..settings(&brokers, way)
    };
    let a = Server::start(short(Way::A), "a", "z1");
    let b = Server::start(short(Way::B), "b", "z1");
    let c = Server::start(short(Way::B), "c", "z1");
    connected(&[&a, &b, &c], "at first");
    // Servers that read everything have missed nothing, however old it is.
    std::thread::sleep(Duration::from_secs(10));
    assert!(b.has("witness") && c.has("witness"));

    let note = c.leave();
    brokers.close(Way::B, true);
    a.update("k", &[&b]);
    std::thread::sleep(Duration::from_secs(10));
    assert!(b.has("witness") && b.has("k"));
    brokers.close(Way::B, false);
    soon("emptied", || !b.has("witness") && !b.has("k"));
    let start = starting(short(Way::B), "c");
    assert!(start.check(Some(&note)).unwrap().is_none());
    connected(&[&a, &b], "after that");

    // Nobody waits for one that never returns, but for clients of one that is back:
    // a minute.
    let waited = Duration::from_secs(90);
    within(waited, "fills are not logged", || {
        !a.following.log().logs_fills()
    });
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn expiry_on_nats() {
    expiry(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn expiry_on_kafka() {
    expiry(Kind::Kafka);
}

/// What somebody else writes to a log keeps nobody from reading the rest, compressed
/// as it may be: no server writes that.
#[test]
#[ignore = "needs KAFKA_HOME"]
fn a_compressed_batch_in_kafka_is_ignored() {
    let brokers = Cluster::start::<1>(Kind::Kafka, "compressed", Secured::default());
    let a = Server::start(settings(&brokers, Way::A), "a", "z1");
    let b = Server::start(settings(&brokers, Way::B), "b", "z2");
    connected(&[&a, &b], "at first");
    // Compacted topics take nothing without a key.
    let write = "--topic t-general --compression-codec gzip --property parse.key=true";
    let write: Vec<_> = write.split(' ').collect();
    brokers.kafka_tool_reads("kafka-console-producer.sh", &write, "no\tentry\n");
    connected(&[&a, &b], "after that");
    assert!(a.has("witness") && b.has("witness"), "emptied");

    // Not if it is the topic that compresses: then those are entries.
    let compress = |with: &str| {
        let args = ["--alter", "--topic", "t-general", "--add-config", with];
        brokers.kafka_tool("kafka-configs.sh", &args);
    };
    let down = || b.following.log().logs_fills();
    soon("nobody is away", || !down());
    compress("compression.type=gzip");
    a.update("k", &[&b]);
    soon("the log is down", down);
    std::thread::sleep(Duration::from_secs(1));
    assert!(down(), "and stays so");
    compress("compression.type=producer");
    connected(&[&a, &b], "in the end");
}

/// Over TLS and with a password, however it is shown.
fn secured(kind: Kind) {
    let secured = Secured {
        tls: true,
        login: true,
    };
    let brokers = Cluster::start::<1>(kind, &format!("secured-{kind:?}"), secured);
    let with = |sasl, password: &str, ca: bool| {
        let mut s = settings(&brokers, Way::A);
        let (Broker::Nats(at) | Broker::Kafka(at)) = &mut s.broker else {
            unreachable!()
        };
        let ca = ca.then(|| cluster::tls_file("ca.pem"));
        at.tls = Some(log::tls::client(ca.as_deref(), None).unwrap());
        at.login = Some(Login::Password {
            user: USER.into(),
            password: password.into(),
            sasl,
        });
        s
    };
    let b = Server::start(with(Sasl::default(), PASSWORD, true), "b", "z1");
    let sasls: &[Sasl] = match kind {
        Kind::Nats => &[Sasl::Plain],
        Kind::Kafka => &[Sasl::Plain, Sasl::ScramSha256, Sasl::ScramSha512],
    };
    for &sasl in sasls {
        let a = Server::start(with(sasl, PASSWORD, true), "a", "z1");
        connected(&[&a, &b], &format!("{sasl:?}"));
        let wrong = starting(with(sasl, "wrong", true), "a");
        assert!(matches!(wrong.check(None), Err(Error::Setup(_))));
    }
    // A broker with a certificate that nobody vouches for gets no password.
    let stranger = starting(with(Sasl::default(), PASSWORD, false), "a");
    assert!(stranger.check(None).unwrap().is_none());
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn secured_nats() {
    secured(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn secured_kafka() {
    secured(Kind::Kafka);
}

/// A log that drops entries by size, or does not keep them as long as it has to,
/// is no log.
fn wrong_settings(kind: Kind) {
    let mut brokers = Cluster::start::<1>(kind, &format!("wrong-{kind:?}"), Secured::default());
    let check = |prefix: &str| {
        let mut s = settings(&brokers, Way::A);
        s.prefix = prefix.into();
        starting(s, "a").check(None)
    };
    assert!(check("good").unwrap().is_none());
    // As they were created, they pass.
    assert!(check("good").unwrap().is_none());
    let refused = |prefix: &str, what: &str| match check(prefix) {
        Err(Error::Setup(e)) => assert!(e.contains(what), "{e}"),
        r => panic!("{prefix}: {:?}", r.map(|m: Option<Marks>| m.is_some())),
    };
    match kind {
        Kind::Nats => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let at = brokers.servers(Way::A).join(",");
            let ask = |what: &str, body: serde_json::Value| -> serde_json::Value {
                rt.block_on(async {
                    let c = async_nats::connect(&at).await.unwrap();
                    let subject = format!("$JS.API.STREAM.{what}");
                    let body = serde_json::to_vec(&body).unwrap();
                    let reply = c.request(subject, body.into()).await.unwrap();
                    serde_json::from_slice(&reply.payload).unwrap()
                })
            };
            let good = ask("INFO.good-general", serde_json::Value::Null)["config"].take();
            // It would repeat entries without what they say.
            let mut bare = good["republish"].clone();
            bare["headers_only"] = true.into();
            for (key, value) in [
                ("max_bytes", (1 << 20).into()),
                ("max_age", 5_000_000_000_i64.into()),
                ("republish", bare),
            ] {
                let mut config = good.clone();
                config[key] = value;
                // May not be longer than the age.
                config["duplicate_window"] = 1_000_000_000.into();
                let r = ask("UPDATE.good-general", config);
                assert!(r.get("error").is_none(), "{r}");
                refused("good", key);
            }
            // Nor is a broker of use that takes only short messages.
            brokers.configure("max_payload: 100000");
            match starting(settings(&brokers, Way::A), "a").check(None) {
                Err(Error::Setup(e)) => assert!(e.contains("max_payload"), "{e}"),
                r => panic!("{:?}", r.map(|m| m.is_some())),
            }
        }
        Kind::Kafka => {
            for set in [
                "retention.bytes=1000000",
                "retention.ms=5000",
                "message.timestamp.type=CreateTime",
                "max.message.bytes=100000",
            ] {
                let (key, _) = set.split_once('=').unwrap();
                let alter = ["--alter", "--topic", "good-general"];
                let with = |how, what| {
                    let args = [&alter[..], &[how, what]].concat();
                    brokers.kafka_tool("kafka-configs.sh", &args);
                };
                with("--add-config", set);
                refused("good", key);
                with(
                    "--add-config",
                    "retention.bytes=-1,retention.ms=3600000,\
                     message.timestamp.type=LogAppendTime,max.message.bytes=1048588",
                );
                assert!(check("good").unwrap().is_none());
            }
        }
    }
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn wrong_settings_of_nats() {
    wrong_settings(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn wrong_settings_of_kafka() {
    wrong_settings(Kind::Kafka);
}
