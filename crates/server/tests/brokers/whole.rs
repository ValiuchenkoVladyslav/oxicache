//! The server's binary with a log: what it keeps over a restart, and what not.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use oxicache_wire::{self as wire, Op, Status};

use crate::cluster::{Cluster, Kind, Secured, Way};
use crate::{soon, within};

struct Server {
    child: Child,
    out: BufReader<std::process::ChildStdout>,
    /// What it wrote until it listened.
    log: String,
    tcp: SocketAddr,
    http: SocketAddr,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn command(brokers: &Cluster, name: &str, zone: &str, snapshot: Option<&Path>) -> Command {
        let kind = match brokers.kind() {
            Kind::Nats => "nats",
            Kind::Kafka => "kafka",
        };
        // To look up a name takes a thread.
        let at = brokers.servers(Way::A).join(",");
        let at = at.replace("localhost", "127.0.0.1");
        let mut c = Command::new(env!("CARGO_BIN_EXE_oxicache-server"));
        c.args(["--token", "t", "--capacity", "64M"])
            .args(["--tcp-addr", "127.0.0.1:0", "--http-addr", "127.0.0.1:0"])
            .args(["--name", name, "--zone", zone])
            .arg("--log")
            .arg(format!("{kind}://{at}"))
            .args(["--log-replicas", "1"])
            .stdout(Stdio::piped());
        if let Some(file) = snapshot {
            c.arg("--snapshot").arg(file);
        }
        c
    }

    fn start(brokers: &Cluster, name: &str, zone: &str, snapshot: Option<&Path>) -> Self {
        let mut c = Self::command(brokers, name, zone, snapshot);
        let mut child = c.spawn().unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut log = String::new();
        let mut addr = |front: &str| {
            let what = format!("listening ({front}) addr=");
            while !log.contains(&what) {
                assert!(out.read_line(&mut log).unwrap() > 0, "exited: {log}");
            }
            let rest = log.split(&what).nth(1).unwrap();
            rest.split_whitespace().next().unwrap().parse().unwrap()
        };
        let [tcp, http] = ["tcp", "http"].map(&mut addr);
        Self {
            child,
            out,
            log,
            tcp,
            http,
        }
    }

    fn ask(&self, op: Op, body: &[u8]) -> (Status, Vec<u8>) {
        let mut s = TcpStream::connect(self.tcp).unwrap();
        let mut answer = (Status::Ok, vec![]);
        for (op, body) in [(Op::Auth, &b"t"[..]), (op, body)] {
            assert_eq!(answer.0, Status::Ok);
            s.write_all(&wire::encode_header(op as u8, body.len()))
                .unwrap();
            s.write_all(body).unwrap();
            let mut head = [0; wire::HEADER_LEN];
            s.read_exact(&mut head).unwrap();
            let (status, len) = wire::decode_header(&head);
            let mut body = vec![0; len];
            s.read_exact(&mut body).unwrap();
            answer = (Status::from_u8(status).unwrap(), body);
        }
        answer
    }

    fn set(&self, key: &str) {
        let set = wire::encode_set(key.as_bytes(), b"v");
        assert_eq!(self.ask(Op::Set, &set).0, Status::Ok);
    }

    /// Store what was read from the database after a miss.
    fn fill(&self, key: &str) {
        let get = wire::encode_lease_get(key.as_bytes(), 1_000);
        let (status, token) = self.ask(Op::LeaseGet, &get);
        assert_eq!(status, Status::Lease);
        let token = wire::lease_token(&token).unwrap();
        let set = wire::encode_lease_set(key.as_bytes(), b"v", token, 0, 0);
        assert_eq!(self.ask(Op::LeaseSet, &set).0, Status::Ok);
    }

    fn has(&self, key: &str) -> bool {
        self.ask(Op::Get, key.as_bytes()).0 == Status::Ok
    }

    fn metric(&self, name: &str) -> u64 {
        let mut s = TcpStream::connect(self.http).unwrap();
        s.write_all(
            b"GET /metrics HTTP/1.1\r\nhost: x\r\nauthorization: Bearer t\r\n\
              connection: close\r\n\r\n",
        )
        .unwrap();
        let mut all = String::new();
        s.read_to_string(&mut all).unwrap();
        let line = all
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '));
        line.unwrap_or_else(|| panic!("no {name}: {all}"))
            .parse()
            .unwrap()
    }

    /// End it as an orchestrator does, and return what it wrote since it listened.
    fn stop(mut self) -> String {
        let id = self.child.id().to_string();
        assert!(Command::new("kill").arg(id).status().unwrap().success());
        let mut rest = String::new();
        self.out.read_to_string(&mut rest).unwrap();
        assert!(self.child.wait().unwrap().success(), "{rest}");
        rest
    }
}

fn restarts(kind: Kind) {
    let brokers = Cluster::start::<1>(kind, &format!("whole-{kind:?}"), Secured::default());
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("whole-{kind:?}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("snapshot");
    let start_a = || Server::start(&brokers, "a", "z1", Some(&file));
    let a = start_a();
    let b = Server::start(&brokers, "b", "z1", None);
    // Called as another is in its own zone, which must not matter.
    let c = Server::start(&brokers, "a", "z2", None);
    for s in [&a, &b, &c] {
        soon("connected", || s.metric("oxicache_log_up") == 1);
    }

    a.set("same");
    for key in ["set", "deleted", "filled"] {
        c.fill(key);
        a.fill(key);
    }
    a.set("last");
    b.set("last");
    soon("what one sets the others lose", || !a.has("last"));
    a.set("last");
    let log = a.stop();
    assert!(log.contains("snapshot saved entries=5"), "{log}");
    soon("what was still to be said is", || !b.has("last"));
    b.set("set");
    c.ask(Op::Del, b"deleted");
    b.fill("filled");
    soon("sent", || {
        [&b, &c]
            .iter()
            .all(|s| s.metric("oxicache_log_queued") == 0)
    });

    // One that can start no thread keeps it for the next. Kafka gives its brokers'
    // names, and to look those up takes one before that.
    if kind == Kind::Nats {
        let mut fails = Server::command(&brokers, "a", "z1", Some(&file));
        let failed = fails.env("RUST_MIN_STACK", (1_u64 << 50).to_string());
        assert_eq!(failed.output().unwrap().status.code(), Some(1));
    }

    // As soon as it listens it has nothing that is outdated.
    let a = start_a();
    assert!(a.log.contains("snapshot loaded entries=5"), "{}", a.log);
    for key in ["set", "deleted", "filled"] {
        assert!(!a.has(key), "{key}");
    }
    assert!(a.has("same") && a.has("last"));
    assert!(!file.exists());
    assert_eq!(a.metric("oxicache_log_removed_total"), 3);
    assert!(c.has("filled") && !c.has("set"));

    // One that crashed has nothing at all.
    drop(a);
    let a = start_a();
    assert!(!a.has("same"));

    // Nobody can be told that it leaves, so nothing is kept.
    a.set("same");
    soon("connected again", || a.metric("oxicache_log_up") == 1);
    brokers.close(Way::A, true);
    let log = a.stop();
    assert!(log.contains("no snapshot is saved"), "{log}");
    assert!(!file.exists());
    // It serves all the same.
    let a = start_a();
    assert!(!a.has("same"));
    a.set("same");
    assert_eq!(a.metric("oxicache_log_up"), 0);
    brokers.close(Way::A, false);
    soon("connected in the end", || a.metric("oxicache_log_up") == 1);
    std::thread::sleep(Duration::from_millis(100));
    assert!(a.has("same"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn restarts_with_nats() {
    restarts(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn restarts_with_kafka() {
    restarts(Kind::Kafka);
}

/// A server that cannot get at its snapshot for once serves without. The next one that
/// can finds what an earlier one left, which lacks all that was changed since.
fn unseen_snapshots(kind: Kind) {
    let brokers = Cluster::start::<1>(kind, &format!("unseen-{kind:?}"), Secured::default());
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("unseen-{kind:?}"));
    let hidden = dir.with_extension("hidden");
    for d in [&dir, &hidden] {
        let _ = std::fs::remove_dir_all(d);
    }
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("snapshot");
    let up = "oxicache_snapshot_up";
    // It is stopped, or crashes as soon as it listens. Or it is not told to keep one.
    for (asked, stops) in [(true, true), (true, false), (false, true)] {
        let a = Server::start(&brokers, "a", "z1", Some(&file));
        assert_eq!(a.metric(up), 1);
        soon("connected", || a.metric("oxicache_log_up") == 1);
        a.set("k");
        assert!(a.stop().contains("snapshot saved entries=1"));

        std::fs::rename(&dir, &hidden).unwrap();
        let a = Server::start(&brokers, "a", "z1", asked.then_some(&*file));
        assert!(!a.has("k"));
        if asked {
            assert_eq!(a.metric(up), 0);
            let named = format!("{}: No such file", file.display());
            assert!(a.log.contains("will not be saved"), "{}", a.log);
            assert!(a.log.contains(&named), "{}", a.log);
        }
        if stops {
            soon("connected", || a.metric("oxicache_log_up") == 1);
            a.set("k");
            a.ask(Op::Del, b"k");
            let log = a.stop();
            assert!(!log.contains("snapshot"), "{log}");
        } else {
            drop(a);
        }
        std::fs::rename(&hidden, &dir).unwrap();

        assert!(file.exists());
        let a = Server::start(&brokers, "a", "z1", Some(&file));
        assert!(a.log.contains("starting empty: the zone"), "{}", a.log);
        assert!(!a.has("k"));
        assert!(!file.exists());
        assert_eq!(a.metric(up), 1);
        drop(a);
    }

    // The volume it is on is missing, and the directory below that can be used. So the
    // start without it leaves a snapshot too, and that is not the one found next.
    let a = Server::start(&brokers, "a", "z1", Some(&file));
    a.set("k");
    assert!(a.stop().contains("snapshot saved entries=1"));
    std::fs::rename(&dir, &hidden).unwrap();
    std::fs::create_dir(&dir).unwrap();
    let a = Server::start(&brokers, "a", "z1", Some(&file));
    assert!(!a.has("k"));
    assert_eq!(a.metric(up), 1);
    a.set("k");
    a.ask(Op::Del, b"k");
    a.set("other");
    assert!(a.stop().contains("snapshot saved entries=1"));
    let below = dir.with_extension("below");
    let _ = std::fs::remove_dir_all(&below);
    std::fs::rename(&dir, &below).unwrap();
    std::fs::rename(&hidden, &dir).unwrap();
    let a = Server::start(&brokers, "a", "z1", Some(&file));
    assert!(!a.has("k"), "{}", a.log);
    assert!(a.log.contains("starting empty: this server"), "{}", a.log);
    assert!(!file.exists());
    a.set("k");
    assert!(a.stop().contains("snapshot saved entries=1"));
    // Nor is the one below, should the volume be missing again.
    std::fs::rename(&dir, &hidden).unwrap();
    std::fs::rename(&below, &dir).unwrap();
    let a = Server::start(&brokers, "a", "z1", Some(&file));
    assert!(!a.has("other"), "{}", a.log);
    drop(a);
    std::fs::remove_dir_all(&hidden).unwrap();

    // Without the log an earlier one could not be told from a good one.
    brokers.close(Way::A, true);
    let missing = hidden.join("snapshot");
    let out = Server::command(&brokers, "a", "z1", Some(&missing)).output();
    assert_eq!(out.unwrap().status.code(), Some(1));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
#[ignore = "needs NATS_SERVER"]
fn unseen_snapshots_with_nats() {
    unseen_snapshots(Kind::Nats);
}

#[test]
#[ignore = "needs KAFKA_HOME"]
fn unseen_snapshots_with_kafka() {
    unseen_snapshots(Kind::Kafka);
}

/// The client keeps a connection it lost until it would have another. That had been
/// a day.
#[test]
#[ignore = "needs NATS_SERVER"]
fn lost_connections_to_nats_are_closed() {
    let brokers = Cluster::start::<1>(Kind::Nats, "lost", Secured::default());
    let a = Server::start(&brokers, "a", "z1", None);
    let up = || a.metric("oxicache_log_up") == 1;
    let files = || {
        let all = std::fs::read_dir(format!("/proc/{}/fd", a.child.id()));
        all.unwrap().count()
    };
    soon("connected", up);
    let before = files();
    for _ in 0..5 {
        brokers.cut(Way::A);
        soon("lost", || !up());
        soon("connected again", up);
    }
    within(Duration::from_secs(90), "closed", || files() <= before);
}
