//! Real brokers for the tests, on this machine: started, killed, stopped for a
//! while, cut off from their clients and given back older disks.

use std::fmt::Write as _;
use std::io::Write as _;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const HOST: &str = "127.0.0.1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Nats,
    Kafka,
}

/// What clients have to show, and brokers do.
#[derive(Clone, Copy, Debug, Default)]
pub struct Secured {
    pub tls: bool,
    /// User and password, as `USER` and `PASSWORD`.
    pub login: bool,
}

pub const USER: &str = "oxi";
pub const PASSWORD: &str = "p:a%ss";

pub struct Cluster {
    kind: Kind,
    dir: PathBuf,
    nodes: Vec<Node>,
}

/// Clients reach the brokers on two ways, so that some can be cut off alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    A,
    B,
}

struct Node {
    /// Where the broker listens, by [`Way`].
    ports: [u16; 2],
    fronts: [Front; 2],
    child: Option<Child>,
}

/// Passes connections on to a broker, until they are cut.
struct Front {
    port: u16,
    state: Arc<Mutex<FrontState>>,
}

#[derive(Default)]
struct FrontState {
    closed: bool,
    open: Vec<TcpStream>,
}

impl Front {
    fn new(to: u16) -> Self {
        let l = TcpListener::bind((HOST, 0)).unwrap();
        let port = l.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(FrontState::default()));
        let shared = state.clone();
        // Ends with the process.
        std::thread::spawn(move || {
            for client in l.incoming().map(Result::unwrap) {
                let Ok(broker) = TcpStream::connect((HOST, to)) else {
                    continue;
                };
                let mut s = shared.lock().unwrap();
                if s.closed {
                    continue;
                }
                for (from, to) in [(&client, &broker), (&broker, &client)] {
                    from.set_nodelay(true).unwrap();
                    let (mut from, mut to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        for s in [from, to] {
                            let _ = s.shutdown(Shutdown::Both);
                        }
                    });
                }
                s.open.extend([client, broker]);
            }
        });
        Self { port, state }
    }

    fn cut(&self, closed: bool) {
        let mut s = self.state.lock().unwrap();
        s.closed = closed;
        for s in s.open.drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

/// Where the brokers are, as the environment says: `NATS_SERVER` is the program,
/// `KAFKA_HOME` a directory with Kafka's `bin`.
fn program(var: &str) -> PathBuf {
    let at = std::env::var_os(var);
    PathBuf::from(at.unwrap_or_else(|| panic!("{var} has to say where that is")))
}

/// Not one that the kernel would give to somebody else's connection while a broker
/// is down.
fn free_ports<const N: usize>() -> [u16; N] {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = 10_000 + (std::process::id() * 200 % 20_000) as u16;
    [(); N].map(|()| {
        let mut ports = std::iter::repeat_with(|| first + NEXT.fetch_add(1, Relaxed));
        ports
            .find(|&port| TcpListener::bind((HOST, port)).is_ok())
            .unwrap()
    })
}

pub fn tls_file(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tls");
    dir.canonicalize().unwrap().join(name)
}

impl Cluster {
    /// Start `N` brokers and wait until they are one cluster.
    pub fn start<const N: usize>(kind: Kind, name: &str, secured: Secured) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("brokers-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let peers = free_ports::<N>();
        let nodes = [(); N].map(|()| {
            let mut ports = free_ports();
            if kind == Kind::Nats {
                // It has one listener.
                ports[1] = ports[0];
            }
            Node {
                ports,
                fronts: ports.map(Front::new),
                child: None,
            }
        });
        for (i, node) in nodes.iter().enumerate() {
            let own = dir.join(format!("{i}"));
            std::fs::create_dir_all(own.join("data")).unwrap();
            let config = match kind {
                Kind::Nats => nats(i, &own, node, &peers, secured),
                Kind::Kafka => kafka(i, &own, node, &peers, secured),
            };
            std::fs::write(own.join("config"), config).unwrap();
            if kind == Kind::Kafka {
                format(&own, secured);
            }
        }
        let mut this = Self {
            kind,
            dir,
            nodes: nodes.into(),
        };
        this.start_all();
        this
    }

    pub fn servers(&self, way: Way) -> Vec<String> {
        // `localhost` for the certificate; only IPv4 is served.
        let at = |n: &Node| format!("localhost:{}", n.fronts[way as usize].port);
        self.nodes.iter().map(at).collect()
    }

    /// End the connections of a way. It takes new ones.
    pub fn cut(&self, way: Way) {
        for n in &self.nodes {
            n.fronts[way as usize].cut(false);
        }
    }

    /// Let nobody through on a way, or again.
    pub fn close(&self, way: Way, closed: bool) {
        for n in &self.nodes {
            n.fronts[way as usize].cut(closed);
        }
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn start_one(&mut self, i: usize) {
        let own = self.dir.join(format!("{i}"));
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(own.join("output"))
            .unwrap();
        let mut c = match self.kind {
            Kind::Nats => {
                let mut c = Command::new(program("NATS_SERVER"));
                c.arg("-c").arg(own.join("config"));
                c
            }
            Kind::Kafka => {
                let bin = program("KAFKA_HOME").join("bin");
                let mut c = Command::new(bin.join("kafka-server-start.sh"));
                c.arg(own.join("config"))
                    .env("KAFKA_HEAP_OPTS", "-Xmx384m -Xms128m")
                    .env("LOG_DIR", own.join("logs"));
                c
            }
        };
        c.stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        self.nodes[i].child = Some(c.spawn().unwrap());
    }

    pub fn start_all(&mut self) {
        (0..self.nodes.len()).for_each(|i| self.start_one(i));
        (0..self.nodes.len()).for_each(|i| self.wait(i));
    }

    /// Wait until a broker listens.
    pub fn wait(&self, i: usize) {
        let end = Instant::now() + Duration::from_secs(60);
        while TcpStream::connect((HOST, self.nodes[i].ports[0])).is_err() {
            assert!(
                Instant::now() < end,
                "no broker: see {}",
                self.dir.display()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn signal(&self, i: usize, signal: &str) {
        let id = self.nodes[i].child.as_ref().unwrap().id().to_string();
        let sent = Command::new("kill").args([signal, &id]).status().unwrap();
        assert!(sent.success());
    }

    /// End a broker without warning.
    pub fn kill(&mut self, i: usize) {
        let mut child = self.nodes[i].child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    pub fn kill_all(&mut self) {
        (0..self.nodes.len()).for_each(|i| self.kill(i));
    }

    /// Have a broker do nothing for a while, its connections open.
    pub fn freeze(&self, i: usize, long: Duration) {
        self.signal(i, "-STOP");
        std::thread::sleep(long);
        self.signal(i, "-CONT");
    }

    /// Keep what the brokers have on disk, for [`go_back`](Self::go_back). Ends
    /// them.
    pub fn keep(&mut self) {
        self.stop_all();
        self.copy("data", "kept");
        self.start_all();
    }

    /// Give the brokers the disks they had, and start them again. Ends them.
    pub fn go_back(&mut self) {
        self.stop_all();
        self.copy("kept", "data");
        self.start_all();
    }

    /// Start the brokers again with this in their configuration. Ends them.
    pub fn configure(&mut self, line: &str) {
        self.stop_all();
        for i in 0..self.nodes.len() {
            let file = self.dir.join(format!("{i}/config"));
            let config = std::fs::read_to_string(&file).unwrap();
            std::fs::write(&file, format!("{config}\n{line}\n")).unwrap();
        }
        self.start_all();
    }

    fn stop_all(&mut self) {
        (0..self.nodes.len()).for_each(|i| self.signal(i, "-TERM"));
        for n in &mut self.nodes {
            n.child.take().unwrap().wait().unwrap();
        }
    }

    fn copy(&self, from: &str, to: &str) {
        for i in 0..self.nodes.len() {
            let own = self.dir.join(format!("{i}"));
            let _ = std::fs::remove_dir_all(own.join(to));
            let copied = Command::new("cp")
                .arg("-r")
                .args([own.join(from), own.join(to)])
                .status();
            assert!(copied.unwrap().success());
        }
    }

    /// What a tool of Kafka's says, for what no server does.
    pub fn kafka_tool(&self, tool: &str, args: &[&str]) -> String {
        self.kafka_tool_reads(tool, args, "")
    }

    /// The same of one that is given this to read.
    pub fn kafka_tool_reads(&self, tool: &str, args: &[&str], input: &str) -> String {
        let at = self.servers(Way::A).join(",");
        let (read, mut write) = std::io::pipe().unwrap();
        write.write_all(input.as_bytes()).unwrap();
        drop(write);
        let out = Command::new(program("KAFKA_HOME").join("bin").join(tool))
            .args(["--bootstrap-server", &at])
            .args(args)
            .env("LOG_DIR", self.dir.join("logs"))
            .stdin(read)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for n in &mut self.nodes {
            if let Some(mut c) = n.child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn nats(i: usize, own: &Path, node: &Node, peers: &[u16], secured: Secured) -> String {
    let mut c = format!(
        "server_name: n{i}\nlisten: \"{HOST}:{}\"\n\
         jetstream {{ store_dir: {:?}, max_mem: 64M, max_file: 2G }}\n",
        node.ports[0],
        own.join("data"),
    );
    if peers.len() > 1 {
        let routes: Vec<String> = peers.iter().map(|p| format!("nats://{HOST}:{p}")).collect();
        let _ = writeln!(
            c,
            "cluster {{ name: c, listen: \"{HOST}:{}\", routes: {routes:?} }}",
            peers[i]
        );
    }
    if secured.login {
        let _ = writeln!(
            c,
            "authorization {{ user: {USER:?}, password: {PASSWORD:?} }}"
        );
    }
    if secured.tls {
        let _ = writeln!(
            c,
            "tls {{ cert_file: {:?}, key_file: {:?} }}",
            tls_file("server.pem"),
            tls_file("server.pem"),
        );
    }
    c
}

fn kafka(i: usize, own: &Path, node: &Node, peers: &[u16], secured: Secured) -> String {
    let voters: Vec<String> = peers
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{i}@{HOST}:{p}"))
        .collect();
    let protocol = match (secured.login, secured.tls) {
        (false, false) => "PLAINTEXT",
        (false, true) => "SSL",
        (true, false) => "SASL_PLAINTEXT",
        (true, true) => "SASL_SSL",
    };
    // Between the brokers there is no secret to keep.
    let [inside] = free_ports();
    let mut c = format!(
        "process.roles=broker,controller\nnode.id={i}\n\
         controller.quorum.voters={}\n\
         listeners=A://{HOST}:{},B://{HOST}:{},INSIDE://{HOST}:{inside},CONTROLLER://{HOST}:{}\n\
         advertised.listeners=A://localhost:{},B://localhost:{},INSIDE://{HOST}:{inside}\n\
         listener.security.protocol.map=\
         A:{protocol},B:{protocol},INSIDE:PLAINTEXT,CONTROLLER:PLAINTEXT\n\
         inter.broker.listener.name=INSIDE\ncontroller.listener.names=CONTROLLER\n\
         broker.rack=z{}\n\
         replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector\n\
         log.dirs={}\nauto.create.topics.enable=false\n\
         log.retention.check.interval.ms=1000\nlog.cleaner.backoff.ms=1000\n",
        voters.join(","),
        node.ports[0],
        node.ports[1],
        peers[i],
        node.fronts[0].port,
        node.fronts[1].port,
        i + 1,
        own.join("data").display(),
    );
    if secured.login {
        c.push_str("sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512\n");
        let jaas = "org.apache.kafka.common.security";
        for way in ["a", "b"] {
            let name = format!("listener.name.{way}");
            let _ = writeln!(
                c,
                "{name}.plain.sasl.jaas.config={jaas}.plain.PlainLoginModule required \
                 user_{USER}=\"{PASSWORD}\";"
            );
            for kind in ["256", "512"] {
                let _ = writeln!(
                    c,
                    "{name}.scram-sha-{kind}.sasl.jaas.config=\
                     {jaas}.scram.ScramLoginModule required;"
                );
            }
        }
    }
    if secured.tls {
        let _ = writeln!(
            c,
            "ssl.keystore.type=PEM\nssl.keystore.location={}\n",
            tls_file("server.pem").display()
        );
    }
    c
}

/// Prepare a Kafka broker's disk.
fn format(own: &Path, secured: Secured) {
    let tool = program("KAFKA_HOME").join("bin/kafka-storage.sh");
    let mut c = Command::new(tool);
    c.args(["format", "-t", "AAAAAAAAQACAAAAAAAAAAQ", "-c"])
        .arg(own.join("config"))
        .env("LOG_DIR", own.join("logs"));
    if secured.login {
        for kind in ["256", "512"] {
            c.arg("--add-scram").arg(format!(
                "SCRAM-SHA-{kind}=[name={USER},password=\"{PASSWORD}\"]"
            ));
        }
    }
    let out = c.output().unwrap();
    assert!(out.status.success(), "{out:?}");
}
