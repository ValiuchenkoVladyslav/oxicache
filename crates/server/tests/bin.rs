//! The `oxicache-server` binary: environment configuration, startup, serving
//! and clean shutdown on SIGINT or SIGTERM.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use oxicache_wire::{self as wire, Op, Status};

struct Running {
    child: Child,
    /// The tracing log (stdout); errors go to stderr.
    stdout: BufReader<std::process::ChildStdout>,
    stderr: std::process::ChildStderr,
    addr: SocketAddr,
    log: String,
}

fn cmd(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_oxicache-server"));
    c.args(args)
        .env_remove("OXICACHE_TCP_ADDR")
        .env_remove("OXICACHE_HTTP_ADDR")
        .env_remove("OXICACHE_THREADS")
        .env_remove("OXICACHE_SPIN_US")
        .env_remove("OXICACHE_CAPACITY")
        .env_remove("OXICACHE_TOKEN")
        .env_remove("OXICACHE_IDLE_TIMEOUT")
        .env_remove("OXICACHE_MAX_CONNS")
        .env_remove("OXICACHE_TLS_CERT")
        .env_remove("RUST_LOG")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c
}

/// Drop ANSI colour sequences so field names can be matched textually.
fn plain(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c in chars.by_ref() {
                if c == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Start the server on a random port with `env` and wait until it logs the
/// address; the token is `t` unless `env` sets one. (`Running` kills and
/// waits for the child when dropped, so a failure here leaves no zombie.)
#[allow(clippy::zombie_processes)]
fn start(env: &[(&str, &str)]) -> Running {
    let mut full = vec![("OXICACHE_TCP_ADDR", "127.0.0.1:0")];
    if !env.iter().any(|(k, _)| *k == "OXICACHE_TOKEN") {
        full.push(("OXICACHE_TOKEN", "t"));
    }
    full.extend_from_slice(env);
    let mut child = cmd(&[], &full).spawn().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let stderr = child.stderr.take().unwrap();
    let mut log = String::new();
    loop {
        let mut raw = String::new();
        assert!(stdout.read_line(&mut raw).unwrap() > 0, "exited: {log}");
        let line = plain(&raw);
        log.push_str(&line);
        if let Some(rest) = line.split("listening (tcp) addr=").nth(1) {
            let addr = rest.split_whitespace().next().unwrap().parse().unwrap();
            return Running {
                child,
                stdout,
                stderr,
                addr,
                log,
            };
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // A test that fails midway must not leave a server behind.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Running {
    /// SIGINT, then wait; returns whether it exited cleanly and the whole
    /// output, stdout and stderr together.
    fn interrupt(self) -> (bool, String) {
        self.signal("INT")
    }

    fn signal(mut self, sig: &str) -> (bool, String) {
        let ok = Command::new("kill")
            .args([&format!("-{sig}"), &self.child.id().to_string()])
            .status()
            .unwrap()
            .success();
        assert!(ok);
        let mut rest = String::new();
        self.stdout.read_to_string(&mut rest).unwrap();
        self.log.push_str(&plain(&rest));
        rest.clear();
        self.stderr.read_to_string(&mut rest).unwrap();
        self.log.push_str(&rest);
        let status = self.child.wait().unwrap();
        (status.success(), std::mem::take(&mut self.log))
    }
}

/// AUTH with `token`, then GET `key`, on a fresh connection.
fn get_as(addr: SocketAddr, token: &[u8], key: &[u8]) -> (TcpStream, Status, Vec<u8>) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(&wire::encode_header(Op::Auth as u8, token.len()))
        .unwrap();
    s.write_all(token).unwrap();
    let mut hdr = [0u8; wire::HEADER_LEN];
    s.read_exact(&mut hdr).unwrap();
    let (status, len) = wire::decode_header(&hdr);
    if status != Status::Ok as u8 {
        let mut out = vec![0u8; len];
        s.read_exact(&mut out).unwrap();
        return (s, Status::from_u8(status).unwrap(), out);
    }
    s.write_all(&wire::encode_header(Op::Get as u8, key.len()))
        .unwrap();
    s.write_all(key).unwrap();
    let mut hdr = [0u8; wire::HEADER_LEN];
    s.read_exact(&mut hdr).unwrap();
    let (status, len) = wire::decode_header(&hdr);
    let mut out = vec![0u8; len];
    s.read_exact(&mut out).unwrap();
    (s, Status::from_u8(status).unwrap(), out)
}

fn get(addr: SocketAddr, key: &[u8]) -> (TcpStream, Status, Vec<u8>) {
    get_as(addr, b"t", key)
}

#[test]
fn serves_and_shuts_down_cleanly() {
    let r = start(&[("OXICACHE_CAPACITY", "1M")]);
    let (conn, status, body) = get(r.addr, b"missing");
    assert_eq!((status, body.len()), (Status::NotFound, 0));
    // Interrupt with the connection still open: it is drained, not cut.
    let (ok, log) = r.interrupt();
    drop(conn);
    assert!(ok, "{log}");
    assert!(log.contains("cache ready"), "{log}");
    assert!(log.contains("shutting down"), "{log}");
    assert!(log.contains("draining connections"), "{log}");
}

#[test]
fn sigterm_drains_and_exits_cleanly() {
    let r = start(&[("OXICACHE_CAPACITY", "1M")]);
    let (conn, status, _) = get(r.addr, b"missing");
    assert_eq!(status, Status::NotFound);
    let (ok, log) = r.signal("TERM");
    drop(conn);
    assert!(ok, "{log}");
    assert!(log.contains("SIGTERM"), "{log}");
    assert!(log.contains("draining connections"), "{log}");
}

#[test]
fn idle_connections_are_closed() {
    // Whole seconds; the shortest timeout is 1 s.
    let r = start(&[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_IDLE_TIMEOUT", "1")]);
    let (mut conn, status, _) = get(r.addr, b"k");
    assert_eq!(status, Status::NotFound);
    let mut rest = Vec::new();
    conn.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty(), "closed without a frame");
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    assert!(log.contains("idle_timeout=1"), "{log}");
}

#[test]
fn connection_limit_holds_the_next_peer_in_the_backlog() {
    let r = start(&[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_MAX_CONNS", "1")]);
    let (first, status, _) = get(r.addr, b"k");
    assert_eq!(status, Status::NotFound);
    let mut second = TcpStream::connect(r.addr).unwrap();
    second
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    second
        .write_all(&wire::encode_header(Op::Auth as u8, 1))
        .unwrap();
    second.write_all(b"t").unwrap();
    let mut hdr = [0u8; wire::HEADER_LEN];
    assert!(
        second.read_exact(&mut hdr).is_err(),
        "served over the limit"
    );
    drop(first);
    second
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    second.read_exact(&mut hdr).unwrap();
    assert_eq!(wire::decode_header(&hdr).0, Status::Ok as u8);
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    assert!(log.contains("max_conns=1"), "{log}");
    assert!(log.contains("connection limit reached"), "{log}");
}

#[test]
fn capacity_suffixes_and_defaults() {
    for cap in ["2048", "2k", "2M", "1g"] {
        let r = start(&[("OXICACHE_CAPACITY", cap)]);
        let (ok, log) = r.interrupt();
        assert!(ok, "{log}");
    }
}

/// Run to exit with `env` (plus `args`) and return the plain stderr; the
/// exit must be a failure.
fn fails(args: &[&str], env: &[(&str, &str)]) -> String {
    let out = cmd(args, env).output().unwrap();
    assert!(!out.status.success(), "{args:?} {env:?}");
    plain(&String::from_utf8_lossy(&out.stderr))
}

#[test]
fn token_is_required_and_non_empty() {
    let err = fails(&[], &[("OXICACHE_CAPACITY", "1M")]);
    assert!(err.contains("OXICACHE_TOKEN is required"), "{err}");
    let err = fails(&[], &[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_TOKEN", "")]);
    assert!(err.contains("OXICACHE_TOKEN"), "{err}");
    assert!(err.contains("empty"), "{err}");
}

#[test]
fn rejects_bad_values_naming_the_variable() {
    let token = ("OXICACHE_TOKEN", "t");
    for cap in ["1X", "abc", "0", "99999999999999999999", "999999999999G"] {
        let err = fails(&[], &[token, ("OXICACHE_CAPACITY", cap)]);
        assert!(err.contains("OXICACHE_CAPACITY"), "{cap}: {err}");
    }
    for (var, bad) in [
        ("OXICACHE_TCP_ADDR", "nowhere"),
        ("OXICACHE_THREADS", "0"),
        ("OXICACHE_THREADS", "many"),
        ("OXICACHE_SPIN_US", "-1"),
        ("OXICACHE_SPIN_US", "fast"),
        ("OXICACHE_IDLE_TIMEOUT", "0"),
        ("OXICACHE_IDLE_TIMEOUT", "1.5"),
        ("OXICACHE_MAX_CONNS", "0"),
        ("OXICACHE_MAX_CONNS", "-1"),
    ] {
        let err = fails(&[], &[token, (var, bad)]);
        assert!(err.contains(var), "{var}={bad}: {err}");
    }
}

#[test]
fn tcp_bind_failure_is_fatal() {
    let r = start(&[("OXICACHE_CAPACITY", "1M")]);
    let err = fails(
        &[],
        &[
            ("OXICACHE_TCP_ADDR", &r.addr.to_string()),
            ("OXICACHE_TOKEN", "t"),
            ("OXICACHE_CAPACITY", "1M"),
        ],
    );
    assert!(err.contains("Bind") && err.contains("AddrInUse"), "{err}");
}

/// The HTTP front end is gone; a deployment still configuring it is told
/// so at startup rather than left wondering why nothing answers there.
#[test]
fn http_addr_is_refused() {
    let err = fails(
        &[],
        &[
            ("OXICACHE_TOKEN", "t"),
            ("OXICACHE_CAPACITY", "1M"),
            ("OXICACHE_HTTP_ADDR", "127.0.0.1:0"),
        ],
    );
    assert!(
        err.contains("OXICACHE_HTTP_ADDR") && err.contains("removed"),
        "{err}"
    );
}

#[test]
fn threads_are_configurable() {
    let r = start(&[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_THREADS", "3")]);
    let (conn, status, _) = get(r.addr, b"k");
    assert_eq!(status, Status::NotFound);
    drop(conn);
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    assert!(
        log.contains("workers=3") && log.contains("threads=3"),
        "{log}"
    );
}

const SERVER_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

/// A blocking TLS stream to `addr`, trusting the fixture CA.
fn tls_connect(addr: SocketAddr) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    use rustls_pki_types::pem::PemObject;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls_pki_types::CertificateDer::from_pem_file(CA_PEM).unwrap())
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let conn = rustls::ClientConnection::new(
        std::sync::Arc::new(config),
        rustls_pki_types::ServerName::try_from("localhost").unwrap(),
    )
    .unwrap();
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    rustls::StreamOwned::new(conn, s)
}

#[test]
fn tls_cert_enables_tls() {
    let r = start(&[
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_TLS_CERT", SERVER_PEM),
    ]);
    // TCP: AUTH then PING through the handshake.
    let mut s = tls_connect(r.addr);
    s.write_all(&wire::encode_header(Op::Auth as u8, 1))
        .unwrap();
    s.write_all(b"t").unwrap();
    let mut hdr = [0u8; wire::HEADER_LEN];
    s.read_exact(&mut hdr).unwrap();
    assert_eq!(wire::decode_header(&hdr), (Status::Ok as u8, 0));
    s.write_all(&wire::encode_header(Op::Ping as u8, 0))
        .unwrap();
    s.read_exact(&mut hdr).unwrap();
    assert_eq!(wire::decode_header(&hdr), (Status::Ok as u8, 0));
    // Plain clients get nothing.
    let mut plain = TcpStream::connect(r.addr).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    plain
        .write_all(&wire::encode_header(Op::Auth as u8, 1))
        .unwrap();
    plain.write_all(b"t").unwrap();
    let mut rest = Vec::new();
    plain.read_to_end(&mut rest).unwrap();
    // At most a TLS alert record (content type 21), never a frame.
    assert!(rest.is_empty() || rest[0] == 0x15, "{rest:?}");
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    assert!(
        log.contains("listening (tcp)") && log.contains("tls=true"),
        "{log}"
    );
    assert!(log.contains("server.pem"), "{log}");
}

#[test]
fn tls_cert_must_be_a_readable_pem() {
    for bad in ["", "/nonexistent/server.pem", CA_PEM] {
        let err = fails(
            &[],
            &[
                ("OXICACHE_TOKEN", "t"),
                ("OXICACHE_CAPACITY", "1M"),
                ("OXICACHE_TLS_CERT", bad),
            ],
        );
        assert!(err.contains("OXICACHE_TLS_CERT"), "{bad:?}: {err}");
    }
}
