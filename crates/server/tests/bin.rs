//! The `oxicache-server` binary: flag and environment configuration, startup,
//! serving and clean shutdown on SIGINT or SIGTERM.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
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

/// The server with `args` and `env`, on a port of its own, in zone `a`, with
/// the token `t` and little memory, unless they say otherwise.
fn cmd(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_oxicache-server"));
    for (var, _) in std::env::vars_os() {
        if var == "RUST_LOG" || var.as_encoded_bytes().starts_with(b"OXICACHE_") {
            c.env_remove(var);
        }
    }
    c.args(args)
        .env("OXICACHE_TCP_ADDR", "127.0.0.1:0")
        .env("OXICACHE_TOKEN", "t")
        .env("OXICACHE_ZONE", "a")
        .env("OXICACHE_CAPACITY", "1M")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c
}

/// Have `c` run with these limits on `resource`.
fn limit(c: &mut Command, resource: impl Into<i64>, soft: u64, hard: u64) {
    // Its type depends on the C library.
    let resource = resource.into() as _;
    let l = libc::rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    };
    // SAFETY: setrlimit is async-signal-safe; `l` is the closure's own.
    unsafe {
        c.pre_exec(move || match libc::setrlimit(resource, &l) {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        });
    }
}

/// Start the server with `env` and wait until it logs the address.
fn start(env: &[(&str, &str)]) -> Running {
    start_cmd(cmd(&[], env))
}

/// [`start`] of a command made with [`cmd`].
fn start_cmd(cmd: Command) -> Running {
    let mut r = spawn(cmd);
    r.addr = r.listening("tcp");
    r
}

/// Run a command made with [`cmd`], without waiting for it to listen: its
/// `addr` is not known yet. (`Running` kills and waits for the child when
/// dropped, so a failure later on leaves no zombie.)
fn spawn(mut cmd: Command) -> Running {
    let mut child = cmd.spawn().unwrap();
    Running {
        stdout: BufReader::new(child.stdout.take().unwrap()),
        stderr: child.stderr.take().unwrap(),
        child,
        addr: SocketAddr::from(([0; 4], 0)),
        log: String::new(),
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
    /// The address of the `tcp` or `http` listener, read from the log once
    /// it appears.
    fn listening(&mut self, front: &str) -> SocketAddr {
        let what = format!("listening ({front}) addr=");
        self.log_until(&what);
        let rest = self.log.split(&what).nth(1).unwrap();
        rest.split_whitespace().next().unwrap().parse().unwrap()
    }

    /// Read the log up to a line with `what`.
    fn log_until(&mut self, what: &str) {
        while !self.log.contains(what) {
            let mut raw = String::new();
            assert!(
                self.stdout.read_line(&mut raw).unwrap() > 0,
                "exited: {}",
                self.log
            );
            self.log.push_str(&raw);
        }
    }

    /// Send `sig`, then wait: how it ended and its whole output, stdout and
    /// stderr together.
    fn end(mut self, sig: libc::c_int) -> (ExitStatus, String) {
        signal(&self.child, sig);
        self.stdout.read_to_string(&mut self.log).unwrap();
        self.stderr.read_to_string(&mut self.log).unwrap();
        let status = self.child.wait().unwrap();
        (status, std::mem::take(&mut self.log))
    }

    /// Have it end cleanly on SIGTERM, and return its whole output.
    fn stop(self) -> String {
        let (status, log) = self.end(libc::SIGTERM);
        assert!(status.success(), "{status}: {log}");
        log
    }

    /// Give it these limits on `resource`.
    fn limit(&self, resource: impl Into<i64>, soft: u64, hard: u64) {
        let pid = self.child.id().cast_signed();
        let l = libc::rlimit {
            rlim_cur: soft,
            rlim_max: hard,
        };
        // Its type depends on the C library.
        let resource = resource.into() as _;
        // SAFETY: a live rlimit, and no room for the old one.
        let set = unsafe { libc::prlimit(pid, resource, &l, std::ptr::null_mut()) };
        assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
    }
}

fn signal(child: &Child, sig: libc::c_int) {
    // SAFETY: a plain syscall, for a child not yet waited for.
    assert_eq!(unsafe { libc::kill(child.id().cast_signed(), sig) }, 0);
}

type Answer = (Status, Vec<u8>);

const OK: Answer = (Status::Ok, vec![]);
const MISS: Answer = (Status::NotFound, vec![]);

fn send(s: &mut impl Write, op: Op, body: &[u8]) {
    s.write_all(&wire::encode_header(op as u8, body.len()))
        .unwrap();
    s.write_all(body).unwrap();
}

fn answer(s: &mut impl Read) -> Answer {
    let mut hdr = [0u8; wire::HEADER_LEN];
    s.read_exact(&mut hdr).unwrap();
    let (status, len) = wire::decode_header(&hdr);
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).unwrap();
    (Status::from_u8(status).unwrap(), body)
}

/// Send `op` with `body` on `s`, and read the answer.
fn ask(s: &mut (impl Read + Write), op: Op, body: &[u8]) -> Answer {
    send(s, op, body);
    answer(s)
}

/// A connection to `addr` that does not wait forever for an answer.
fn open(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s
}

/// `s` once it has shown the token.
fn authed<S: Read + Write>(mut s: S) -> S {
    assert_eq!(ask(&mut s, Op::Auth, b"t").0, Status::Ok);
    s
}

/// Who the server at `addr` says it is.
fn identity(addr: SocketAddr) -> wire::Identity {
    let (status, body) = ask(&mut open(addr), Op::Auth, b"t");
    assert_eq!(status, Status::Ok);
    wire::Identity::decode(&body).unwrap()
}

/// AUTH with `token`, then GET `k`, on a fresh connection, which is returned
/// with the last answer.
fn get_as(addr: SocketAddr, token: &[u8]) -> (TcpStream, Answer) {
    let mut s = open(addr);
    let mut answer = ask(&mut s, Op::Auth, token);
    if answer.0 == Status::Ok {
        answer = ask(&mut s, Op::Get, b"k");
    }
    (s, answer)
}

fn get(addr: SocketAddr) -> (TcpStream, Answer) {
    get_as(addr, b"t")
}

#[test]
fn a_signal_drains_and_ends_it_cleanly() {
    for (sig, name) in [(libc::SIGINT, "SIGINT"), (libc::SIGTERM, "SIGTERM")] {
        let r = start(&[]);
        let (conn, answer) = get(r.addr);
        assert_eq!(answer, MISS);
        // With the connection still open: it is drained, not cut.
        let (status, log) = r.end(sig);
        drop(conn);
        assert!(status.success(), "{status}: {log}");
        for said in ["cache ready", name, "shutting down", "draining connections"] {
            assert!(log.contains(said), "{said}: {log}");
        }
    }
}

/// A directory of its own for a test, which goes when this does.
struct Scratch(PathBuf);

impl Scratch {
    fn new(test: &str) -> Self {
        Self::on(env!("CARGO_TARGET_TMPDIR"), test)
    }

    /// One below `base`, on tmpfs or on disk.
    fn on(base: &str, test: &str) -> Self {
        let dir = Path::new(base).join(format!("oxicache-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl std::ops::Deref for Scratch {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The variable that has the cache kept in `file`.
fn snapshot(file: &Path) -> (&str, &str) {
    ("OXICACHE_SNAPSHOT", file.to_str().unwrap())
}

#[test]
fn a_snapshot_keeps_the_cache_across_a_restart() {
    for base in ["/dev/shm", env!("CARGO_TARGET_TMPDIR")] {
        let dir = Scratch::on(base, "restart");
        let file = dir.join("snapshot");
        let env = [("OXICACHE_CAPACITY", "4M"), snapshot(&file)];
        let r = start(&env);
        assert!(r.log.contains("starting empty"), "{}", r.log);
        let (mut conn, answer) = get(r.addr);
        assert_eq!(answer, MISS);
        let set = wire::encode_set(b"k", b"kept");
        assert_eq!(ask(&mut conn, Op::Set, &set), OK);
        // Saved with a connection still open, which is cut off first.
        let log = r.stop();
        assert!(log.contains("snapshot saved entries=1"), "{log}");
        drop(conn);

        // A start that fails to bind does not lose it.
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap().to_string();
        let err = fails(&["--tcp-addr", &addr], &env);
        assert!(err.contains("Address already in use"), "{err}");

        let r = start(&env);
        assert!(r.log.contains("snapshot loaded entries=1"), "{}", r.log);
        assert!(!file.exists(), "loaded once");
        assert_eq!(get(r.addr).1, (Status::Ok, b"kept".to_vec()));
        r.stop();

        // One that is damaged costs the entries, not the start.
        let whole = std::fs::read(&file).unwrap();
        // The file ends in padding up to a page, which nobody would miss.
        std::fs::write(&file, &whole[..whole.len() - 4096]).unwrap();
        let r = start(&env);
        assert!(r.log.contains("only partly loaded"), "{}", r.log);
        drop(r);

        // Something else there is not the server's to replace.
        std::fs::write(&file, b"my data").unwrap();
        let err = fails(&[], &env);
        assert!(err.contains("not a snapshot"), "{err}");
        assert_eq!(std::fs::read(&file).unwrap(), b"my data");
    }
}

/// One that is stopped while it looks for its log leaves the file to the next.
#[test]
fn a_server_stopped_before_it_served_keeps_its_snapshot() {
    let dir = Scratch::new("unserved");
    let file = dir.join("snapshot");
    start(&[snapshot(&file)]).stop();
    let had = std::fs::read(&file).unwrap();
    let log = ("OXICACHE_LOG", "nats://127.0.0.1:1");
    let mut r = spawn(cmd(&[], &[snapshot(&file), log]));
    r.log_until("holding the snapshot file");
    let log = r.stop();
    assert!(!log.contains("cache ready"), "{log}");
    assert!(std::fs::read(&file).is_ok_and(|has| has == had), "{log}");
}

/// A server that cannot get at its snapshot's directory cannot know what is there. It
/// starts all the same if it has a log to tell that to, for which see the tests with
/// brokers.
#[test]
fn a_directory_that_cannot_be_used_fails_the_start_without_a_log() {
    let dir = Scratch::new("unusable");
    std::fs::write(dir.join("file"), b"").unwrap();
    let run = |file: &str, log: &[(&str, &str)]| {
        let file = dir.join(file);
        let err = fails(&[], &[&[snapshot(&file)], log].concat());
        let named = format!("--snapshot: {}: ", file.display());
        assert!(err.contains(&named), "{err}");
        err
    };
    // Nobody is there.
    let log = [("OXICACHE_LOG", "nats://127.0.0.1:1")];
    for (file, why) in [
        ("missing/snapshot", "No such file"),
        ("file/snapshot", "Not a directory"),
    ] {
        let err = run(file, &[]);
        assert!(err.contains(why) && !err.contains("the log"), "{err}");
    }
    let err = run("missing/snapshot", &log);
    assert!(err.contains("No such file"), "{err}");
    assert!(err.contains("the log: "), "{err}");

    // Something else in the place of its files is no reason to do without, log or not.
    std::fs::write(dir.join("other"), b"my data").unwrap();
    let pipe = std::ffi::CString::new(dir.join("pipe.lock").to_str().unwrap()).unwrap();
    // SAFETY: a plain libc call on a C string.
    assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
    // So that it can be opened to be written to.
    let _reader = std::fs::File::options()
        .read(true)
        .write(true)
        .open(dir.join("pipe.lock"))
        .unwrap();
    for log in [&[][..], &log] {
        let start = std::time::Instant::now();
        assert!(run("other", log).contains("not a snapshot"));
        assert!(run("pipe", log).contains("not a plain file"));
        // It does not get as far as to look for the log.
        assert!(start.elapsed() < Duration::from_secs(5));
    }
    assert_eq!(std::fs::read(dir.join("other")).unwrap(), b"my data");
}

/// A snapshot that an older version left is as good as none, and goes.
#[test]
fn a_snapshot_of_another_version_is_not_loaded() {
    let dir = Scratch::new("version");
    let file = dir.join("snapshot");
    std::fs::write(&file, b"oxicach2 and what it had").unwrap();
    let r = start(&[snapshot(&file)]);
    assert!(r.log.contains("another version"), "{}", r.log);
    assert!(!file.exists());
}

/// What the log is told by flags and by variables, and what does not go together.
#[test]
fn the_log_needs_all_its_settings() {
    let refused = |args: &[&str], what: &str| {
        let err = usage_error(args, &[]);
        assert!(err.contains(what), "{args:?}: {err}");
    };
    refused(&["--log-ca", "ca.pem"], "--log ");
    refused(&["--log", "redis://a:1"], "--log <URL>");
    // Not even a password that has no place there is for the log of an
    // orchestrator to show.
    let err = usage_error(&[], &[("OXICACHE_LOG", "nats://u:hunter2@a:1")]);
    assert!(err.contains("--log <URL>"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
    let with = |more: &[&'static str]| [&["--log", "nats://127.0.0.1:1"], more].concat();
    refused(&with(&["--log-user", "u"]), "--log-password");
    refused(&with(&["--log-replicas", "0"]), "--log-replicas");
    // Nor is one for the help.
    for env in [
        ("OXICACHE_LOG_PASSWORD", "hunter2"),
        ("OXICACHE_LOG", "nats://u:hunter2@a:1"),
    ] {
        let out = cmd(&["--help"], &[env]).output().unwrap();
        assert!(!String::from_utf8_lossy(&out.stdout).contains("hunter2"));
    }

    for (more, what) in [
        (&["--log-ca", "ca.pem"][..], "nats+tls://"),
        (&["--log-credentials", "/nowhere"], "/nowhere"),
        (&["--log-prefix", "a.b"], "--log-prefix"),
        // Its queue would be more than the server may take in all.
        (&["--capacity", "63M", "--log-queue", "64M"], "--log-queue"),
    ] {
        let err = fails(&with(more), &[]);
        assert!(err.contains(what), "{more:?}: {err}");
    }
}

/// With nobody left to read its output, as after a Ctrl-C of
/// `oxicache-server 2>&1 | tee log`, the server still saves its cache.
#[test]
fn a_log_nobody_reads_does_not_cost_the_snapshot() {
    let dir = Scratch::new("broken-pipe");
    let file = dir.join("snapshot");
    let mut child = cmd(&[], &[snapshot(&file)]).spawn().unwrap();
    let mut log = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(log.any(|l| l.unwrap().contains("listening (tcp)")));
    drop(log);
    drop(child.stderr.take());
    signal(&child, libc::SIGTERM);
    let status = child.wait().unwrap();
    assert!(status.success() && file.exists(), "{status}");
}

/// A snapshot over the limit on file sizes is reported, and nothing of it is
/// left.
#[test]
fn a_snapshot_over_the_file_size_limit_is_an_error() {
    let dir = Scratch::new("file-size");
    let file = dir.join("snapshot");
    let mut c = cmd(&[], &[snapshot(&file)]);
    limit(&mut c, libc::RLIMIT_FSIZE, 0, 0);
    let (status, log) = start_cmd(c).end(libc::SIGTERM);
    assert_eq!(status.code(), Some(1), "{status}: {log}");
    let err = log.lines().last().unwrap();
    assert!(err.starts_with("Error: "), "{log}");
    assert!(err.contains("File too large"), "{log}");
    assert!(!dir.join("snapshot.tmp").exists() && !file.exists());
}

/// A server that may not start its threads (`--pids-limit`, `TasksMax=`, too few
/// for its CPUs) does not start, and leaves the snapshot. One that may start no
/// more by the time it stops has no need to.
#[test]
fn a_limit_on_threads_costs_no_snapshot() {
    let dir = Scratch::new("threads");
    let file = dir.join("snapshot");
    let env = [HTTP, snapshot(&file)];
    let mut r = start(&env);
    r.listening("http");
    // Root is exempt from this one.
    r.limit(libc::RLIMIT_NPROC, 0, 0);
    let log = r.stop();
    assert!(file.exists(), "{log}");

    let mut c = cmd(&[], &env);
    let calls = [libc::SYS_clone, libc::SYS_clone3];
    refuse(&mut c, &calls, libc::EAGAIN);
    let err = exits(c, 1);
    assert!(err.contains("starting a thread"), "{err}");
    assert!(file.exists(), "the snapshot is lost");
}

/// `--unix-socket` is one more way to the same cache, open before the
/// server says it listens, and gone with it.
#[test]
fn a_unix_socket_reaches_the_cache() {
    let dir = Scratch::new("unix");
    let path = dir.join("sock");
    let mut r = start(&[("OXICACHE_UNIX_SOCKET", path.to_str().unwrap())]);
    r.log_until("listening (unix) addr=");
    let s = std::os::unix::net::UnixStream::connect(&path).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let set = wire::encode_set(b"k", b"v");
    assert_eq!(ask(&mut authed(s), Op::Set, &set), OK);
    assert_eq!(get(r.addr).1, (Status::Ok, b"v".to_vec()));
    r.stop();
    assert!(!path.exists());
}

/// A server started before the one it replaces is done waits for it and
/// has its entries; a signal ends the wait.
#[test]
fn a_replacement_waits_for_the_snapshot() {
    let dir = Scratch::on("/dev/shm", "replace");
    let file = dir.join("snapshot");
    let env = [("OXICACHE_CAPACITY", "4M"), snapshot(&file)];
    let old = start(&env);
    let mut conn = authed(open(old.addr));
    let set = wire::encode_set(b"k", b"kept");
    assert_eq!(ask(&mut conn, Op::Set, &set), OK);

    let waiting = || {
        let mut r = spawn(cmd(&[], &env));
        r.log_until("waiting for the server");
        r
    };
    let log = waiting().stop();
    assert!(!log.contains("cache ready"), "{log}");

    let mut new = waiting();
    // Its connection is still open: it drains, then saves.
    let log = old.stop();
    assert!(log.contains("snapshot saved entries=1"), "{log}");
    new.log_until("snapshot loaded entries=1");
}

#[test]
fn a_snapshot_that_could_not_be_saved_fails_the_start() {
    let err = fails(&["--snapshot", "/nonexistent/snapshot"], &[]);
    assert!(err.contains("--snapshot: /nonexistent/snapshot"), "{err}");
}

#[test]
fn idle_connections_are_closed() {
    // Whole seconds; the shortest timeout is 1 s.
    let r = start(&[("OXICACHE_IDLE_TIMEOUT", "1")]);
    let (mut conn, answer) = get(r.addr);
    assert_eq!(answer, MISS);
    let mut rest = Vec::new();
    conn.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty(), "closed without a frame");
    let log = r.stop();
    assert!(log.contains("idle_timeout=1"), "{log}");
}

#[test]
fn connection_limit_holds_the_next_peer_in_the_backlog() {
    let r = start(&[("OXICACHE_MAX_CONNS", "1")]);
    let (first, answered) = get(r.addr);
    assert_eq!(answered, MISS);
    let mut second = open(r.addr);
    send(&mut second, Op::Auth, b"t");
    second
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let early = second.read(&mut [0]);
    assert!(early.is_err(), "served over the limit");
    drop(first);
    second
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(answer(&mut second).0, Status::Ok);
    let log = r.stop();
    assert!(log.contains("max_conns=1"), "{log}");
    assert!(log.contains("connection limit reached"), "{log}");
}

#[test]
fn capacity_suffixes_and_defaults() {
    for (cap, bytes) in [
        ("2048", 2 << 10),
        ("2k", 2 << 10),
        ("2M", 2 << 20),
        ("1g", 1 << 30),
        ("", 1 << 30),
    ] {
        let mut c = cmd(&[], &[("OXICACHE_CAPACITY", cap)]);
        if cap.is_empty() {
            c.env_remove("OXICACHE_CAPACITY");
        }
        let log = start_cmd(c).stop();
        assert!(log.contains(&format!("capacity={bytes} ")), "{cap}: {log}");
    }
}

/// The message is lost with stderr, and not the exit status with it.
#[test]
fn a_failure_that_cannot_be_reported_is_no_crash() {
    let mut c = cmd(&["--tls-cert", "/nonexistent.pem"], &[]);
    let status = c
        .stderr(std::fs::File::create("/dev/full").unwrap())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(1));
}

/// Run `c` to its end, which must be this exit status, and return its stderr.
fn exits(mut c: Command, code: i32) -> String {
    let out = c.output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(code), "{c:?}: {err}");
    err
}

/// Why the server with these did not start.
fn fails(args: &[&str], env: &[(&str, &str)]) -> String {
    exits(cmd(args, env), 1)
}

/// [`fails`], where the configuration is refused before the server starts.
fn usage_error(args: &[&str], env: &[(&str, &str)]) -> String {
    exits(cmd(args, env), 2)
}

#[test]
fn flags_configure_and_win_over_the_environment() {
    // A bad variable is not read when its flag is given.
    let r = start_cmd(cmd(
        &["--capacity", "2M", "--token", "flag", "--max-conns", "5"],
        &[("OXICACHE_CAPACITY", "1X"), ("OXICACHE_TOKEN", "env")],
    ));
    assert!(r.log.contains("capacity=2097152"), "{}", r.log);
    assert!(r.log.contains("max_conns=5"), "{}", r.log);
    assert_eq!(get_as(r.addr, b"flag").1, MISS);
    assert_eq!(get_as(r.addr, b"env").1.0, Status::Unauthorized);
}

#[test]
fn token_is_required_and_non_empty() {
    let mut missing = cmd(&[], &[]);
    missing.env_remove("OXICACHE_TOKEN");
    for c in [
        missing,
        cmd(&[], &[("OXICACHE_TOKEN", "")]),
        cmd(&["--token", ""], &[]),
    ] {
        let what = format!("{c:?}");
        let err = exits(c, 2);
        assert!(err.contains("--token"), "{what}: {err}");
    }
}

/// One that no client could present is refused at the start, and not printed.
#[test]
fn a_token_is_as_long_as_auth_takes() {
    let token = "t".repeat(4096);
    let r = start(&[("OXICACHE_TOKEN", &token)]);
    assert_eq!(get_as(r.addr, token.as_bytes()).1, MISS);
    let err = fails(&[], &[("OXICACHE_TOKEN", &format!("{token}t"))]);
    assert_eq!(err, "Error: the token must be 1 to 4096 bytes\n");
}

/// Such as from a file that ends in a line end. Every request would be refused.
#[test]
fn a_token_that_no_header_can_carry_is_refused_with_http() {
    // No address of this machine: one that is not refused fails all the same.
    let nowhere = ("OXICACHE_TCP_ADDR", "192.0.2.1:1");
    for token in ["t\n", "t ", " t", "t\r", "a\tb\u{1}"] {
        let err = fails(&[], &[("OXICACHE_TOKEN", token), HTTP, nowhere]);
        assert!(err.contains("cannot be sent over HTTP"), "{token:?}: {err}");
        let r = start(&[("OXICACHE_TOKEN", token)]);
        assert_eq!(get_as(r.addr, token.as_bytes()).1, MISS);
    }
    start(&[("OXICACHE_TOKEN", "a\tb é"), HTTP]);
}

/// Told to every client that authenticates, and in the log.
#[test]
fn a_server_says_who_it_is() {
    let mut host = [0u8; 256];
    assert_eq!(
        // SAFETY: the buffer is as long as it is said to be.
        unsafe { libc::gethostname(host.as_mut_ptr().cast(), host.len()) },
        0
    );
    let host = std::ffi::CStr::from_bytes_until_nul(&host).unwrap();
    let r = start(&[("OXICACHE_ZONE", "eu-1a")]);
    let first = identity(r.addr);
    assert_eq!(
        (&*first.name, &*first.zone, &*first.version),
        (host.to_str().unwrap(), "eu-1a", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(identity(r.addr), first, "the same for every connection");
    let instance = format!("instance={:016x}", first.instance);
    assert!(r.log.contains(&instance), "{}", r.log);

    let named = &["--name", "cache-0", "--zone", "b"];
    let r = start_cmd(cmd(named, &[("OXICACHE_NAME", "x")]));
    let second = identity(r.addr);
    assert_eq!((&*second.name, &*second.zone), ("cache-0", "b"));
    assert_ne!(second.instance, first.instance, "of its own at each start");
}

#[test]
fn the_zone_is_required() {
    let mut c = cmd(&[], &[]);
    c.env_remove("OXICACHE_ZONE");
    let err = exits(c, 2);
    assert!(err.contains("--zone"), "{err}");
}

#[test]
fn rejects_bad_values_naming_the_flag() {
    for (flag, bad) in [
        ("capacity", "1X"),
        ("capacity", "abc"),
        ("capacity", "0"),
        ("capacity", "99999999999999999999"),
        ("capacity", "999999999999G"),
        ("tcp-addr", "nowhere"),
        ("http-addr", "nowhere"),
        ("http-addr", ""),
        ("idle-timeout", "0"),
        ("idle-timeout", "1.5"),
        ("max-conns", "0"),
        ("max-conns", "-1"),
        ("zone", ""),
        ("zone", "a b"),
        ("name", ""),
        ("name", "a;b"),
    ] {
        // Flag and variable share one parser; the variable's path is the
        // one a container takes, and its error must still name the flag.
        let var = format!("OXICACHE_{}", flag.to_uppercase().replace('-', "_"));
        let err = usage_error(&[], &[(&var, bad)]);
        assert!(err.contains(&format!("--{flag}")), "{var}={bad}: {err}");
    }
    let err = usage_error(&["--capacity", "1X"], &[]);
    assert!(err.contains("--capacity"), "{err}");
}

#[test]
fn a_value_that_is_not_utf8_is_refused_not_ignored() {
    use std::os::unix::ffi::OsStrExt;
    let mut c = cmd(&[], &[]);
    c.env("OXICACHE_CAPACITY", std::ffi::OsStr::from_bytes(b"1\xffM"));
    exits(c, 2);
}

/// Listen for HTTP as well.
const HTTP: (&str, &str) = ("OXICACHE_HTTP_ADDR", "127.0.0.1:0");

/// The answer to one request, after which `s` is closed.
fn http(
    mut s: impl Read + Write,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n");
    if let Some(a) = auth {
        req.push_str(&format!("Authorization: Bearer {a}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    s.write_all(req.as_bytes()).unwrap();
    s.write_all(body).unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, raw[split + 4..].to_vec())
}

#[test]
fn http_front_end_serves_alongside_tcp() {
    let mut r = start(&[HTTP, ("OXICACHE_TOKEN", "t0k")]);
    let h = r.listening("http");
    assert_ne!(h, r.addr);
    assert_eq!(http(open(h), "GET", "/health", None, b""), (200, vec![]));
    let set = wire::encode_set(b"k", b"v");
    assert_eq!(http(open(h), "POST", "/set", None, &set).0, 401);
    assert_eq!(
        http(open(h), "POST", "/set", Some("t0k"), &set),
        (200, vec![])
    );
    // The same cache is behind both front ends.
    assert_eq!(get_as(r.addr, b"t0k").1, (Status::Ok, b"v".to_vec()));
    let log = r.stop();
    assert!(log.contains("http="), "{log}");
    assert!(log.contains("listening (http)"), "{log}");
}

#[test]
fn http_bind_failure_is_fatal() {
    let r = start(&[]);
    let err = fails(&["--http-addr", &r.addr.to_string()], &[]);
    let what = format!("Error: binding {}: Address already in use", r.addr);
    assert!(err.starts_with(&what), "{err}");
}

/// The sockets of a server that was killed are there a moment longer than itself.
#[test]
fn an_address_that_comes_free_soon_is_waited_for() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    let mut r = spawn(cmd(&["--tcp-addr", &addr.to_string()], &[]));
    std::thread::sleep(Duration::from_millis(200));
    drop(taken);
    assert_eq!(r.listening("tcp"), addr);
}

#[test]
fn rust_log_sets_the_level_and_a_pipe_gets_no_colour() {
    let dir = Scratch::new("log");
    let file = dir.join("snapshot");
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    // Logs about its snapshot, then exits over the address in use.
    let log = |env: &[(&str, &str)]| {
        let mut c = cmd(&["--tcp-addr", &addr], env);
        let out = c.arg("--snapshot").arg(&file).output().unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stdout).unwrap()
    };
    let info = log(&[]);
    assert!(info.contains(" INFO oxicache_server: "), "{info}");
    assert!(!info.contains('\x1b'), "{info}");
    assert_eq!(log(&[("RUST_LOG", "warn")]), "");
}

/// The soft limit on open files that a server for `max_conns` connections runs
/// with if it starts with these limits, and its log.
fn open_files(max_conns: usize, soft: u64, hard: u64) -> (u64, String) {
    let mut c = cmd(&["--max-conns", &max_conns.to_string()], &[]);
    limit(&mut c, libc::RLIMIT_NOFILE, soft, hard);
    let r = start_cmd(c);
    let limits = std::fs::read_to_string(format!("/proc/{}/limits", r.child.id())).unwrap();
    let line = limits.lines().find(|l| l.starts_with("Max open files"));
    let soft = line.unwrap().split_whitespace().nth(3).unwrap();
    (soft.parse().unwrap(), r.stop())
}

#[test]
fn the_open_file_limit_is_raised_to_what_max_conns_takes() {
    let (soft, log) = open_files(300, 128, 1024);
    assert!((364..1024).contains(&soft), "{soft}");
    assert!(!log.contains("open files"), "{log}");
    let (soft, log) = open_files(300, 128, 200);
    assert_eq!(soft, 200);
    assert!(log.contains("limit on open files is too low"), "{log}");
}

/// A cap far past any number of connections means "as many as you can": the
/// soft limit on open files goes up to the hard one, with a warning.
#[test]
fn an_endless_connection_cap_raises_the_open_file_limit() {
    let (soft, log) = open_files(usize::MAX, 128, 1024);
    assert_eq!(soft, 1024);
    assert!(log.contains("limit on open files is too low"), "{log}");
}

/// Connections that take every file there may be leave none to read a certificate
/// with, or to reach a log that was lost.
#[test]
fn a_low_limit_on_open_files_is_not_used_up_by_connections() {
    let mut c = cmd(&[], &[("OXICACHE_TLS_CERT", SERVER_PEM)]);
    limit(&mut c, libc::RLIMIT_NOFILE, 128, 200);
    let mut r = start_cmd(c);
    let conns: Vec<_> = (0..200)
        .map(|_| {
            let mut s = open(r.addr);
            // One that says nothing is not accepted at once.
            s.write_all(&[0x16]).unwrap();
            s
        })
        .collect();
    // It waits for one to close, or tries to accept the next.
    r.log_until("accept");
    signal(&r.child, libc::SIGHUP);
    r.log_until("SIGHUP: ");
    assert!(r.log.contains("certificate reloaded"), "{}", r.log);
    assert!(r.log.contains("connection limit reached"), "{}", r.log);
    drop(conns);
    r.stop();
}

const SERVER_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
/// Another certificate for the same names, which vouches for itself.
const RENEWED_PEM: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../testdata/tls/renewed.pem"
);
const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

/// A blocking TLS stream to `addr`, trusting the fixtures.
fn tls_connect(addr: SocketAddr) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    use rustls_pki_types::pem::PemObject;
    let mut roots = rustls::RootCertStore::empty();
    for trusted in [CA_PEM, RENEWED_PEM] {
        roots
            .add(rustls_pki_types::CertificateDer::from_pem_file(trusted).unwrap())
            .unwrap();
    }
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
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
    rustls::StreamOwned::new(conn, open(addr))
}

#[test]
fn tls_cert_enables_tls_on_both_listeners() {
    let mut r = start(&[HTTP, ("OXICACHE_TLS_CERT", SERVER_PEM)]);
    let h = r.listening("http");
    let mut s = authed(tls_connect(r.addr));
    assert_eq!(ask(&mut s, Op::Ping, b""), OK);
    let health = http(tls_connect(h), "GET", "/health", None, b"");
    assert_eq!(health, (200, vec![]));
    // Plain clients get nothing.
    let mut plain = open(r.addr);
    send(&mut plain, Op::Auth, b"t");
    let mut rest = Vec::new();
    plain.read_to_end(&mut rest).unwrap();
    // At most a TLS alert record (content type 21), never a frame.
    assert!(rest.is_empty() || rest[0] == 0x15, "{rest:?}");
    let log = r.stop();
    for said in ["listening (tcp)", "tls=true", "server.pem"] {
        assert!(log.contains(said), "{said}: {log}");
    }
}

/// Let `r` have `more` bytes of address space than it has.
fn limit_memory(r: &Running, more: u64) {
    let statm = std::fs::read_to_string(format!("/proc/{}/statm", r.child.id())).unwrap();
    let pages: u64 = statm.split_whitespace().next().unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.cast_unsigned();
    r.limit(libc::RLIMIT_AS, pages * page + more, libc::RLIM_INFINITY);
}

/// The body of a request there is no memory for.
const HUGE: usize = 48 << 20;

/// Have `r`, which may take `more` MiB, receive a request of [`HUGE`] bytes that
/// starts with `head` on `s`. Only `s` is closed: every other connection, made
/// with `open`, is served as before.
fn refuses_one<S: Read + Write>(
    r: Running,
    more: u64,
    mut s: S,
    head: &[u8],
    open: impl Fn(SocketAddr) -> S,
) {
    // Dealt out in turn: the worker of `s` has another one of these.
    let workers = std::thread::available_parallelism().unwrap().get();
    let mut others: Vec<S> = (0..workers).map(|_| authed(open(r.addr))).collect();
    let set = wire::encode_set(b"k", b"kept");
    assert_eq!(ask(&mut others[0], Op::Set, &set), OK);
    limit_memory(&r, more << 20);

    let part = vec![0; 1 << 20];
    let sent = s
        .write_all(head)
        .and_then(|()| (0..HUGE >> 20).try_for_each(|_| s.write_all(&part)));
    let end = s.read(&mut [0]);
    let closed = match &end {
        Ok(n) => *n == 0,
        // How a read that times out fails.
        Err(e) => e.kind() != std::io::ErrorKind::WouldBlock,
    };
    assert!(closed, "{more}: sent {sent:?}, then {end:?}");

    others.push(authed(open(r.addr)));
    for s in &mut others {
        assert_eq!(ask(s, Op::Get, b"k"), (Status::Ok, b"kept".to_vec()));
    }
    drop(others);
    let log = r.stop();
    let said: Vec<_> = log.split("closing its connection").collect();
    assert_eq!(said.len(), 2, "{log}");
    let bytes = said[1].split("a buffer of ").nth(1).unwrap();
    let bytes: u64 = bytes.split(' ').next().unwrap().parse().unwrap();
    // Which of the two it was.
    assert_eq!(bytes > 16 << 20, more > 4, "{log}");
}

/// A request that the kernel refuses the memory for costs its own connection,
/// not the server. Input moves to a mapping of its own once it takes more than
/// 4 MiB, and that is of 16 at most at first: so with 4 MiB left it gets none,
/// and with 20 one that cannot grow to the whole request.
#[test]
fn a_request_there_is_no_memory_for_costs_one_connection() {
    let batch = wire::encode_header(Op::Batch as u8, HUGE);
    // The second is of one chunk.
    let posts = [
        format!("Content-Length: {HUGE}\r\n\r\n"),
        format!("Transfer-Encoding: chunked\r\n\r\n{HUGE:x}\r\n"),
    ]
    .map(|body| format!("POST /batch HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer t\r\n{body}"));
    for more in [4, 20] {
        for post in &posts {
            let mut r = start(&[HTTP]);
            let s = open(r.listening("http"));
            refuses_one(r, more, s, post.as_bytes(), open);
        }

        let r = start(&[]);
        let s = authed(open(r.addr));
        refuses_one(r, more, s, &batch, open);

        // Decrypted first, and appended a record at a time.
        let r = start(&[("OXICACHE_TLS_CERT", SERVER_PEM)]);
        let s = authed(tls_connect(r.addr));
        refuses_one(r, more, s, &batch, tls_connect);
    }
}

/// Have `calls` fail with `errno` in `c`, which ends after ten seconds: a
/// server that starts all the same.
fn refuse(c: &mut Command, calls: &[libc::c_long], errno: libc::c_int) {
    let errno = libc::SECCOMP_RET_ERRNO | errno as u32;
    let jump = (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16;
    let ret = (libc::BPF_RET | libc::BPF_K) as u16;
    // SAFETY: plain values. The first word a filter is given is the number of
    // the call.
    let mut filter = unsafe {
        let mut f = vec![libc::BPF_STMT(
            (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16,
            0,
        )];
        for &call in calls {
            f.push(libc::BPF_JUMP(jump, call as u32, 0, 1));
            f.push(libc::BPF_STMT(ret, errno));
        }
        f.push(libc::BPF_STMT(ret, libc::SECCOMP_RET_ALLOW));
        f
    };
    // SAFETY: the calls are async-signal-safe; the filter is the closure's own.
    unsafe {
        c.pre_exec(move || {
            libc::alarm(10);
            let prog = libc::sock_fprog {
                len: filter.len() as u16,
                filter: filter.as_mut_ptr(),
            };
            let mode = libc::SECCOMP_MODE_FILTER;
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                || libc::prctl(libc::PR_SET_SECCOMP, mode, &prog) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// A server that may lock no memory for its rings, which newer kernels count
/// towards that limit; `hard` is what the limit can be raised to.
fn without_locked_memory(hard: u64) -> Command {
    let mut c = cmd(&[], &[]);
    // SAFETY: the call is async-signal-safe.
    unsafe {
        c.pre_exec(|| {
            // Which root would be exempt by; nobody else has it to lose.
            const CAP_IPC_LOCK: libc::c_ulong = 14;
            libc::prctl(libc::PR_CAPBSET_DROP, CAP_IPC_LOCK, 0, 0, 0);
            Ok(())
        });
    }
    limit(&mut c, libc::RLIMIT_MEMLOCK, 0, hard);
    c
}

/// The rings of a server that ended are counted a moment longer than it runs.
#[test]
fn locked_memory_that_comes_free_soon_is_waited_for() {
    let mut l = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `l` is a live rlimit.
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut l) }, 0);
    let mut r = spawn(without_locked_memory(l.rlim_max));
    std::thread::sleep(Duration::from_millis(200));
    r.limit(libc::RLIMIT_MEMLOCK, l.rlim_max, l.rlim_max);
    r.listening("tcp");
}

/// Rings that go over that limit are not reported as a machine without memory.
#[test]
fn a_limit_on_locked_memory_is_named() {
    let mut c = without_locked_memory(0);
    // SAFETY: the call is async-signal-safe.
    unsafe {
        c.pre_exec(|| {
            // Ends the server on a kernel that does not count them.
            libc::alarm(5);
            Ok(())
        });
    }
    let out = c.output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    if let Some(code) = out.status.code() {
        assert!(code == 1 && err.contains("limit on locked memory"), "{err}");
    }
}

/// Without io_uring the server says so and does not start; it leaves the
/// snapshot where it was. A seccomp profile may also block one of the calls
/// only.
#[test]
fn blocked_io_uring_fails_the_start() {
    let dir = Scratch::new("seccomp");
    let file = dir.join("snapshot");
    let env = [snapshot(&file)];
    start(&env).stop();
    for call in [
        libc::SYS_io_uring_setup,
        libc::SYS_io_uring_register,
        libc::SYS_io_uring_enter,
    ] {
        let mut c = cmd(&[], &env);
        refuse(&mut c, &[call], libc::EPERM);
        let err = exits(c, 1);
        assert!(err.contains("setting up io_uring"), "{err}");
        assert!(file.exists(), "the snapshot is lost");
    }
}

/// SIGHUP has new connections served the certificate now in the file, keeps
/// the old one if that cannot be read, and never ends the server.
#[test]
fn sighup_reloads_the_certificate() {
    let dir = Scratch::new("sighup");
    let pem = dir.join("server.pem");
    std::fs::copy(SERVER_PEM, &pem).unwrap();
    let mut r = start(&[("OXICACHE_TLS_CERT", pem.to_str().unwrap())]);
    let served = |r: &Running| {
        let s = authed(tls_connect(r.addr));
        let cert = s.conn.peer_certificates().unwrap()[0].as_ref().to_vec();
        (s, cert)
    };
    let (mut open, old) = served(&r);

    std::fs::write(&pem, "not a certificate").unwrap();
    signal(&r.child, libc::SIGHUP);
    r.log_until("keeping the old certificate");
    assert_eq!(served(&r).1, old);

    std::fs::copy(RENEWED_PEM, &pem).unwrap();
    signal(&r.child, libc::SIGHUP);
    r.log_until("certificate reloaded");
    assert_ne!(served(&r).1, old);
    // One that was open is not disturbed.
    assert_eq!(ask(&mut open, Op::Ping, b""), OK);
    drop(open);
    r.stop();

    // Without TLS there is nothing to do, and it is no reason to stop.
    let mut r = start(&[]);
    signal(&r.child, libc::SIGHUP);
    r.log_until("nothing to reload");
    assert_eq!(get(r.addr).1, MISS);
}

#[test]
fn tls_cert_must_be_a_readable_pem() {
    for (bad, code) in [("", 2), ("/nonexistent/server.pem", 1), (CA_PEM, 1)] {
        let err = exits(cmd(&[], &[("OXICACHE_TLS_CERT", bad)]), code);
        assert!(err.contains("--tls-cert"), "{bad:?}: {err}");
    }
}
