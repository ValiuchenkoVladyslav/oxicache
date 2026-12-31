//! The `oxicache-server` binary: flag and environment configuration, startup,
//! serving and clean shutdown on SIGINT or SIGTERM.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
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

/// The server with `args` and `env`, in zone `a` unless they say otherwise.
fn cmd(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_oxicache-server"));
    c.args(args)
        .env_remove("OXICACHE_TCP_ADDR")
        .env_remove("OXICACHE_HTTP_ADDR")
        .env_remove("OXICACHE_UNIX_SOCKET")
        .env_remove("OXICACHE_CAPACITY")
        .env_remove("OXICACHE_TOKEN")
        .env_remove("OXICACHE_IDLE_TIMEOUT")
        .env_remove("OXICACHE_MAX_CONNS")
        .env_remove("OXICACHE_TLS_CERT")
        .env_remove("OXICACHE_SNAPSHOT")
        .env_remove("OXICACHE_NAME")
        .env_remove("OXICACHE_LOG")
        .env_remove("OXICACHE_LOG_PREFIX")
        .env_remove("OXICACHE_LOG_REPLICAS")
        .env_remove("OXICACHE_LOG_QUEUE")
        .env_remove("OXICACHE_LOG_USER")
        .env_remove("OXICACHE_LOG_PASSWORD")
        .env_remove("OXICACHE_LOG_SASL")
        .env_remove("OXICACHE_LOG_CREDENTIALS")
        .env_remove("OXICACHE_LOG_CA")
        .env_remove("OXICACHE_LOG_CERT")
        .env("OXICACHE_ZONE", "a")
        .env_remove("RUST_LOG")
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

/// Start the server on a random port with `env` and wait until it logs the
/// address; the token is `t` unless `env` sets one.
fn start(env: &[(&str, &str)]) -> Running {
    start_with(&[], env)
}

/// [`start`] with command-line `args` as well.
fn start_with(args: &[&str], env: &[(&str, &str)]) -> Running {
    let mut full = vec![("OXICACHE_TCP_ADDR", "127.0.0.1:0")];
    if !env.iter().any(|(k, _)| *k == "OXICACHE_TOKEN") {
        full.push(("OXICACHE_TOKEN", "t"));
    }
    full.extend_from_slice(env);
    start_cmd(cmd(args, &full))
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
        self.log.push_str(&rest);
        rest.clear();
        self.stderr.read_to_string(&mut rest).unwrap();
        self.log.push_str(&rest);
        let status = self.child.wait().unwrap();
        (status.success(), std::mem::take(&mut self.log))
    }
}

/// AUTH with `token` on `s`: the status, and who the server says it is or why
/// it refused.
fn auth(s: &mut (impl Read + Write), token: &[u8]) -> (Status, Vec<u8>) {
    ask(s, Op::Auth, token)
}

/// Send `op` with `body` on `s`, and read the answer.
fn ask(s: &mut (impl Read + Write), op: Op, body: &[u8]) -> (Status, Vec<u8>) {
    s.write_all(&wire::encode_header(op as u8, body.len()))
        .unwrap();
    s.write_all(body).unwrap();
    let mut hdr = [0u8; wire::HEADER_LEN];
    s.read_exact(&mut hdr).unwrap();
    let (status, len) = wire::decode_header(&hdr);
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).unwrap();
    (Status::from_u8(status).unwrap(), body)
}

/// Who the server at `addr` says it is.
fn identity(addr: SocketAddr) -> wire::Identity {
    let mut s = TcpStream::connect(addr).unwrap();
    let (status, body) = auth(&mut s, b"t");
    assert_eq!(status, Status::Ok);
    wire::Identity::decode(&body).unwrap()
}

/// AUTH with `token`, then GET `key`, on a fresh connection.
fn get_as(addr: SocketAddr, token: &[u8], key: &[u8]) -> (TcpStream, Status, Vec<u8>) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (status, body) = auth(&mut s, token);
    if status != Status::Ok {
        return (s, status, body);
    }
    let (status, value) = ask(&mut s, Op::Get, key);
    (s, status, value)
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

/// A directory of its own for `test`, on tmpfs or on disk.
fn scratch(base: &str, test: &str) -> std::path::PathBuf {
    let dir = std::path::Path::new(base).join(format!("oxicache-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();
    dir
}

#[test]
fn a_snapshot_keeps_the_cache_across_a_restart() {
    for base in ["/dev/shm", env!("CARGO_TARGET_TMPDIR")] {
        let dir = scratch(base, "restart");
        let file = dir.join("snapshot");
        let env = [
            ("OXICACHE_CAPACITY", "4M"),
            ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
        ];
        let r = start(&env);
        assert!(r.log.contains("starting empty"), "{}", r.log);
        let (mut conn, status, _) = get(r.addr, b"k");
        assert_eq!(status, Status::NotFound);
        let set = wire::encode_set(b"k", b"kept");
        assert_eq!(ask(&mut conn, Op::Set, &set), (Status::Ok, vec![]));
        // Saved with a connection still open, which is cut off first.
        let (ok, log) = r.signal("TERM");
        assert!(ok && log.contains("snapshot saved entries=1"), "{log}");
        drop(conn);

        // A start that fails to bind does not lose it.
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap().to_string();
        let err = fails(
            &["--token", "t"],
            &[env[0], env[1], ("OXICACHE_TCP_ADDR", &addr)],
        );
        assert!(err.contains("Address already in use"), "{err}");

        let r = start(&env);
        assert!(r.log.contains("snapshot loaded entries=1"), "{}", r.log);
        assert!(!file.exists(), "loaded once");
        let (_conn, status, value) = get(r.addr, b"k");
        assert_eq!((status, &value[..]), (Status::Ok, &b"kept"[..]));
        let (ok, log) = r.interrupt();
        assert!(ok, "{log}");

        // One that is damaged costs the entries, not the start.
        let whole = std::fs::read(&file).unwrap();
        // The file ends in padding up to a page, which nobody would miss.
        std::fs::write(&file, &whole[..whole.len() - 4096]).unwrap();
        let r = start(&env);
        assert!(r.log.contains("only partly loaded"), "{}", r.log);
        drop(r);

        // Something else there is not the server's to replace.
        std::fs::write(&file, b"my data").unwrap();
        let err = fails(
            &["--token", "t"],
            &[env[0], env[1], ("OXICACHE_TCP_ADDR", "127.0.0.1:0")],
        );
        assert!(err.contains("not a snapshot"), "{err}");
        assert_eq!(std::fs::read(&file).unwrap(), b"my data");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// One that is stopped while it looks for its log leaves the file to the next.
#[test]
fn a_server_stopped_before_it_served_keeps_its_snapshot() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "unserved");
    let file = dir.join("snapshot");
    let env = [
        ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TOKEN", "t"),
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
        ("OXICACHE_LOG", "nats://127.0.0.1:1"),
    ];
    assert!(start(&env[..4]).interrupt().0);
    let had = std::fs::read(&file).unwrap();
    let mut r = spawn(cmd(&[], &env));
    r.log_until("holding the snapshot file");
    let (ok, log) = r.signal("TERM");
    assert!(ok && !log.contains("cache ready"), "{log}");
    assert!(std::fs::read(&file).is_ok_and(|has| has == had), "{log}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A server that cannot get at its snapshot's directory cannot know what is there. It
/// starts all the same if it has a log to tell that to, for which see the tests with
/// brokers.
#[test]
fn a_directory_that_cannot_be_used_fails_the_start_without_a_log() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "unusable");
    std::fs::write(dir.join("file"), b"").unwrap();
    let run = |file: &str, log: &[(&'static str, &str)]| {
        let file = dir.join(file);
        let env = [
            ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
            ("OXICACHE_CAPACITY", "1M"),
            ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
        ];
        let err = fails(&["--token", "t"], &[&env[..], log].concat());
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
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A snapshot that an older version left is as good as none, and goes.
#[test]
fn a_snapshot_of_another_version_is_not_loaded() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "version");
    let file = dir.join("snapshot");
    std::fs::write(&file, b"oxicach2 and what it had").unwrap();
    let r = start(&[("OXICACHE_SNAPSHOT", file.to_str().unwrap())]);
    assert!(r.log.contains("another version"), "{}", r.log);
    assert!(!file.exists());
    drop(r);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What the log is told by flags and by variables, and what does not go together.
#[test]
fn the_log_needs_all_its_settings() {
    let args = |more: &[&'static str]| [&["--token", "t"][..], more].concat();
    let refused = |more: &[&'static str], what: &str| {
        let err = usage_error(&args(more), &[]);
        assert!(err.contains(what), "{more:?}: {err}");
    };
    refused(&["--log-ca", "ca.pem"], "--log ");
    refused(&["--log", "redis://a:1"], "--log <URL>");
    // Not even a password that has no place there is for the log of an
    // orchestrator to show.
    let err = usage_error(&args(&[]), &[("OXICACHE_LOG", "nats://u:hunter2@a:1")]);
    assert!(err.contains("--log <URL>"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
    let log = ["--log", "nats://127.0.0.1:1"];
    let and = |more: &[&'static str]| [&log[..], more].concat();
    refused(&and(&["--log-user", "u"]), "--log-password");
    refused(&and(&["--log-replicas", "0"]), "--log-replicas");
    // Nor is one for the help.
    for env in [
        ("OXICACHE_LOG_PASSWORD", "hunter2"),
        ("OXICACHE_LOG", "nats://u:hunter2@a:1"),
    ] {
        let out = cmd(&["--help"], &[env]).output().unwrap();
        assert!(!String::from_utf8_lossy(&out.stdout).contains("hunter2"));
    }

    let fails = |more: &[&'static str], what: &str| {
        let err = fails(&args(&and(more)), &[("OXICACHE_TCP_ADDR", "127.0.0.1:0")]);
        assert!(err.contains(what), "{more:?}: {err}");
    };
    fails(&["--log-ca", "ca.pem"], "nats+tls://");
    fails(&["--log-credentials", "/nowhere"], "/nowhere");
    fails(&["--log-prefix", "a.b"], "--log-prefix");
    // Its queue would be more than the server may take in all.
    fails(&["--capacity", "63M", "--log-queue", "64M"], "--log-queue");
}

/// With nobody left to read its output, as after a Ctrl-C of
/// `oxicache-server 2>&1 | tee log`, the server still saves its cache.
#[test]
fn a_log_nobody_reads_does_not_cost_the_snapshot() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "broken-pipe");
    let file = dir.join("snapshot");
    let mut child = cmd(
        &["--token", "t", "--tcp-addr", "127.0.0.1:0"],
        &[("OXICACHE_SNAPSHOT", file.to_str().unwrap())],
    )
    .spawn()
    .unwrap();
    let mut log = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(log.any(|l| l.unwrap().contains("listening (tcp)")));
    drop(log);
    drop(child.stderr.take());
    let id = child.id().to_string();
    assert!(Command::new("kill").arg(id).status().unwrap().success());
    let status = child.wait().unwrap();
    assert!(status.success() && file.exists(), "{status}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A snapshot over the limit on file sizes is reported, and nothing of it is
/// left.
#[test]
fn a_snapshot_over_the_file_size_limit_is_an_error() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "file-size");
    let file = dir.join("snapshot");
    let mut c = cmd(
        &["--token", "t", "--tcp-addr", "127.0.0.1:0"],
        &[("OXICACHE_SNAPSHOT", file.to_str().unwrap())],
    );
    limit(&mut c, libc::RLIMIT_FSIZE, 0, 0);
    let mut child = c.spawn().unwrap();
    let mut log = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(log.any(|l| l.unwrap().contains("listening (tcp)")));
    let id = child.id().to_string();
    assert!(Command::new("kill").arg(id).status().unwrap().success());
    log.for_each(drop);
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{}: {err}", out.status);
    assert!(err.contains("File too large"), "{err}");
    assert!(!dir.join("snapshot.tmp").exists() && !file.exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A server that may not start its threads (`--pids-limit`, `TasksMax=`, too few
/// for its CPUs) does not start, and leaves the snapshot. One that may start no
/// more by the time it stops has no need to.
#[test]
fn a_limit_on_threads_costs_no_snapshot() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "threads");
    let file = dir.join("snapshot");
    let env = [
        ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_HTTP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TOKEN", "t"),
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
    ];
    let mut r = start_cmd(cmd(&[], &env));
    r.listening("http");
    let none = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // Root is exempt from this one.
    // SAFETY: a live rlimit, and no room for the old one.
    let set = unsafe {
        let pid = r.child.id() as libc::pid_t;
        libc::prlimit(pid, libc::RLIMIT_NPROC, &none, std::ptr::null_mut())
    };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
    let (ok, log) = r.signal("TERM");
    assert!(ok && file.exists(), "{log}");

    let mut c = cmd(&[], &env);
    let calls = [libc::SYS_clone, libc::SYS_clone3];
    refuse(&mut c, &calls, libc::EAGAIN);
    let out = c.output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("starting a thread"), "{err}");
    assert!(file.exists(), "the snapshot is lost");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `--unix-socket` is one more way to the same cache, open before the
/// server says it listens, and gone with it.
#[test]
fn a_unix_socket_reaches_the_cache() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "unix");
    let path = dir.join("sock");
    let mut r = start(&[("OXICACHE_UNIX_SOCKET", path.to_str().unwrap())]);
    r.log_until("listening (unix) addr=");
    let mut s = std::os::unix::net::UnixStream::connect(&path).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let set = wire::encode_set(b"k", b"v");
    assert_eq!(auth(&mut s, b"t").0, Status::Ok);
    assert_eq!(ask(&mut s, Op::Set, &set), (Status::Ok, vec![]));
    let (_conn, status, value) = get(r.addr, b"k");
    assert_eq!((status, &value[..]), (Status::Ok, &b"v"[..]));
    let (ok, log) = r.signal("TERM");
    assert!(ok, "{log}");
    assert!(!path.exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A server started before the one it replaces is done waits for it and
/// has its entries; a signal ends the wait.
#[test]
fn a_replacement_waits_for_the_snapshot() {
    let dir = scratch("/dev/shm", "replace");
    let file = dir.join("snapshot");
    let env = [
        ("OXICACHE_CAPACITY", "4M"),
        ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TOKEN", "t"),
        ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
    ];
    let old = start(&env);
    let (mut conn, ..) = get(old.addr, b"k");
    let set = wire::encode_set(b"k", b"kept");
    ask(&mut conn, Op::Set, &set);

    let waiting = || {
        let mut r = spawn(cmd(&[], &env));
        r.log_until("waiting for the server");
        r
    };
    let (ok, log) = waiting().signal("TERM");
    assert!(ok && !log.contains("cache ready"), "{log}");

    let mut new = waiting();
    // Its connection is still open: it drains, then saves.
    let (ok, log) = old.signal("TERM");
    assert!(ok && log.contains("snapshot saved entries=1"), "{log}");
    new.log_until("snapshot loaded entries=1");
    drop(new);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_snapshot_that_could_not_be_saved_fails_the_start() {
    let err = fails(
        &["--token", "t", "--snapshot", "/nonexistent/snapshot"],
        &[("OXICACHE_TCP_ADDR", "127.0.0.1:0")],
    );
    assert!(err.contains("--snapshot: /nonexistent/snapshot"), "{err}");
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

/// The message is lost with stderr, and not the exit status with it.
#[test]
fn a_failure_that_cannot_be_reported_is_no_crash() {
    let mut c = cmd(&["--tls-cert", "/nonexistent.pem", "--token", "t"], &[]);
    let status = c
        .stderr(std::fs::File::create("/dev/full").unwrap())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(1));
}

/// Run to exit with `env` (plus `args`) and return its stderr; the
/// exit must be a failure.
fn fails(args: &[&str], env: &[(&str, &str)]) -> String {
    let out = cmd(args, env).output().unwrap();
    assert!(!out.status.success(), "{args:?} {env:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// [`fails`], where the failure must be a usage error (exit status 2): the
/// configuration was refused before the server started.
fn usage_error(args: &[&str], env: &[(&str, &str)]) -> String {
    let out = cmd(args, env).output().unwrap();
    assert_eq!(out.status.code(), Some(2), "{args:?} {env:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn flags_configure_and_win_over_the_environment() {
    // A bad variable is not read when its flag is given.
    let r = start_with(
        &["--capacity", "2M", "--token", "flag", "--max-conns", "5"],
        &[("OXICACHE_CAPACITY", "1X"), ("OXICACHE_TOKEN", "env")],
    );
    assert!(r.log.contains("capacity=2097152"), "{}", r.log);
    assert!(r.log.contains("max_conns=5"), "{}", r.log);
    let (_c, status, _) = get_as(r.addr, b"flag", b"k");
    assert_eq!(status, Status::NotFound);
    let (_c, status, _) = get_as(r.addr, b"env", b"k");
    assert_eq!(status, Status::Unauthorized);
}

#[test]
fn token_is_required_and_non_empty() {
    let cap = ("OXICACHE_CAPACITY", "1M");
    for (args, env) in [
        (&[][..], &[cap][..]),
        (&[], &[cap, ("OXICACHE_TOKEN", "")]),
        (&["--token", ""], &[cap]),
    ] {
        let err = usage_error(args, env);
        assert!(err.contains("--token"), "{args:?} {env:?}: {err}");
    }
}

/// One that no client could present is refused at the start, and not printed.
#[test]
fn a_token_is_as_long_as_auth_takes() {
    let token = "t".repeat(4096);
    let r = start(&[("OXICACHE_TOKEN", &token)]);
    let (_c, status, _) = get_as(r.addr, token.as_bytes(), b"k");
    assert_eq!(status, Status::NotFound);
    let err = fails(&[], &[("OXICACHE_TOKEN", &format!("{token}t"))]);
    assert_eq!(err, "Error: the token must be 1 to 4096 bytes\n");
}

/// Such as from a file that ends in a line end. Every request would be refused.
#[test]
fn a_token_that_no_header_can_carry_is_refused_with_http() {
    let http = ("OXICACHE_HTTP_ADDR", "127.0.0.1:0");
    // No address of this machine: one that is not refused fails all the same.
    let nowhere = ("OXICACHE_TCP_ADDR", "192.0.2.1:1");
    for token in ["t\n", "t ", " t", "t\r", "a\tb\u{1}"] {
        let err = fails(&[], &[("OXICACHE_TOKEN", token), http, nowhere]);
        assert!(err.contains("cannot be sent over HTTP"), "{token:?}: {err}");
        let r = start(&[("OXICACHE_TOKEN", token)]);
        let (_c, status, _) = get_as(r.addr, token.as_bytes(), b"k");
        assert_eq!(status, Status::NotFound);
    }
    start(&[("OXICACHE_TOKEN", "a\tb é"), http]);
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
    let r = start(&[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_ZONE", "eu-1a")]);
    let first = identity(r.addr);
    assert_eq!(
        (&*first.name, &*first.zone, &*first.version),
        (host.to_str().unwrap(), "eu-1a", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(identity(r.addr), first, "the same for every connection");
    let instance = format!("instance={:016x}", first.instance);
    assert!(r.log.contains(&instance), "{}", r.log);

    let named = &["--name", "cache-0", "--zone", "b"];
    let r = start_with(
        named,
        &[("OXICACHE_CAPACITY", "1M"), ("OXICACHE_NAME", "x")],
    );
    let second = identity(r.addr);
    assert_eq!((&*second.name, &*second.zone), ("cache-0", "b"));
    assert_ne!(second.instance, first.instance, "of its own at each start");
}

#[test]
fn the_zone_is_required() {
    let mut c = cmd(&["--token", "t"], &[]);
    let out = c.env_remove("OXICACHE_ZONE").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--zone"), "{err}");
}

#[test]
fn rejects_bad_values_naming_the_flag() {
    let token = ("OXICACHE_TOKEN", "t");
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
        let err = usage_error(&[], &[token, (&var, bad)]);
        assert!(err.contains(&format!("--{flag}")), "{var}={bad}: {err}");
    }
    let err = usage_error(&["--capacity", "1X"], &[token]);
    assert!(err.contains("--capacity"), "{err}");
}

#[cfg(unix)]
#[test]
fn a_value_that_is_not_utf8_is_refused_not_ignored() {
    use std::os::unix::ffi::OsStrExt;
    let out = cmd(&[], &[("OXICACHE_TOKEN", "t")])
        .env("OXICACHE_CAPACITY", std::ffi::OsStr::from_bytes(b"1\xffM"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "a usage error");
}

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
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
    let mut r = start(&[
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_HTTP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TOKEN", "t0k"),
    ]);
    let h = r.listening("http");
    assert_ne!(h, r.addr);
    assert_eq!(http(h, "GET", "/health", None, b""), (200, vec![]));
    let set = wire::encode_set(b"k", b"v");
    assert_eq!(http(h, "POST", "/set", None, &set).0, 401);
    assert_eq!(http(h, "POST", "/set", Some("t0k"), &set), (200, vec![]));
    // The same cache is behind both front ends.
    let (_conn, status, value) = get_as(r.addr, b"t0k", b"k");
    assert_eq!((status, &value[..]), (Status::Ok, &b"v"[..]));
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    assert!(log.contains("http="), "{log}");
    assert!(log.contains("listening (http)"), "{log}");
}

#[test]
fn http_bind_failure_is_fatal() {
    let r = start(&[("OXICACHE_CAPACITY", "1M")]);
    let err = fails(
        &[],
        &[
            ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
            ("OXICACHE_TOKEN", "t"),
            ("OXICACHE_CAPACITY", "1M"),
            ("OXICACHE_HTTP_ADDR", &r.addr.to_string()),
        ],
    );
    let what = format!("Error: binding {}: Address already in use", r.addr);
    assert!(err.starts_with(&what), "{err}");
}

/// The sockets of a server that was killed are there a moment longer than itself.
#[test]
fn an_address_that_comes_free_soon_is_waited_for() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    let args = ["--token", "t", "--capacity", "1M"];
    let mut r = spawn(cmd(&args, &[("OXICACHE_TCP_ADDR", &addr.to_string())]));
    std::thread::sleep(Duration::from_millis(200));
    drop(taken);
    assert_eq!(r.listening("tcp"), addr);
}

#[test]
fn rust_log_sets_the_level_and_a_pipe_gets_no_colour() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "log");
    let file = dir.join("snapshot");
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    // Logs about its snapshot, then exits over the address in use.
    let log = |env: &[(&str, &str)]| {
        let args = ["--token", "t", "--capacity", "1M", "--tcp-addr", &addr];
        let mut c = cmd(&args, env);
        let out = c.arg("--snapshot").arg(&file).output().unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stdout).unwrap()
    };
    let info = log(&[]);
    assert!(info.contains(" INFO oxicache_server: "), "{info}");
    assert!(!info.contains('\x1b'), "{info}");
    assert_eq!(log(&[("RUST_LOG", "warn")]), "");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The soft limit on open files that the server started by `c` runs with, and
/// its log.
fn open_files(c: Command) -> (u64, String) {
    let r = start_cmd(c);
    let limits = std::fs::read_to_string(format!("/proc/{}/limits", r.child.id())).unwrap();
    let line = limits.lines().find(|l| l.starts_with("Max open files"));
    let soft = line.unwrap().split_whitespace().nth(3).unwrap();
    (soft.parse().unwrap(), r.interrupt().1)
}

#[test]
fn the_open_file_limit_is_raised_to_what_max_conns_takes() {
    // The server with `soft` and `hard` limits on its open files.
    let limited = |soft: u64, hard: u64| {
        let args = ["--token", "t", "--capacity", "1M", "--max-conns", "300"];
        let mut c = cmd(&args, &[("OXICACHE_TCP_ADDR", "127.0.0.1:0")]);
        limit(&mut c, libc::RLIMIT_NOFILE, soft, hard);
        open_files(c)
    };
    let (soft, log) = limited(128, 1024);
    assert!((364..1024).contains(&soft), "{soft}");
    assert!(!log.contains("open files"), "{log}");
    let (soft, log) = limited(128, 200);
    assert_eq!(soft, 200);
    assert!(log.contains("limit on open files is too low"), "{log}");
}

/// A cap far past any number of connections means "as many as you can": the
/// soft limit on open files goes up to the hard one, with a warning.
#[test]
fn an_endless_connection_cap_raises_the_open_file_limit() {
    let max = usize::MAX.to_string();
    let args = ["--token", "t", "--capacity", "1M", "--max-conns", &max];
    let mut c = cmd(&args, &[("OXICACHE_TCP_ADDR", "127.0.0.1:0")]);
    limit(&mut c, libc::RLIMIT_NOFILE, 128, 1024);
    let (soft, log) = open_files(c);
    assert_eq!(soft, 1024);
    assert!(log.contains("limit on open files is too low"), "{log}");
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
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    rustls::StreamOwned::new(conn, s)
}

#[test]
fn tls_cert_enables_tls_on_both_listeners() {
    let mut r = start(&[
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_HTTP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TLS_CERT", SERVER_PEM),
    ]);
    let h = r.listening("http");
    let mut s = tls_connect(r.addr);
    assert_eq!(auth(&mut s, b"t").0, Status::Ok);
    assert_eq!(ask(&mut s, Op::Ping, b""), (Status::Ok, vec![]));
    let mut s = tls_connect(h);
    s.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut raw = Vec::new();
    let _ = s.read_to_end(&mut raw);
    assert!(
        raw.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&raw)
    );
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

/// Let `r` have `more` bytes of address space than it has.
fn limit_memory(r: &Running, more: u64) {
    let pid = r.child.id();
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).unwrap();
    let pages: u64 = statm.split_whitespace().next().unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.cast_unsigned();
    let l = libc::rlimit {
        rlim_cur: pages * page + more,
        rlim_max: libc::RLIM_INFINITY,
    };
    // SAFETY: a live rlimit, and no room for the old one.
    let set =
        unsafe { libc::prlimit(pid.cast_signed(), libc::RLIMIT_AS, &l, std::ptr::null_mut()) };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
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
    let authed = || {
        let mut s = open(r.addr);
        assert_eq!(auth(&mut s, b"t").0, Status::Ok);
        s
    };
    // Dealt out in turn: the worker of `s` has another one of these.
    let workers = std::thread::available_parallelism().unwrap().get();
    let mut others: Vec<S> = (0..workers).map(|_| authed()).collect();
    let set = wire::encode_set(b"k", b"kept");
    assert_eq!(ask(&mut others[0], Op::Set, &set), (Status::Ok, vec![]));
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

    others.push(authed());
    for s in &mut others {
        assert_eq!(ask(s, Op::Get, b"k"), (Status::Ok, b"kept".to_vec()));
    }
    drop(others);
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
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
    let plain = |addr| {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s
    };
    let batch = wire::encode_header(Op::Batch as u8, HUGE);
    // The second is of one chunk.
    let posts = [
        format!("Content-Length: {HUGE}\r\n\r\n"),
        format!("Transfer-Encoding: chunked\r\n\r\n{HUGE:x}\r\n"),
    ]
    .map(|body| format!("POST /batch HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer t\r\n{body}"));
    for more in [4, 20] {
        for post in &posts {
            let mut r = start(&[("OXICACHE_HTTP_ADDR", "127.0.0.1:0")]);
            let s = plain(r.listening("http"));
            refuses_one(r, more, s, post.as_bytes(), plain);
        }

        let r = start(&[]);
        let mut s = plain(r.addr);
        assert_eq!(auth(&mut s, b"t").0, Status::Ok);
        refuses_one(r, more, s, &batch, plain);

        // Decrypted first, and appended a record at a time.
        let r = start(&[("OXICACHE_TLS_CERT", SERVER_PEM)]);
        let mut s = tls_connect(r.addr);
        assert_eq!(auth(&mut s, b"t").0, Status::Ok);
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
    let args = ["--token", "t", "--tcp-addr", "127.0.0.1:0"];
    let mut c = cmd(&args, &[("OXICACHE_CAPACITY", "1M")]);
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
    l.rlim_cur = l.rlim_max;
    let pid = r.child.id().cast_signed();
    // SAFETY: as above, and no old limit is asked for.
    let raised = unsafe { libc::prlimit(pid, libc::RLIMIT_MEMLOCK, &l, std::ptr::null_mut()) };
    assert_eq!(raised, 0);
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
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "seccomp");
    let file = dir.join("snapshot");
    let env = [
        ("OXICACHE_TCP_ADDR", "127.0.0.1:0"),
        ("OXICACHE_TOKEN", "t"),
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_SNAPSHOT", file.to_str().unwrap()),
    ];
    assert!(start_cmd(cmd(&[], &env)).interrupt().0);
    for call in [
        libc::SYS_io_uring_setup,
        libc::SYS_io_uring_register,
        libc::SYS_io_uring_enter,
    ] {
        let mut c = cmd(&[], &env);
        refuse(&mut c, &[call], libc::EPERM);
        let out = c.output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{err}");
        assert!(err.contains("setting up io_uring"), "{err}");
        assert!(file.exists(), "the snapshot is lost");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// SIGHUP has new connections served the certificate now in the file, keeps
/// the old one if that cannot be read, and never ends the server.
#[test]
fn sighup_reloads_the_certificate() {
    let dir = scratch(env!("CARGO_TARGET_TMPDIR"), "sighup");
    let pem = dir.join("server.pem");
    std::fs::copy(SERVER_PEM, &pem).unwrap();
    let mut r = start(&[
        ("OXICACHE_CAPACITY", "1M"),
        ("OXICACHE_TLS_CERT", pem.to_str().unwrap()),
    ]);
    let hangup = |r: &Running| {
        let pid = r.child.id() as libc::pid_t;
        // SAFETY: plain syscall, for a child not yet waited for.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGHUP) }, 0);
    };
    let served = |r: &Running| {
        let mut s = tls_connect(r.addr);
        assert_eq!(auth(&mut s, b"t").0, Status::Ok);
        let cert = s.conn.peer_certificates().unwrap()[0].as_ref().to_vec();
        (s, cert)
    };
    let (mut open, old) = served(&r);

    std::fs::write(&pem, "not a certificate").unwrap();
    hangup(&r);
    r.log_until("keeping the old certificate");
    assert_eq!(served(&r).1, old);

    std::fs::copy(RENEWED_PEM, &pem).unwrap();
    hangup(&r);
    r.log_until("certificate reloaded");
    assert_ne!(served(&r).1, old);
    // One that was open is not disturbed.
    assert_eq!(ask(&mut open, Op::Ping, b""), (Status::Ok, vec![]));
    drop(open);
    let (ok, log) = r.interrupt();
    assert!(ok, "{log}");
    std::fs::remove_dir_all(&dir).unwrap();

    // Without TLS there is nothing to do, and it is no reason to stop.
    let mut r = start(&[("OXICACHE_CAPACITY", "1M")]);
    hangup(&r);
    r.log_until("nothing to reload");
    assert_eq!(get(r.addr, b"k").1, Status::NotFound);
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
        assert!(err.contains("--tls-cert"), "{bad:?}: {err}");
    }
}
