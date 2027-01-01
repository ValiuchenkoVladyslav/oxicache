//! The `oxicache-cli` binary against an in-process server.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use oxicache_client::Cluster;
use oxicache_server::{Cache, Options, Running, Server};

const SERVER_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

fn cache(bytes: usize, shards: usize) -> Arc<Cache> {
    let [bytes, shards] = [bytes, shards].map(|n| NonZeroUsize::new(n).unwrap());
    Arc::new(Cache::new(bytes, shards))
}

fn start() -> Running {
    start_with(cache(64 << 20, 2), Options::new("t"))
}

fn start_with(cache: Arc<Cache>, opts: Options) -> Running {
    Server::bind("127.0.0.1:0".parse().unwrap(), cache, opts)
        .unwrap()
        .start()
}

/// The HTTP listener of `cache`.
fn start_http(cache: Arc<Cache>, opts: Options) -> Running {
    Server::bind_http("127.0.0.1:0".parse().unwrap(), cache, opts)
        .unwrap()
        .start()
}

/// A server, and the HTTP listener that serves its metrics.
fn start_both() -> (Running, Running) {
    let cache = cache(64 << 20, 2);
    // A clone shares the metrics.
    let opts = Options::new("t");
    (
        start_with(cache.clone(), opts.clone()),
        start_http(cache, opts),
    )
}

fn tls_options() -> Options {
    let tls = oxicache_server::tls::server_config(Path::new(SERVER_PEM)).unwrap();
    Options::new("t").tls(Some(tls))
}

/// The CLI with `flags` and then the words of `args`. Its environment holds
/// the token `t`, and an address that nobody listens on.
fn cli(flags: &[&str], args: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxicache-cli"));
    cmd.args(flags)
        .args(args.split(' '))
        .env("OXICACHE_ADDR", "127.0.0.1:1")
        .env("OXICACHE_TOKEN", "t");
    cmd
}

/// The exit code of `cmd`, its stdout and its stderr.
fn run(cmd: &mut Command) -> (Option<i32>, String, String) {
    let out = cmd.output().unwrap();
    let [stdout, stderr] =
        [out.stdout, out.stderr].map(|o| String::from_utf8_lossy(&o).into_owned());
    (out.status.code(), stdout, stderr)
}

/// What [`cli`] prints, which has to succeed.
#[track_caller]
fn ok(flags: &[&str], args: &str) -> String {
    let (code, stdout, stderr) = run(&mut cli(flags, args));
    assert_eq!(code, Some(0), "{args}: {stderr}");
    stdout
}

/// [`cli`] has to exit with `code` (2 for a usage error), and to say `why`.
#[track_caller]
fn fails(flags: &[&str], args: &str, code: i32, why: &str) {
    let (got, stdout, stderr) = run(&mut cli(flags, args));
    assert_eq!(got, Some(code), "{args}: {stdout}{stderr}");
    assert!(stderr.contains(why), "{args}: {stderr}");
}

/// An address that is a path is a Unix socket's; TLS is not dropped silently
/// for it.
#[test]
fn over_a_unix_socket() {
    let path = std::env::temp_dir().join(format!("oxicache-cli-{}", std::process::id()));
    let server = Server::bind_unix(&path, cache(1 << 20, 1), Options::new("t"))
        .unwrap()
        .start();
    let addr = path.to_str().unwrap();
    let at = ["--addr", addr];
    ok(&at, "set a 1");
    assert_eq!(ok(&at, "get a"), "a: 1\n");
    fails(&at, "--tls-ca ca.pem get a", 1, "without TLS");
    server.shutdown();
    fails(&at, "get a", 1, addr);
}

#[test]
fn get_set_del() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    assert_eq!(ok(&at, "set a 1 b 2"), "OK (2 entries)\n");
    assert_eq!(ok(&at, "get a b zz"), "a: 1\nb: 2\nzz: (nil)\n");
    assert_eq!(ok(&at, "del a zz"), "a: deleted\nzz: (nil)\n");
    assert_eq!(ok(&at, "getdel b"), "b: 2\n");
    assert_eq!(ok(&at, "getdel b zz"), "b: (nil)\nzz: (nil)\n");
    assert_eq!(ok(&at, "add lock me"), "lock: stored\n");
    let added = ok(&at, "add --ttl 30s lock you new x");
    assert_eq!(added, "lock: exists\nnew: stored\n");
    assert_eq!(ok(&at, "get lock"), "lock: me\n");
    assert_eq!(ok(&at, "ttl lock zz"), "lock: no expiry\nzz: (nil)\n");
    assert_eq!(ok(&at, "expire 1h lock"), "lock: updated\n");
    let left = ok(&at, "ttl lock");
    let ms: u64 = left
        .strip_prefix("lock: ")
        .and_then(|s| s.strip_suffix("ms\n"))
        .unwrap_or_else(|| panic!("{left}"))
        .parse()
        .unwrap();
    assert!((3_500_000..=3_600_000).contains(&ms), "{ms}");
    assert_eq!(ok(&at, "persist lock zz"), "lock: persisted\nzz: (nil)\n");
    assert_eq!(ok(&at, "expire 30s lock zz"), "lock: updated\nzz: (nil)\n");
    fails(&at, "expire 0 lock", 2, "longer than zero");
    assert_eq!(ok(&at, "incr n"), "n: 1\n");
    assert_eq!(ok(&at, "incr --by -3 --ttl 1h n m"), "n: -2\nm: -3\n");
    assert_eq!(ok(&at, "decr n"), "n: -3\n");
    assert_eq!(ok(&at, "decr --by 2 n m"), "n: -5\nm: -5\n");
    // A string is not added to.
    fails(&at, "incr lock", 1, "integer");
}

#[test]
fn errors_are_reported() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    fails(&at, "set a", 1, "key value pairs");
    fails(&at, "add a", 1, "key value pairs");
    fails(&["--addr", "127.0.0.1:1"], "get a", 1, "127.0.0.1:1");
    // No token at all is a usage error, before any connection.
    let (code, _, stderr) = run(cli(&at, "get a").env_remove("OXICACHE_TOKEN"));
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("--token"), "{stderr}");
    // A command with nothing to act on is a usage error, not an empty batch.
    for cmd in ["get", "set", "add", "del", "getdel"] {
        fails(&at, cmd, 2, "required");
    }
}

#[test]
fn flags_take_precedence_over_env() {
    let server = start_with(cache(64 << 20, 2), Options::new("s3cret"));
    let addr = server.local_addr().to_string();
    let set = ok(&["--addr", &addr, "--token", "s3cret"], "set k v");
    assert_eq!(set, "OK (1 entries)\n");
    let env = [("OXICACHE_ADDR", &*addr), ("OXICACHE_TOKEN", "s3cret")];
    let (_, stdout, stderr) = run(cli(&[], "get k").envs(env));
    assert_eq!(stdout, "k: v\n", "{stderr}");
    let wrong = ["--addr", &addr, "--token", "wrong"];
    fails(&wrong, "get k", 1, "Unauthorized");
}

#[test]
fn bench_runs() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    let sizes = "--conns 2 --pipeline 2 --batch 4 --keys 50 --value-size 16";
    let bench = format!("bench {sizes} --write-ratio 0.5 --seconds 1 --ttl 30s");
    let stdout = ok(&at, &bench);
    assert!(stdout.contains("req/s"), "{stdout}");
}

/// The hit ratio is of the reads: writes are not misses. With the one key
/// present, every read hits however many writes there are.
#[test]
fn bench_hit_ratio_counts_reads_only() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    ok(&at, "set bench:00000000 v");
    let bench = "bench --conns 1 --pipeline 1 --batch 1 --write-ratio 0.5 --seconds 1 --keys";
    let stdout = ok(&at, &format!("{bench} 1"));
    assert!(stdout.contains("hit ratio 100.0%"), "{stdout}");
    fails(&at, &format!("{bench} 0"), 2, "--keys");
}

#[test]
fn tls_ca_connects_over_tls() {
    let server = start_with(cache(64 << 20, 2), tls_options());
    let port = server.local_addr().port();
    // `localhost` resolves to ::1 too on many hosts; the CLI tries each address.
    let addr = format!("localhost:{port}");
    ok(&["--addr", &addr, "--tls-ca", CA_PEM], "set a 1");
    let addr = format!("127.0.0.1:{port}");
    let got = ok(&["--addr", &addr, "--tls-ca", CA_PEM], "get a");
    assert_eq!(got, "a: 1\n");
    // Without --tls-ca the CLI speaks plain TCP and the TLS server hangs up.
    let at = ["--addr", &addr];
    fails(&at, "get a", 1, &addr);
    let missing = "/nonexistent.pem";
    fails(&at, &format!("--tls-ca {missing} get a"), 1, missing);
}

#[test]
fn set_takes_a_ttl() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    ok(&at, "set --ttl 200ms a 1");
    ok(&at, "set --ttl 1h b 2 c 3");
    thread::sleep(Duration::from_millis(500));
    assert_eq!(ok(&at, "get a b c"), "a: (nil)\nb: 2\nc: 3\n");
    for bad in ["0", "5x", "s", "1y"] {
        fails(&at, &format!("set --ttl {bad} k v"), 2, "--ttl");
    }
}

/// Of one key, which is a call of its own, and of several, which are a batch.
#[test]
fn persist_removes_the_ttl() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    for (keys, persisted, left) in [
        ("a", "a: persisted\n", "a: no expiry\n"),
        (
            "a b",
            "a: persisted\nb: persisted\n",
            "a: no expiry\nb: no expiry\n",
        ),
    ] {
        ok(&at, "set --ttl 1h a 1 b 2");
        assert_eq!(ok(&at, &format!("persist {keys}")), persisted);
        assert_eq!(ok(&at, &format!("ttl {keys}")), left);
    }
}

#[test]
fn set_takes_an_early_refresh_window() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    ok(&at, "set --ttl 1h --early 10ms a 1");
    ok(&at, "set --ttl 1h --early 10ms b 2 c 3");
    assert_eq!(ok(&at, "get a b c"), "a: 1\nb: 2\nc: 3\n");
    // A window of zero is none, not an error; a TTL of zero is.
    ok(&at, "set --ttl 1h --early 0 z 1");
    fails(&at, "set --ttl 0 k v", 2, "longer than zero");
    // It needs a TTL.
    fails(&at, "set --early 1s k v", 2, "--ttl");
}

#[test]
fn stats_reads_the_http_metrics() {
    let (tcp, http) = start_both();
    let at = ["--addr", &tcp.local_addr().to_string()];
    let http_addr = http.local_addr().to_string();
    ok(&at, "set a 1");
    ok(&at, "get a zz");

    let stats = format!("stats --http-addr {http_addr}");
    let stdout = ok(&[], &stats);
    assert!(!stdout.contains("# HELP"), "{stdout}");
    let value = |name: &str| {
        stdout
            .lines()
            .find_map(|l| {
                let mut f = l.split_whitespace();
                (f.next() == Some(name)).then(|| f.next().unwrap().to_string())
            })
            .unwrap_or_else(|| panic!("{name} missing: {stdout}"))
    };
    assert_eq!(value("get_hits_total"), "1");
    assert_eq!(value("get_misses_total"), "1");
    assert_eq!(value("items"), "1");
    assert!(stdout.contains("capacity_bytes"), "{stdout}");
    assert!(stdout.contains("(64.0 MiB)"), "{stdout}");

    // The env variable works like the flag; --raw is the Prometheus text.
    let (code, raw, stderr) = run(cli(&[], "stats --raw").env("OXICACHE_HTTP_ADDR", &http_addr));
    assert_eq!(code, Some(0), "{stderr}");
    let items = "# TYPE oxicache_items gauge\noxicache_items 1\n";
    assert!(raw.contains(items), "{raw}");

    fails(&["--token", "wrong"], &stats, 1, "401");
    fails(&[], "stats", 2, "--http-addr");
}

#[tokio::test(flavor = "multi_thread")]
async fn hot_names_the_hot_key() {
    let (tcp, http) = start_both();
    let http_addr = http.local_addr().to_string();
    let hot = |args| {
        let (code, stdout, stderr) = run(cli(&[], args).env("OXICACHE_HTTP_ADDR", &http_addr));
        assert_eq!(code, Some(0), "{args}: {stderr}");
        stdout
    };
    let stdout = hot("hot");
    assert!(stdout.contains("no key stands out"), "{stdout}");

    let c = Cluster::connect([tcp.local_addr()], "t").await.unwrap();
    // One request a receive, and one receive in 128 sampled.
    for _ in 0..4000 {
        c.del("page:/").await.unwrap();
    }
    let stdout = hot("hot");
    assert!(stdout.contains(" samples over "), "{stdout}");
    let row: Vec<&str> = stdout.lines().last().unwrap().split_whitespace().collect();
    assert_eq!((row[0], row[3]), ("100.00%", "page:/"), "{stdout}");
    let raw = hot("hot --raw");
    assert!(raw.contains("\t6\tpage:/\n"), "{raw}");
}

#[test]
fn stats_over_tls() {
    let http = start_http(cache(64 << 20, 2), tls_options());
    let stats = format!("stats --http-addr localhost:{}", http.local_addr().port());
    let stdout = ok(&["--tls-ca", CA_PEM], &stats);
    assert!(stdout.contains("items"), "{stdout}");
}

/// A server that accepts and then says nothing is not waited for for ever.
#[test]
fn stats_gives_up_on_a_silent_server() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let stats = format!("stats --http-addr {}", silent.local_addr().unwrap());
    let (done, ran) = mpsc::channel();
    thread::spawn(move || done.send(run(&mut cli(&[], &stats))));
    let ran = ran.recv_timeout(Duration::from_secs(20));
    let (code, _, stderr) = ran.expect("still waiting");
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("no answer"), "{stderr}");
}

/// A length that no response can have is an error, not a crash.
#[test]
fn stats_refuses_a_length_that_no_response_has() {
    let odd = TcpListener::bind("127.0.0.1:0").unwrap();
    let stats = format!("stats --http-addr {}", odd.local_addr().unwrap());
    let answers = thread::spawn(move || {
        let (mut s, _) = odd.accept().unwrap();
        let answer = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", usize::MAX);
        s.write_all(answer.as_bytes()).unwrap();
        // Until it hangs up: closed before all is read, the answer could be lost.
        let _ = s.read_to_end(&mut Vec::new());
    });
    fails(&[], &stats, 1, "too large");
    answers.join().unwrap();
}

/// A bench with no connections, no pipeline or empty batches would run
/// nothing and report a rate; each is refused up front, like `--keys 0`.
#[test]
fn bench_refuses_zero_sizes() {
    for flag in ["--conns", "--pipeline", "--batch", "--keys"] {
        fails(&[], &format!("bench {flag} 0"), 2, flag);
    }
}

/// Sets that store nothing are not a rate, in batches as one by one.
#[test]
fn bench_fails_when_its_sets_are_refused() {
    let server = start_with(cache(64 << 10, 1), Options::new("t"));
    let at = ["--addr", &server.local_addr().to_string()];
    let sizes = "--conns 1 --pipeline 1 --value-size 100000";
    for batch in [1, 2] {
        let bench = format!("bench {sizes} --write-ratio 1 --seconds 1 --batch {batch}");
        fails(&at, &bench, 1, "TooLarge");
    }
}

/// `--write-ratio 10` for ten percent would write only.
#[test]
fn bench_refuses_a_write_ratio_that_is_no_fraction() {
    for ratio in ["10", "-0.1", "NaN", "x"] {
        let bench = format!("bench --write-ratio={ratio}");
        fails(&[], &bench, 2, "not a fraction");
    }
}

/// One item's error does not hide the others' answers, which a `getdel` has
/// taken out of the cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_item_leaves_the_others_their_answers() {
    let server = start_with(cache(256 << 20, 1), Options::new("t"));
    let addr = server.local_addr().to_string();
    let c = Cluster::connect([&addr], "t").await.unwrap();
    // Two that do not fit one response.
    for k in ["a", "b"] {
        c.set(k, "x".repeat(40 << 20)).await.unwrap();
    }
    c.set("small", 1u8).await.unwrap();
    let (code, stdout, stderr) = run(&mut cli(&["--addr", &addr], "getdel small a b"));
    assert_eq!(code, Some(1));
    assert!(stdout.starts_with("small: 1\na: xxx"), "{}", &stdout[..20]);
    assert!(stderr.starts_with("Error: b: "), "{stderr}");
    assert!(stderr.ends_with("Error: 1 of 3 keys failed\n"), "{stderr}");
}

#[test]
fn a_value_the_server_refuses_is_named() {
    let server = start_with(cache(64 << 10, 1), Options::new("t"));
    let at = ["--addr", &server.local_addr().to_string()];
    let set = format!("set small 1 big {}", "x".repeat(100 << 10));
    let (code, stdout, stderr) = run(&mut cli(&at, &set));
    assert_eq!(code, Some(1));
    assert_eq!(stdout, "OK (1 entries)\n");
    assert!(stderr.starts_with("Error: big: "), "{stderr}");
    assert!(stderr.ends_with("Error: 1 of 2 keys failed\n"), "{stderr}");
}

/// It may be the default, or a variable that nobody thought of.
#[test]
fn a_server_that_cannot_be_reached_is_named() {
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = nobody.local_addr().unwrap().to_string();
    drop(nobody);
    for addr in [&*addr, "nowhere.invalid:1", "/nowhere/socket"] {
        let (_, _, stderr) = run(cli(&[], "get k").env("OXICACHE_ADDR", addr));
        assert!(stderr.starts_with(&format!("Error: {addr}: ")), "{stderr}");
    }
}

/// `oxicache-cli get .. | head -1` is no crash.
#[test]
fn a_reader_that_hangs_up_is_not_an_error() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let (code, _, stderr) = run(cli(&at, "get zz").stdout(writer));
    assert_eq!((code, &*stderr), (Some(0), ""));
}

/// `oxicache-cli getdel .. 2>/full/disk`: an error line that cannot be written
/// does not end the process before the other keys' answers are printed.
#[test]
fn an_error_that_cannot_be_written_costs_no_answer() {
    let server = start();
    let at = ["--addr", &server.local_addr().to_string()];
    ok(&at, "set text x");
    let full = std::fs::File::create("/dev/full").unwrap();
    let (code, stdout, _) = run(cli(&at, "incr n text").stderr(full));
    assert_eq!((code, &*stdout), (Some(1), "n: 1\n"));
}
