//! The `oxicache-cli` binary against an in-process server.

use std::num::NonZeroUsize;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use oxicache_server::{Cache, Options, Running, Server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SERVER_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/server.pem");
const CA_PEM: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/tls/ca.pem");

fn cache(bytes: usize, shards: usize) -> Arc<Cache> {
    let [bytes, shards] = [bytes, shards].map(|n| NonZeroUsize::new(n).unwrap());
    Arc::new(Cache::new(bytes, shards))
}

fn start(token: &[u8]) -> Running {
    start_with(cache(64 << 20, 2), Options::new(token.to_vec()))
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

/// Run the CLI on a blocking thread, off the test's runtime.
async fn cli(args: &[&str], env: &[(&str, &str)]) -> Output {
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    let env: Vec<(String, String)> = env
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_oxicache-cli"))
            .args(&args)
            .env_remove("OXICACHE_ADDR")
            .env_remove("OXICACHE_TOKEN")
            .envs(env)
            .output()
            .unwrap()
    })
    .await
    .unwrap()
}

fn text(o: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

/// An address that is a path is a Unix socket's; TLS is not dropped silently
/// for it.
#[tokio::test(flavor = "multi_thread")]
async fn over_a_unix_socket() {
    let path = std::env::temp_dir().join(format!("oxicache-cli-{}", std::process::id()));
    let cache = cache(1 << 20, 1);
    let server = Server::bind_unix(&path, cache, Options::new("t"))
        .unwrap()
        .start();
    let addr = path.to_str().unwrap();
    let env = [("OXICACHE_TOKEN", "t"), ("OXICACHE_ADDR", addr)];
    let out = cli(&["set", "a", "1"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    let out = cli(&["get", "a"], &env).await;
    assert_eq!(text(&out).0, "a: 1\n");
    let out = cli(&["--tls-ca", "ca.pem", "get", "a"], &env).await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("without TLS"), "{}", text(&out).1);
    server.shutdown();
    let out = cli(&["get", "a"], &env).await;
    assert!(!out.status.success());
}

#[tokio::test(flavor = "multi_thread")]
async fn get_set_del() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let out = cli(&["--addr", &addr, "set", "a", "1", "b", "2"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "OK (2 entries)\n");
    let out = cli(&["--addr", &addr, "get", "a", "b", "zz"], &env).await;
    assert!(out.status.success());
    assert_eq!(text(&out).0, "a: 1\nb: 2\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "del", "a", "zz"], &env).await;
    assert!(out.status.success());
    assert_eq!(text(&out).0, "a: deleted\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "getdel", "b"], &env).await;
    assert!(out.status.success());
    assert_eq!(text(&out).0, "b: 2\n");
    let out = cli(&["--addr", &addr, "getdel", "b", "zz"], &env).await;
    assert!(out.status.success());
    assert_eq!(text(&out).0, "b: (nil)\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "add", "lock", "me"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "lock: stored\n");
    let out = cli(
        &[
            "--addr", &addr, "add", "--ttl", "30s", "lock", "you", "new", "x",
        ],
        &env,
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "lock: exists\nnew: stored\n");
    let out = cli(&["--addr", &addr, "get", "lock"], &env).await;
    assert_eq!(text(&out).0, "lock: me\n");
    let out = cli(&["--addr", &addr, "ttl", "lock", "zz"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "lock: no expiry\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "expire", "1h", "lock"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "lock: updated\n");
    let out = cli(&["--addr", &addr, "ttl", "lock"], &env).await;
    let (stdout, _) = text(&out);
    let ms: u64 = stdout
        .strip_prefix("lock: ")
        .and_then(|s| s.strip_suffix("ms\n"))
        .unwrap_or_else(|| panic!("{stdout}"))
        .parse()
        .unwrap();
    assert!((3_500_000..=3_600_000).contains(&ms), "{ms}");
    let out = cli(&["--addr", &addr, "persist", "lock", "zz"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "lock: persisted\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "expire", "30s", "lock", "zz"], &env).await;
    assert_eq!(text(&out).0, "lock: updated\nzz: (nil)\n");
    let out = cli(&["--addr", &addr, "expire", "0", "lock"], &env).await;
    assert!(!out.status.success(), "a TTL of zero is refused");
    let out = cli(&["--addr", &addr, "incr", "n"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "n: 1\n");
    let args = [
        "--addr", &addr, "incr", "--by", "-3", "--ttl", "1h", "n", "m",
    ];
    let out = cli(&args, &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "n: -2\nm: -3\n");
    let out = cli(&["--addr", &addr, "decr", "n"], &env).await;
    assert_eq!(text(&out).0, "n: -3\n");
    let out = cli(&["--addr", &addr, "decr", "--by", "2", "n", "m"], &env).await;
    assert_eq!(text(&out).0, "n: -5\nm: -5\n");
    let out = cli(&["--addr", &addr, "incr", "lock"], &env).await;
    assert!(!out.status.success(), "a string is not added to");
    assert!(text(&out).1.contains("integer"), "{}", text(&out).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_are_reported() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let out = cli(&["--addr", &addr, "--token", "t", "set", "a"], &[]).await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("key value pairs"));
    let out = cli(&["--addr", &addr, "--token", "t", "add", "a"], &[]).await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("key value pairs"));
    let out = cli(&["--addr", "127.0.0.1:1", "--token", "t", "get", "a"], &[]).await;
    assert!(!out.status.success());
    // No token at all is a usage error, before any connection.
    let out = cli(&["--addr", &addr, "get", "a"], &[]).await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("--token"), "{}", text(&out).1);
    // A command with nothing to act on is a usage error, not an empty batch.
    for cmd in ["get", "set", "add", "del", "getdel"] {
        let out = cli(&["--addr", &addr, "--token", "t", cmd], &[]).await;
        assert!(!out.status.success(), "{cmd} with no keys");
        assert!(text(&out).1.contains("required"), "{}", text(&out).1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn flags_take_precedence_over_env() {
    let server = start(b"s3cret");
    let addr = server.local_addr().to_string();
    let out = cli(
        &["--addr", &addr, "--token", "s3cret", "set", "k", "v"],
        &[
            ("OXICACHE_ADDR", "127.0.0.1:1"),
            ("OXICACHE_TOKEN", "other"),
        ],
    )
    .await;
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert_eq!(stdout, "OK (1 entries)\n");
    let out = cli(
        &["get", "k"],
        &[("OXICACHE_ADDR", &addr), ("OXICACHE_TOKEN", "s3cret")],
    )
    .await;
    assert_eq!(text(&out).0, "k: v\n");
    let out = cli(&["--addr", &addr, "--token", "wrong", "get", "k"], &[]).await;
    assert!(!out.status.success(), "unauthenticated");
    assert!(text(&out).1.contains("Unauthorized"), "{}", text(&out).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn bench_runs() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let out = cli(
        &[
            "--addr",
            &addr,
            "--token",
            "t",
            "bench",
            "--conns",
            "2",
            "--pipeline",
            "2",
            "--batch",
            "4",
            "--keys",
            "50",
            "--value-size",
            "16",
            "--write-ratio",
            "0.5",
            "--seconds",
            "1",
            "--ttl",
            "30s",
        ],
        &[],
    )
    .await;
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("req/s"), "{stdout}");
}

/// The hit ratio is of the reads: writes are not misses. With the one key
/// present, every read hits however many writes there are.
#[tokio::test(flavor = "multi_thread")]
async fn bench_hit_ratio_counts_reads_only() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let out = cli(&["--addr", &addr, "set", "bench:00000000", "v"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    let bench = |keys: &'static str| {
        let addr = addr.clone();
        async move {
            let args = [
                "--addr",
                &addr,
                "bench",
                "--conns",
                "1",
                "--pipeline",
                "1",
                "--batch",
                "1",
                "--keys",
                keys,
                "--write-ratio",
                "0.5",
                "--seconds",
                "1",
            ];
            cli(&args, &env).await
        }
    };
    let out = bench("1").await;
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("hit ratio 100.0%"), "{stdout}");
    let out = bench("0").await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("--keys"), "{}", text(&out).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_ca_connects_over_tls() {
    let tls = oxicache_server::tls::server_config(std::path::Path::new(SERVER_PEM)).unwrap();
    let server = start_with(cache(64 << 20, 2), Options::new("t").tls(Some(tls)));
    let port = server.local_addr().port();
    let env = [("OXICACHE_TOKEN", "t")];
    // `localhost` resolves to ::1 too on many hosts; the CLI tries each address.
    let addr = format!("localhost:{port}");
    let out = cli(
        &["--addr", &addr, "--tls-ca", CA_PEM, "set", "a", "1"],
        &env,
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    let addr = format!("127.0.0.1:{port}");
    let out = cli(&["--addr", &addr, "--tls-ca", CA_PEM, "get", "a"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert_eq!(text(&out).0, "a: 1\n");
    // Without --tls-ca the CLI speaks plain TCP and the TLS server hangs up.
    let out = cli(&["--addr", &addr, "get", "a"], &env).await;
    assert!(!out.status.success());
    let out = cli(
        &["--addr", &addr, "--tls-ca", "/nonexistent.pem", "get", "a"],
        &env,
    )
    .await;
    assert!(!out.status.success());
    assert!(
        text(&out).1.contains("/nonexistent.pem"),
        "{}",
        text(&out).1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn set_takes_a_ttl() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let out = cli(&["--addr", &addr, "set", "--ttl", "200ms", "a", "1"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    let out = cli(
        &["--addr", &addr, "set", "--ttl", "1h", "b", "2", "c", "3"],
        &env,
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let out = cli(&["--addr", &addr, "get", "a", "b", "c"], &env).await;
    assert_eq!(text(&out).0, "a: (nil)\nb: 2\nc: 3\n");
    for bad in ["0", "5x", "s", "1y"] {
        let out = cli(&["--addr", &addr, "set", "--ttl", bad, "k", "v"], &env).await;
        assert!(!out.status.success(), "--ttl {bad}");
        assert!(text(&out).1.contains("--ttl"), "{}", text(&out).1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn set_takes_an_early_refresh_window() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let set = ["--addr", &addr, "set", "--ttl", "1h", "--early", "10ms"];
    let out = cli(&[&set[..], &["a", "1"]].concat(), &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    let out = cli(&[&set[..], &["b", "2", "c", "3"]].concat(), &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    let out = cli(&["--addr", &addr, "get", "a", "b", "c"], &env).await;
    assert_eq!(text(&out).0, "a: 1\nb: 2\nc: 3\n");
    // A window of zero is none, not an error; a TTL of zero is.
    let out = cli(
        &[
            &["--addr", &addr, "set", "--ttl", "1h", "--early", "0"][..],
            &["z", "1"],
        ]
        .concat(),
        &env,
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    let out = cli(&["--addr", &addr, "set", "--ttl", "0", "k", "v"], &env).await;
    assert!(!out.status.success(), "a TTL of zero");
    let out = cli(&["--addr", &addr, "set", "--early", "1s", "k", "v"], &env).await;
    assert!(!out.status.success(), "--early needs --ttl");
    assert!(text(&out).1.contains("--ttl"), "{}", text(&out).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn stats_reads_the_http_metrics() {
    let cache = cache(64 << 20, 2);
    // A clone shares the metrics, which the HTTP listener serves.
    let opts = Options::new("t");
    let tcp = start_with(cache.clone(), opts.clone());
    let http = start_http(cache, opts);
    let addr = tcp.local_addr().to_string();
    let http_addr = http.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let out = cli(&["--addr", &addr, "set", "a", "1"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    cli(&["--addr", &addr, "get", "a", "zz"], &env).await;

    let out = cli(&["stats", "--http-addr", &http_addr], &env).await;
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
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
    let out = cli(
        &["stats", "--raw"],
        &[("OXICACHE_TOKEN", "t"), ("OXICACHE_HTTP_ADDR", &http_addr)],
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert!(
        text(&out)
            .0
            .contains("# TYPE oxicache_items gauge\noxicache_items 1\n")
    );

    let out = cli(
        &["--token", "wrong", "stats", "--http-addr", &http_addr],
        &[],
    )
    .await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("401"), "{}", text(&out).1);
    let out = cli(&["stats"], &env).await;
    assert!(!out.status.success());
    assert!(text(&out).1.contains("--http-addr"), "{}", text(&out).1);
}

#[tokio::test(flavor = "multi_thread")]
async fn hot_names_the_hot_key() {
    let cache = cache(64 << 20, 2);
    // A clone shares the metrics, which the HTTP listener serves.
    let opts = Options::new("t");
    let tcp = start_with(cache.clone(), opts.clone());
    let http = start_http(cache, opts);
    let http_addr = http.local_addr().to_string();
    let env = [
        ("OXICACHE_TOKEN", "t"),
        ("OXICACHE_HTTP_ADDR", http_addr.as_str()),
    ];
    let out = cli(&["hot"], &env).await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert!(text(&out).0.contains("no key stands out"), "{out:?}");

    let c = oxicache_client::Cluster::connect([tcp.local_addr()], "t")
        .await
        .unwrap();
    // One request a receive, and one receive in 128 sampled.
    for _ in 0..4000 {
        c.del("page:/").await.unwrap();
    }
    let out = cli(&["hot"], &env).await;
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains(" samples over "), "{stdout}");
    let row: Vec<&str> = stdout.lines().last().unwrap().split_whitespace().collect();
    assert_eq!((row[0], row[3]), ("100.00%", "page:/"), "{stdout}");
    let out = cli(&["hot", "--raw"], &env).await;
    assert!(text(&out).0.contains("\t6\tpage:/\n"), "{out:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stats_over_tls() {
    let tls = oxicache_server::tls::server_config(std::path::Path::new(SERVER_PEM)).unwrap();
    let http = start_http(cache(64 << 20, 2), Options::new("t").tls(Some(tls)));
    let http_addr = format!("localhost:{}", http.local_addr().port());
    let out = cli(
        &["--tls-ca", CA_PEM, "stats", "--http-addr", &http_addr],
        &[("OXICACHE_TOKEN", "t")],
    )
    .await;
    assert!(out.status.success(), "{}", text(&out).1);
    assert!(text(&out).0.contains("items"), "{}", text(&out).0);
}

/// A server that accepts and then says nothing is not waited for for ever.
#[tokio::test(flavor = "multi_thread")]
async fn stats_gives_up_on_a_silent_server() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap().to_string();
    let args = ["--token", "t", "stats", "--http-addr", &addr];
    let out = tokio::time::timeout(Duration::from_secs(20), cli(&args, &[]))
        .await
        .expect("still waiting");
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out).1.contains("no answer"), "{}", text(&out).1);
}

/// A length that no response can have is an error, not a crash.
#[tokio::test(flavor = "multi_thread")]
async fn stats_refuses_a_length_that_no_response_has() {
    let odd = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = odd.local_addr().unwrap().to_string();
    let answers = tokio::spawn(async move {
        let (mut s, _) = odd.accept().await.unwrap();
        let answer = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", usize::MAX);
        s.write_all(answer.as_bytes()).await.unwrap();
        // Until it hangs up: closed before all is read, the answer could be lost.
        let _ = s.read_to_end(&mut Vec::new()).await;
    });
    let args = ["--token", "t", "stats", "--http-addr", &addr];
    let out = cli(&args, &[]).await;
    assert_eq!(out.status.code(), Some(1), "{}", text(&out).1);
    assert!(text(&out).1.contains("too large"), "{}", text(&out).1);
    answers.await.unwrap();
}

/// A bench with no connections, no pipeline or empty batches would run
/// nothing and report a rate; each is refused up front, like `--keys 0`.
#[tokio::test(flavor = "multi_thread")]
async fn bench_refuses_zero_sizes() {
    for flag in ["--conns", "--pipeline", "--batch", "--keys"] {
        let out = cli(
            &["--addr", "127.0.0.1:1", "--token", "t", "bench", flag, "0"],
            &[],
        )
        .await;
        assert!(!out.status.success(), "{flag} 0 was accepted");
        assert!(text(&out).1.contains(flag), "{flag}: {}", text(&out).1);
    }
}

/// Sets that store nothing are not a rate, in batches as one by one.
#[tokio::test(flavor = "multi_thread")]
async fn bench_fails_when_its_sets_are_refused() {
    let server = start_with(cache(64 << 10, 1), Options::new("t"));
    let addr = server.local_addr().to_string();
    for batch in ["1", "2"] {
        let args = [
            "--addr",
            &addr,
            "--token",
            "t",
            "bench",
            "--conns",
            "1",
            "--pipeline",
            "1",
            "--batch",
            batch,
            "--value-size",
            "100000",
            "--write-ratio",
            "1",
            "--seconds",
            "1",
        ];
        let out = cli(&args, &[]).await;
        let (stdout, stderr) = text(&out);
        assert_eq!(out.status.code(), Some(1), "batch {batch}: {stdout}");
        assert!(stderr.contains("TooLarge"), "batch {batch}: {stderr}");
    }
}

/// `--write-ratio 10` for ten percent would write only.
#[tokio::test(flavor = "multi_thread")]
async fn bench_refuses_a_write_ratio_that_is_no_fraction() {
    for ratio in ["10", "-0.1", "NaN", "x"] {
        let flag = format!("--write-ratio={ratio}");
        let args = ["--addr", "127.0.0.1:1", "--token", "t", "bench", &flag];
        let (_, stderr) = text(&cli(&args, &[]).await);
        assert!(stderr.contains("not a fraction"), "{ratio}: {stderr}");
    }
}

/// One item's error does not hide the others' answers, which a `getdel` has
/// taken out of the cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_item_leaves_the_others_their_answers() {
    let server = start_with(cache(256 << 20, 1), Options::new("t"));
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t")];
    let c = oxicache_client::Cluster::connect([addr.clone()], "t")
        .await
        .unwrap();
    // Two that do not fit one response.
    for k in ["a", "b"] {
        c.set(k, "x".repeat(40 << 20)).await.unwrap();
    }
    c.set("small", 1u8).await.unwrap();
    let out = cli(&["--addr", &addr, "getdel", "small", "a", "b"], &env).await;
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(stdout.starts_with("small: 1\na: xxx"), "{}", &stdout[..20]);
    assert!(stderr.starts_with("Error: b: "), "{stderr}");
    assert!(stderr.ends_with("Error: 1 of 3 keys failed\n"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_value_the_server_refuses_is_named() {
    let server = start_with(cache(64 << 10, 1), Options::new("t"));
    let addr = server.local_addr().to_string();
    let big = "x".repeat(100 << 10);
    let args = ["--addr", &addr, "set", "small", "1", "big", &big];
    let out = cli(&args, &[("OXICACHE_TOKEN", "t")]).await;
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stdout, "OK (1 entries)\n");
    assert!(stderr.starts_with("Error: big: "), "{stderr}");
    assert!(stderr.ends_with("Error: 1 of 2 keys failed\n"), "{stderr}");
}

/// It may be the default, or a variable that nobody thought of.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_cannot_be_reached_is_named() {
    let nobody = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = nobody.local_addr().unwrap().to_string();
    drop(nobody);
    for addr in [&*addr, "nowhere.invalid:1", "/nowhere/socket"] {
        let env = [("OXICACHE_TOKEN", "t"), ("OXICACHE_ADDR", addr)];
        let (_, stderr) = text(&cli(&["get", "k"], &env).await);
        assert!(stderr.starts_with(&format!("Error: {addr}: ")), "{stderr}");
    }
}

/// `oxicache-cli get .. | head -1` is no crash.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_hangs_up_is_not_an_error() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let out = tokio::task::spawn_blocking(move || {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        Command::new(env!("CARGO_BIN_EXE_oxicache-cli"))
            .args(["--addr", &addr, "--token", "t", "get", "zz"])
            .stdout(writer)
            .stderr(std::process::Stdio::piped())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(out.status.success(), "{:?}", out.status);
    assert_eq!(text(&out).1, "");
}

/// `oxicache-cli getdel .. 2>/full/disk`: an error line that cannot be written
/// does not end the process before the other keys' answers are printed.
#[tokio::test(flavor = "multi_thread")]
async fn an_error_that_cannot_be_written_costs_no_answer() {
    let server = start(b"t");
    let addr = server.local_addr().to_string();
    let env = [("OXICACHE_TOKEN", "t"), ("OXICACHE_ADDR", &addr)];
    let set = cli(&["set", "text", "x"], &env).await;
    assert!(set.status.success(), "{}", text(&set).1);
    let out = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_oxicache-cli"))
            .args(["--addr", &addr, "--token", "t", "incr", "n", "text"])
            .stderr(std::fs::File::create("/dev/full").unwrap())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(text(&out).0, "n: 1\n");
    assert_eq!(out.status.code(), Some(1));
}
