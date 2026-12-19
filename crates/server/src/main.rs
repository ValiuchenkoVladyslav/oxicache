//! The `oxicache-server` binary; settings are the flags on [`Config`]
//! (`--help`).
//!
//! A missing token or an unparsable value fails startup like a bind error
//! does: the message on stderr and a non-zero exit.

use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use clap::builder::NonEmptyStringValueParser;
use oxicache_server::{Cache, HttpServer, Options, Server};
use tracing::info;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// In-memory cache server. Every flag can instead be given as its
/// environment variable; a flag that is set wins over the variable.
#[derive(Parser)]
#[command(version)]
struct Config {
    /// Address the TCP front end listens on.
    #[arg(long, env = "OXICACHE_TCP_ADDR", default_value = "0.0.0.0:4433")]
    tcp_addr: SocketAddr,
    /// Also serve the HTTP API (same protocol, plus /health) on this address.
    #[arg(long, env = "OXICACHE_HTTP_ADDR")]
    http_addr: Option<SocketAddr>,
    /// Memory budget for cached entries; K, M and G suffixes.
    #[arg(long, env = "OXICACHE_CAPACITY", default_value = "1G", value_parser = parse_size)]
    capacity: NonZeroUsize,
    /// Shared secret every client must present; must not be empty.
    #[arg(long, env = "OXICACHE_TOKEN", hide_env_values = true, value_parser = NonEmptyStringValueParser::new())]
    token: String,
    /// Close a connection that sends nothing for this many seconds.
    #[arg(long, env = "OXICACHE_IDLE_TIMEOUT",
          default_value_t = NonZeroU64::new(oxicache_server::DEFAULT_IDLE_TIMEOUT.as_secs()).unwrap())]
    idle_timeout: NonZeroU64,
    /// At most this many open connections, TCP and HTTP together.
    #[arg(long, env = "OXICACHE_MAX_CONNS", default_value_t = oxicache_server::DEFAULT_MAX_CONNECTIONS)]
    max_conns: NonZeroUsize,
    /// PEM file with the certificate chain and private key; when set, both
    /// listeners speak TLS.
    #[arg(long, env = "OXICACHE_TLS_CERT", value_name = "PEM")]
    tls_cert: Option<PathBuf>,
}

fn parse_size(s: &str) -> Result<NonZeroUsize> {
    let s = s.trim();
    let (num, mul) = match s.chars().last() {
        Some(c) if c.is_ascii_digit() => (s, 1usize),
        Some('K' | 'k') => (&s[..s.len() - 1], 1 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        _ => return Err(format!("unknown size suffix in {s:?}").into()),
    };
    let n = num
        .trim()
        .parse::<usize>()?
        .checked_mul(mul)
        .ok_or_else(|| format!("size {s:?} is too large"))?;
    NonZeroUsize::new(n).ok_or_else(|| "the capacity must not be zero".into())
}

/// The listeners are served, and their connections accepted and served,
/// on the worker threads `Options` starts, one per CPU. The main thread
/// waits for a signal, then shuts both listeners down.
fn main() -> Result<()> {
    // Before any thread starts, so every thread inherits the mask and the
    // signals stay pending for `sigwait` here.
    let signals = block_shutdown_signals();
    oxicache_wire::io::tune_allocator();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env().add_directive("info".parse()?),
        )
        .init();

    let args = Config::parse();

    // One shard per CPU, so writers on different cores rarely share a lock.
    let shards = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    let cache = Arc::new(Cache::new(args.capacity, shards));
    // Reclaims expired entries nobody reads, and fits the entries' memory
    // into the capacity (`Cache::rebalance`).
    oxicache_core::spawn_crawler(&cache);
    // One `Options` for both listeners, so they share one connection budget.
    let opts = Options::new(args.token)
        .idle_timeout(Some(Duration::from_secs(args.idle_timeout.get())))
        .max_connections(Some(args.max_conns))
        .tls(
            args.tls_cert
                .as_deref()
                .map(oxicache_server::tls::server_config)
                .transpose()
                .map_err(|e| format!("--tls-cert: {e}"))?,
        );
    let server = Server::bind(args.tcp_addr, cache.clone(), opts.clone())?;
    let http = args
        .http_addr
        .map(|a| HttpServer::bind(a, cache, opts))
        .transpose()?;

    info!(
        addr = %server.local_addr(),
        http = http.as_ref().map(|h| h.local_addr().to_string()),
        capacity = args.capacity,
        shards,
        idle_timeout = args.idle_timeout,
        max_conns = args.max_conns,
        tls = args.tls_cert.as_ref().map(|p| p.display().to_string()),
        "cache ready"
    );

    let server = server.start();
    let http = http.map(HttpServer::start);
    let signal = wait_for(&signals);
    info!(signal, "shutting down");
    // Both drain at once, so the slower does not wait for the faster.
    std::thread::scope(|s| {
        if let Some(h) = http {
            s.spawn(|| h.shutdown());
        }
        server.shutdown();
    });
    Ok(())
}

/// SIGINT, and SIGTERM since that is what init systems and orchestrators
/// send, blocked in the calling thread (and every thread it starts after).
fn block_shutdown_signals() -> libc::sigset_t {
    // SAFETY: plain libc calls on a local signal set.
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    }
}

/// Wait for one of the blocked `signals`; returns its name.
fn wait_for(signals: &libc::sigset_t) -> &'static str {
    let mut sig = 0;
    // SAFETY: `signals` is an initialised set, `sig` a live int.
    while unsafe { libc::sigwait(signals, &mut sig) } != 0 {}
    if sig == libc::SIGTERM {
        "SIGTERM"
    } else {
        "SIGINT"
    }
}
