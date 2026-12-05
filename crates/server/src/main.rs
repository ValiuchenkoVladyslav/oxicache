//! The `oxicache-server` binary. Every setting is a command-line flag or,
//! when the flag is absent, its environment variable; `--help` lists them:
//!
//! ```text
//! --tcp-addr      OXICACHE_TCP_ADDR      address the TCP front end listens on (default 0.0.0.0:4433)
//! --http-addr     OXICACHE_HTTP_ADDR     address for the HTTP front end, same protocol plus /health (default: off)
//! --capacity      OXICACHE_CAPACITY      memory budget for cached entries, e.g. 512M, 4G (default 1G)
//! --token         OXICACHE_TOKEN         shared secret every client must present; required, non-empty
//! --idle-timeout  OXICACHE_IDLE_TIMEOUT  close a connection that sends nothing for this many seconds (default 300)
//! --max-conns     OXICACHE_MAX_CONNS     most open connections, TCP and HTTP together (default 10000)
//! --tls-cert      OXICACHE_TLS_CERT      PEM file with the certificate chain and private key; set = both
//!                                        listeners speak TLS (default: unset, plain TCP and HTTP)
//! ```
//!
//! A missing token or an unparseable value fails startup like a bind error
//! does: the message on stderr and a non-zero exit.

use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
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
    #[arg(long, env = "OXICACHE_TOKEN", hide_env_values = true, value_parser = parse_non_empty)]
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
    #[arg(long, env = "OXICACHE_TLS_CERT", value_name = "PEM", value_parser = parse_path)]
    tls_cert: Option<PathBuf>,
}

fn parse_non_empty(s: &str) -> Result<String> {
    if s.is_empty() {
        return Err("must not be empty".into());
    }
    Ok(s.to_string())
}

fn parse_path(s: &str) -> Result<PathBuf> {
    parse_non_empty(s).map(PathBuf::from)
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

#[tokio::main]
async fn main() -> Result<()> {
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
    // Reclaims expired entries nobody reads; idle unless TTLs are used.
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

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let stop = |mut rx: tokio::sync::watch::Receiver<bool>| async move {
        let _ = rx.changed().await;
    };
    let signal = async {
        let signal = shutdown_signal().await;
        info!(signal, "shutting down");
        let _ = stop_tx.send(true);
    };
    tokio::join!(signal, server.run_until(stop(stop_rx.clone())), async {
        if let Some(h) = http {
            h.run_until(stop(stop_rx)).await;
        }
    });
    Ok(())
}

/// Resolve to the name of the first shutdown signal: SIGINT anywhere, and
/// SIGTERM on unix, since that is what init systems and orchestrators send.
async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = term.recv() => "SIGTERM",
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}
