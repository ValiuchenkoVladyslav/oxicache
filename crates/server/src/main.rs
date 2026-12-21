//! The `oxicache-server` binary; settings are the flags on [`Config`]
//! (`--help`).
//!
//! A missing token or an unparsable value fails startup like a bind error
//! does: the message on stderr and a non-zero exit.

use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use clap::builder::NonEmptyStringValueParser;
use oxicache_server::{Cache, HttpServer, Options, Server};
use tracing::{info, warn};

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
    /// Keep the cache across restarts: written to this file on SIGTERM or
    /// SIGINT, once connections have drained, and loaded from it (and the
    /// file removed) before the listeners open. On tmpfs or on disk; the
    /// directory must be writable.
    #[arg(long, env = "OXICACHE_SNAPSHOT", value_name = "FILE")]
    snapshot: Option<PathBuf>,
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
/// waits for a signal, then shuts both listeners down. The snapshot, if
/// there is to be one, is loaded before any of that and saved after it.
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
    let mut cache = Cache::new(args.capacity, shards);
    let tls = args
        .tls_cert
        .as_deref()
        .map(oxicache_server::tls::server_config)
        .transpose()
        .map_err(|e| format!("--tls-cert: {e}"))?;
    if let Some(path) = &args.snapshot {
        load(&mut cache, path).map_err(|e| format!("--snapshot: {}: {e}", path.display()))?;
    }
    let cache = Arc::new(cache);
    // Reclaims expired entries nobody reads, and fits the entries' memory
    // into the capacity (`Cache::rebalance`).
    oxicache_core::spawn_crawler(&cache);
    // One `Options` for both listeners, so they share one connection budget.
    let opts = Options::new(args.token.clone())
        .idle_timeout(Some(Duration::from_secs(args.idle_timeout.get())))
        .max_connections(Some(args.max_conns))
        .tls(tls);
    let served = serve(&args, shards, &cache, opts, &signals);
    // Also when a listener could not be bound: the file it was loaded from
    // is gone.
    if let Some(path) = &args.snapshot {
        save(cache, path).map_err(|e| format!("--snapshot: {}: {e}", path.display()))?;
    }
    served
}

/// Serve `cache` until a signal arrives and the connections have drained.
fn serve(
    args: &Config,
    shards: NonZeroUsize,
    cache: &Arc<Cache>,
    opts: Options,
    signals: &libc::sigset_t,
) -> Result<()> {
    let server = Server::bind(args.tcp_addr, cache.clone(), opts.clone())?;
    let http = args
        .http_addr
        .map(|a| HttpServer::bind(a, cache.clone(), opts))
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
    let signal = wait_for(signals);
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

/// Fill `cache` from the snapshot at `path`, if there is one. Fails only if
/// a snapshot could not be saved there either; one that cannot be read
/// costs its entries, not the start.
fn load(cache: &mut Cache, path: &Path) -> std::io::Result<()> {
    let Some(file) = oxicache_core::take_snapshot(path)? else {
        info!(path = %path.display(), "no snapshot, starting empty");
        return Ok(());
    };
    let start = Instant::now();
    let read = cache.load(file);
    let (entries, took) = (cache.len(), start.elapsed());
    match read {
        Ok(()) => info!(entries, ?took, "snapshot loaded"),
        Err(e) => warn!(entries, "snapshot only partly loaded: {e}"),
    }
    Ok(())
}

/// How long the threads that served get to let go of the cache.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

/// Write `cache` to `path`, once this is its last handle: the workers and
/// the crawler drop theirs moments after the listeners are shut down.
fn save(mut cache: Arc<Cache>, path: &Path) -> std::io::Result<()> {
    let start = Instant::now();
    let cache = loop {
        match Arc::try_unwrap(cache) {
            Ok(c) => break c,
            Err(_) if start.elapsed() > RELEASE_TIMEOUT => {
                return Err(std::io::Error::other(
                    "not saved: the cache is still in use",
                ));
            }
            Err(c) => cache = c,
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    info!(path = %path.display(), entries = cache.len(), "saving snapshot");
    let saved = cache.save(path)?;
    info!(
        entries = saved.entries,
        bytes = saved.bytes,
        took = ?start.elapsed(),
        "snapshot saved"
    );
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
