//! The `oxicache-server` binary. It is configured by environment variables
//! only and never reads its command line:
//!
//! ```text
//! OXICACHE_TCP_ADDR      address the TCP front end listens on (default 0.0.0.0:4433)
//! OXICACHE_CAPACITY      memory budget for cached entries, e.g. 512M, 4G (default 1G)
//! OXICACHE_TOKEN         shared secret every client must present; required, non-empty
//! OXICACHE_IDLE_TIMEOUT  close a connection that sends nothing for this many seconds (default 300)
//! OXICACHE_MAX_CONNS     most open connections (default 10000)
//! OXICACHE_TLS_CERT      PEM file with the certificate chain and private key; set = TLS
//!                        (default: unset, plain TCP)
//! OXICACHE_THREADS       I/O worker threads, one io_uring each (default: one per CPU)
//! OXICACHE_SPIN_US       longest a worker spins for the next request before sleeping,
//!                        in microseconds; 0 never spins (default 50)
//! ```
//!
//! A missing token, an unparseable value or a kernel without io_uring fails
//! startup like a bind error does: the message on stderr and a non-zero exit.
//! `OXICACHE_HTTP_ADDR` is refused rather than ignored: the HTTP front end is
//! gone, and a deployment still relying on it should find out at startup.

use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use oxicache_server::{Cache, Options, Server};
use tracing::info;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const DEFAULT_TCP_ADDR: &str = "0.0.0.0:4433";
const DEFAULT_CAPACITY: &str = "1G";

/// All configuration, read from `OXICACHE_*` variables only.
struct Config {
    tcp_addr: SocketAddr,
    capacity: NonZeroUsize,
    token: String,
    idle_timeout: NonZeroU64,
    max_conns: NonZeroUsize,
    tls_cert: Option<PathBuf>,
    threads: NonZeroUsize,
    spin_us: u64,
}

impl Config {
    fn from_env() -> Result<Self> {
        Ok(Self {
            tcp_addr: Self::env("OXICACHE_TCP_ADDR", Some(DEFAULT_TCP_ADDR), |s| {
                Ok(s.parse()?)
            })?,
            capacity: Self::env(
                "OXICACHE_CAPACITY",
                Some(DEFAULT_CAPACITY),
                Self::parse_size,
            )?,
            token: Self::env("OXICACHE_TOKEN", None, Self::parse_token)?,
            idle_timeout: Self::env(
                "OXICACHE_IDLE_TIMEOUT",
                Some(&oxicache_server::DEFAULT_IDLE_TIMEOUT.as_secs().to_string()),
                |s| Ok(s.parse()?),
            )?,
            max_conns: Self::env(
                "OXICACHE_MAX_CONNS",
                Some(&oxicache_server::DEFAULT_MAX_CONNECTIONS.to_string()),
                |s| Ok(s.parse()?),
            )?,
            tls_cert: Self::env_opt("OXICACHE_TLS_CERT", |s| {
                if s.is_empty() {
                    return Err("must be a path".into());
                }
                Ok(PathBuf::from(s))
            })?,
            threads: Self::env(
                "OXICACHE_THREADS",
                Some(
                    &std::thread::available_parallelism()
                        .unwrap_or(NonZeroUsize::MIN)
                        .to_string(),
                ),
                |s| Ok(s.parse()?),
            )?,
            spin_us: Self::env(
                "OXICACHE_SPIN_US",
                Some(&oxicache_server::DEFAULT_SPIN.as_micros().to_string()),
                |s| Ok(s.parse()?),
            )?,
        })
    }

    /// The variable's value parsed with `parse`, or `default` parsed the same way
    /// when it is unset; a bad or missing value is an error naming the variable.
    fn env<T>(name: &str, default: Option<&str>, parse: impl Fn(&str) -> Result<T>) -> Result<T> {
        match std::env::var(name) {
            Ok(v) => parse(&v).map_err(|e| format!("{name}: {e}").into()),
            Err(_) => match default {
                Some(d) => parse(d),
                None => Err(format!("{name} is required and must not be empty").into()),
            },
        }
    }

    /// Like [`Self::env`], but unset is `None` rather than an error.
    fn env_opt<T>(name: &str, parse: impl Fn(&str) -> Result<T>) -> Result<Option<T>> {
        Self::env(name, None, |s| parse(s).map(Some)).or_else(|e| {
            if std::env::var_os(name).is_none() {
                Ok(None)
            } else {
                Err(e)
            }
        })
    }

    fn parse_token(s: &str) -> Result<String> {
        if s.is_empty() {
            return Err("must not be empty".into());
        }
        Ok(s.to_string())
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
}

fn main() -> Result<()> {
    oxicache_wire::io::tune_allocator();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env().add_directive("info".parse()?),
        )
        .init();

    if std::env::var_os("OXICACHE_HTTP_ADDR").is_some() {
        return Err("OXICACHE_HTTP_ADDR: the HTTP front end has been removed; \
                    unset it and use the TCP protocol"
            .into());
    }
    let args = Config::from_env()?;
    // Before any thread exists, so every worker inherits the mask and the
    // signals are left for `sigwait` below.
    let signals = block_shutdown_signals();

    // One shard per CPU, so writers on different cores rarely share a lock.
    let shards = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    let cache = Arc::new(Cache::new(args.capacity, shards));
    let opts = Options::new(args.token)
        .idle_timeout(Some(Duration::from_secs(args.idle_timeout.get())))
        .max_connections(Some(args.max_conns))
        .threads(args.threads)
        .spin(Duration::from_micros(args.spin_us))
        .tls(
            args.tls_cert
                .as_deref()
                .map(oxicache_server::tls::server_config)
                .transpose()
                .map_err(|e| format!("OXICACHE_TLS_CERT: {e}"))?,
        );
    let server = Server::bind(args.tcp_addr, cache, opts)?.start()?;

    info!(
        addr = %server.local_addr(),
        capacity = args.capacity,
        shards,
        threads = args.threads,
        spin_us = args.spin_us,
        idle_timeout = args.idle_timeout,
        max_conns = args.max_conns,
        tls = args.tls_cert.as_ref().map(|p| p.display().to_string()),
        "cache ready"
    );

    let signal = wait_for(&signals);
    info!(signal, "shutting down");
    server.stop();
    Ok(())
}

/// Block SIGINT and SIGTERM (what init systems and orchestrators send) in
/// the calling thread, returning the set for [`wait_for`].
fn block_shutdown_signals() -> libc::sigset_t {
    // SAFETY: plain libc signal-set manipulation on a local set.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    }
}

/// Wait for one of the blocked signals and name it.
fn wait_for(set: &libc::sigset_t) -> &'static str {
    let mut sig = 0;
    // SAFETY: `set` is a valid signal set; `sig` receives the signal.
    while unsafe { libc::sigwait(set, &mut sig) } != 0 {}
    if sig == libc::SIGTERM {
        "SIGTERM"
    } else {
        "SIGINT"
    }
}
