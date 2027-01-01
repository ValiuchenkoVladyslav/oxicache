//! The `oxicache-server` binary; settings are the flags on [`Config`]
//! (`--help`).
//!
//! A missing token or an unparsable value fails startup like a bind error
//! does: the message on stderr and a non-zero exit.

use std::ffi::CStr;
use std::fs::File;
use std::io::{ErrorKind, IsTerminal, Write};
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use clap::builder::NonEmptyStringValueParser;
use oxicache_core::Snapshot;
use oxicache_server::http::can_carry;
use oxicache_server::log::{self, Following, Starting};
use oxicache_server::size::parse_size;
use oxicache_server::tcp::MAX_AUTH_FRAME;
use oxicache_server::tls::Certificate;
use oxicache_server::{Cache, Error, Options, Running, Server};
use tracing::{error, info, warn};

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
    /// Also serve the TCP protocol on a Unix socket at this path, for clients
    /// on this machine: less CPU per request. Without TLS; the token is
    /// needed as well, and the umask says who may connect.
    #[arg(long, env = "OXICACHE_UNIX_SOCKET", value_name = "PATH")]
    unix_socket: Option<PathBuf>,
    /// Memory budget for cached entries; K, M and G suffixes.
    #[arg(long, env = "OXICACHE_CAPACITY", default_value = "1G", value_parser = parse_size)]
    capacity: NonZeroUsize,
    /// Shared secret every client must present, 1 to 4096 bytes.
    #[arg(long, env = "OXICACHE_TOKEN", hide_env_values = true, value_parser = NonEmptyStringValueParser::new())]
    token: String,
    /// The zone this server is in: the servers of one split the keys, and each
    /// zone is a cache for all of them by itself. Any label, such as a data
    /// center's. Never detected, as a new zone is a cache that starts empty.
    #[arg(long, env = "OXICACHE_ZONE", value_parser = label)]
    zone: String,
    /// What this server is called, which places its keys: unique in its
    /// zone, and the same after a restart [default: the hostname].
    #[arg(long, env = "OXICACHE_NAME", value_parser = label)]
    name: Option<String>,
    /// Close a connection that sends nothing for this many seconds.
    #[arg(long, env = "OXICACHE_IDLE_TIMEOUT",
          default_value_t = NonZeroU64::new(oxicache_server::DEFAULT_IDLE_TIMEOUT.as_secs()).unwrap())]
    idle_timeout: NonZeroU64,
    /// At most this many open connections, of all listeners together.
    #[arg(long, env = "OXICACHE_MAX_CONNS", default_value_t = oxicache_server::DEFAULT_MAX_CONNECTIONS)]
    max_conns: NonZeroUsize,
    /// PEM file with the certificate chain and private key; when set, the TCP
    /// and HTTP listeners speak TLS. Read again on SIGHUP.
    #[arg(long, env = "OXICACHE_TLS_CERT", value_name = "PEM")]
    tls_cert: Option<PathBuf>,
    /// Keep the cache across restarts: written to this file on SIGTERM or
    /// SIGINT, once connections have drained, and loaded from it (and the
    /// file removed) before the listeners open. On tmpfs or on disk; the
    /// directory must be writable: if not, a server with a --log starts empty
    /// and saves nothing, and one without does not start. With other servers
    /// this needs a --log, or what changed in the meantime comes back as it
    /// was.
    #[arg(long, env = "OXICACHE_SNAPSHOT", value_name = "FILE")]
    snapshot: Option<PathBuf>,
    #[command(flatten)]
    log: log::Args,
}

/// A name or zone, refused here rather than when the listeners are bound: by
/// then the snapshot is loaded.
fn label(s: &str) -> std::result::Result<String, Error> {
    if oxicache_wire::is_label(s) {
        Ok(s.into())
    } else {
        Err(Error::Label(s.into()))
    }
}

/// The hostname, as this server's name.
fn hostname() -> Result<String> {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is live and as long as it says, with a byte to spare for
    // the terminator that a name cut short goes without.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len() - 1) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let name = CStr::from_bytes_until_nul(&buf)?;
    Ok(label(&name.to_string_lossy())?)
}

fn main() -> ExitCode {
    // Not returned from here, which would print it as `Debug` does.
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            // Not `eprintln!`, which panics where stderr is gone.
            let _ = writeln!(std::io::stderr(), "Error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The listeners are served, and their connections accepted and served,
/// on the worker threads `Options` starts, one per CPU. The main thread
/// waits for a signal, then shuts the listeners down. The snapshot, if
/// there is to be one, is loaded before any of that and saved after it. With an
/// invalidation log, that is looked at before, and what was missed is read
/// between loading and listening.
fn run() -> Result<()> {
    // Before any thread starts, so every thread inherits the mask and the
    // signals stay pending for `sigwait` here.
    let signals = block_signals();
    // A snapshot over the limit on file sizes (`ulimit -f`, `LimitFSIZE=`)
    // is then a write that fails, as on a full disk, and not the end of the
    // process with half a file left behind.
    // SAFETY: a plain libc call; no handler is installed.
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    oxicache_wire::io::tune_allocator();
    init_logging();

    let mut args = Config::parse();
    // Refused here rather than when the listeners are bound: by then the
    // snapshot is loaded. And not by clap, which would print it.
    if args.token.len() > MAX_AUTH_FRAME {
        return Err(Error::Token.into());
    }
    if args.http_addr.is_some() && !can_carry(args.token.as_bytes()) {
        return Err(Error::HttpToken.into());
    }
    let name = match &args.name {
        Some(name) => name.clone(),
        None => hostname().map_err(|e| format!("the hostname: {e}; give a --name"))?,
    };

    // One shard per CPU, so writers on different cores rarely share a lock.
    let shards = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    args.max_conns = raise_file_limit(args.max_conns, shards);
    let log = args.log.read(args.capacity)?;
    let log = log.map(|settings| Starting::new(settings, &name, &args.zone));
    let log = log.transpose()?;
    let mut cache = Cache::new(args.capacity, shards);
    let failed = |e: std::io::Error| {
        let path = args.snapshot.as_deref().unwrap_or(Path::new(""));
        format!("--snapshot: {}: {e}", path.display())
    };
    // Why there is no snapshot although there was to be one.
    let mut unusable = None;
    let snapshot = match &args.snapshot {
        Some(path) => match hold(path, &signals) {
            Ok(Some(s)) => Some(s),
            Ok(None) => return Ok(()),
            // Without a log nothing would tell a later start that what it finds there
            // is outdated. And only if it is the system that refuses: something else
            // in the place of the server's files is not to be passed over.
            Err(e) if log.is_some() && e.raw_os_error().is_some() => {
                unusable = Some(failed(e));
                None
            }
            Err(e) => return Err(failed(e).into()),
        },
        None => None,
    };
    // Read after that wait, which a SIGHUP does not end, and before the
    // snapshot file is taken, so that a bad one costs nothing.
    let tls = args
        .tls_cert
        .as_deref()
        .map(Certificate::load)
        .transpose()
        .map_err(|e| format!("--tls-cert: {e}"))?;
    let file = match &snapshot {
        Some(s) => open(s).map_err(failed)?,
        None => None,
    };
    let note = file.as_ref().map(oxicache_core::note);
    let note = note.map(|n| n.unwrap_or_default());
    // Fails if this server must not take part in the log, and leaves the file.
    let from = match (&log, unusable) {
        (Some(log), Some(why)) => {
            log.check_unseen()
                .map_err(|e| format!("{why}; to start without it takes the log: {e}"))?;
            error!("starting empty, and the cache will not be saved: {why}");
            None
        }
        (Some(log), None) => log.check(note.as_deref())?,
        (None, _) => None,
    };
    // Which can take a while without the brokers. The file is then as good for the
    // next start as it was for this one.
    if told_to_stop(&signals) {
        return Ok(());
    }
    if let (Some(s), Some(file), Some(note)) = (&snapshot, file, &note) {
        s.remove().map_err(failed)?;
        if from.is_some() || log.is_none() && note.is_empty() {
            load(&mut cache, file);
        } else if log.is_none() {
            warn!("starting empty: the snapshot was kept with an invalidation log");
        }
    }
    let cache = Arc::new(cache);
    // Reclaims expired entries nobody reads, and fits the entries' memory
    // into the capacity (`Cache::rebalance`).
    let crawler = oxicache_core::spawn_crawler(&cache);
    let mut following = None;
    // Whether the zone takes this server to be away, and logs what it misses.
    let mut away = from.is_some();
    let served = (|| {
        crawler.map_err(|e| format!("starting a thread: {e}"))?;
        following = log.map(|l| l.follow(&cache, from)).transpose()?;
        // One `Options` for all listeners, so they share one connection budget.
        let opts = Options::new(args.token.clone())
            .identity(&name, &args.zone)
            .idle_timeout(Some(Duration::from_secs(args.idle_timeout.get())))
            .max_connections(args.max_conns)
            .tls(tls.as_ref().map(Certificate::config))
            .log(following.as_ref().map(Following::log));
        if args.snapshot.is_some() {
            let _ = opts.metrics.snapshot.set(snapshot.is_some());
        }
        let keeps = snapshot.is_some().then_some(&mut away);
        let follows = following.as_ref().map(|f| (f, keeps));
        serve(&args, shards, &cache, opts, tls.as_ref(), &signals, follows)
    })();
    // Where nobody followed the log, what was loaded is still as it was kept.
    let kept = note.filter(|_| from.is_some());
    let note = following.map(Following::finish).or(kept);
    // Also when a thread could not be started or a listener bound: the file
    // it was loaded from is gone.
    let saved = match (snapshot, note) {
        (None, _) => Ok(()),
        (Some(_), Some(_)) if !away => {
            warn!("no snapshot is saved: nobody would log what this server misses");
            Ok(())
        }
        (Some(s), note) => save(cache, &s, &note.unwrap_or_default()).map_err(failed),
    };
    if served.is_err()
        && let Err(e) = &saved
    {
        error!("{e}");
    }
    served.and(saved.map_err(Into::into))
}

/// Log to stdout what `RUST_LOG` asks for, or from `info` up without it; in
/// colour only on a terminal, so that log files and collectors get plain text.
/// A line that cannot be written is lost: reported on stderr, as it would be by
/// default, it would end the process where that is gone too (`2>&1 | tee`), and
/// at shutdown the snapshot with it.
fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::Level::INFO.into())
        .from_env_lossy();
    let log = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .log_internal_errors(false);
    if std::io::stdout().is_terminal() {
        log.init();
    } else {
        log.with_ansi(false).init();
    }
}

/// Files the server has open besides its connections, at most: listeners, the
/// snapshot, the log's connections, and a ring and its wakeup per worker.
const OTHER_FILES: u64 = 64;

/// Raise the soft limit on open files, often 1024, to what `max_conns`
/// connections take. If the hard limit is below that, warn and return how many
/// there can be: with no file left for anything else, a log that is lost would
/// stay so, and a new certificate could not be read.
fn raise_file_limit(max_conns: NonZeroUsize, workers: NonZeroUsize) -> NonZeroUsize {
    let others = 2 * workers.get() as u64 + OTHER_FILES;
    let want = (max_conns.get() as u64).saturating_add(others);
    let mut l = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `l` is a live rlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) } != 0 || l.rlim_cur >= want {
        return max_conns;
    }
    let soft = l.rlim_cur;
    l.rlim_cur = want.min(l.rlim_max);
    // SAFETY: as above.
    let raised = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &l) } == 0;
    let most = if raised { l.rlim_cur } else { soft };
    if most >= want {
        return max_conns;
    }
    // At least half of them: on few CPUs nearly all of that is to spare.
    let conns = usize::try_from(most - others.min(most / 2)).unwrap_or(usize::MAX);
    let conns = NonZeroUsize::new(conns).map_or(NonZeroUsize::MIN, |n| n.min(max_conns));
    warn!(
        hard_limit = l.rlim_max,
        wanted = want,
        max_conns = conns,
        "the limit on open files is too low for --max-conns connections"
    );
    conns
}

/// How long an address that is in use is tried again.
const BIND_PATIENCE: Duration = Duration::from_secs(1);

/// `bind`, and again for a while if the address is in use: the kernel closes the
/// sockets of a server that was killed only some 10 ms after that is gone, and who
/// restarts it at once may wait long before doing so again (Kubernetes: 10 s).
fn bind(bind: impl Fn() -> oxicache_server::Result<Server>) -> oxicache_server::Result<Server> {
    let end = Instant::now() + BIND_PATIENCE;
    loop {
        match bind() {
            Err(Error::Bind { source, .. } | Error::BindUnix { source, .. })
                if source.kind() == ErrorKind::AddrInUse && Instant::now() < end =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            bound => return bound,
        }
    }
}

/// Serve `cache` until a signal arrives and the connections have drained. If this
/// server follows a log, the zone is told that it is back once it listens. If it keeps
/// its cache, the zone is told that it is away before it stops; whether that is known
/// comes with it.
fn serve(
    args: &Config,
    shards: NonZeroUsize,
    cache: &Arc<Cache>,
    opts: Options,
    tls: Option<&Certificate>,
    signals: &libc::sigset_t,
    mut follows: Option<(&Following, Option<&mut bool>)>,
) -> Result<()> {
    let identity = opts.identity.clone();
    let server = bind(|| Server::bind(args.tcp_addr, cache.clone(), opts.clone()))?;
    let http = args
        .http_addr
        .map(|a| bind(|| Server::bind_http(a, cache.clone(), opts.clone())))
        .transpose()?;
    let unix = args
        .unix_socket
        .as_deref()
        .map(|p| bind(|| Server::bind_unix(p, cache.clone(), opts.clone())))
        .transpose()?;

    info!(
        name = &*identity.name,
        zone = &*identity.zone,
        instance = format_args!("{:016x}", identity.instance),
        addr = %server.local_addr(),
        http = http.as_ref().map(|h| h.local_addr().to_string()),
        capacity = args.capacity,
        shards,
        idle_timeout = args.idle_timeout,
        max_conns = args.max_conns,
        tls = args.tls_cert.as_ref().map(|p| p.display().to_string()),
        "cache ready"
    );

    let running = [Some(server), http, unix]
        .into_iter()
        .flatten()
        .map(Server::start)
        .collect();
    if let Some((following, away)) = &mut follows {
        if let Some(away) = away {
            **away = false;
        }
        following.back();
    }
    let signal = loop {
        match wait_for(signals) {
            libc::SIGHUP => reload(tls),
            libc::SIGTERM => break "SIGTERM",
            _ => break "SIGINT",
        }
    };
    info!(signal, "shutting down");
    if let Some((following, Some(away))) = follows {
        *away = following.away();
    }
    Running::shutdown_all(running);
    Ok(())
}

/// SIGHUP: read the certificate again. One that cannot be used leaves the
/// old one in place, since a server that stops over it helps nobody.
fn reload(tls: Option<&Certificate>) {
    match tls.map(Certificate::reload) {
        Some(Ok(())) => info!("SIGHUP: certificate reloaded"),
        Some(Err(e)) => error!("SIGHUP: keeping the old certificate: --tls-cert: {e}"),
        None => info!("SIGHUP: nothing to reload without --tls-cert"),
    }
}

/// Hold `path` for this server's snapshot, once a server that is using it,
/// most likely the one this replaces, is done. `None` if a signal comes
/// first.
fn hold(path: &Path, signals: &libc::sigset_t) -> std::io::Result<Option<Snapshot>> {
    let mut told = false;
    loop {
        if let Some(s) = Snapshot::hold(path)? {
            info!(path = %path.display(), "holding the snapshot file");
            return Ok(Some(s));
        }
        if !std::mem::replace(&mut told, true) {
            warn!(path = %path.display(), "waiting for the server that holds the snapshot file");
        }
        let wait = libc::timespec {
            tv_sec: 0,
            tv_nsec: 50_000_000,
        };
        // SAFETY: an initialised set and a live timespec; no info wanted.
        let signal = unsafe { libc::sigtimedwait(signals, std::ptr::null_mut(), &wait) };
        // SIGHUP asks for the certificate to be read, which is yet to come.
        if signal > 0 && signal != libc::SIGHUP {
            return Ok(None);
        }
    }
}

/// The snapshot, if there is one. Fails if there is something else in its place.
fn open(snapshot: &Snapshot) -> std::io::Result<Option<File>> {
    match snapshot.open() {
        Ok(None) => {
            info!("no snapshot, starting empty");
            Ok(None)
        }
        Err(e) if e.kind() == ErrorKind::Unsupported => {
            warn!("starting empty: {e}");
            snapshot.remove().map(|()| None)
        }
        file => file,
    }
}

/// Fill `cache` from a snapshot. One that is damaged costs its entries, not the
/// start.
fn load(cache: &mut Cache, file: File) {
    let start = Instant::now();
    let read = cache.load(file);
    let took = start.elapsed();
    match read {
        Ok(l) if l.damaged > 0 => warn!(
            entries = l.entries,
            left_out = l.left_out,
            damaged_parts = l.damaged,
            "snapshot damaged, only partly loaded"
        ),
        Ok(l) => info!(
            entries = l.entries,
            left_out = l.left_out,
            ?took,
            "snapshot loaded"
        ),
        Err(e) => warn!(entries = cache.len(), "snapshot only partly loaded: {e}"),
    }
}

/// How long the threads that served get to let go of the cache.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

/// Write `cache` to `snapshot` with `note`, once this is its last handle: the
/// workers and the crawler drop theirs moments after the listeners are shut down.
fn save(mut cache: Arc<Cache>, snapshot: &Snapshot, note: &[u8]) -> std::io::Result<()> {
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
    info!(entries = cache.len(), "saving snapshot");
    let saved = cache.save(snapshot, note)?;
    info!(
        entries = saved.entries,
        bytes = saved.bytes,
        took = ?start.elapsed(),
        "snapshot saved"
    );
    Ok(())
}

/// SIGINT, SIGTERM since that is what init systems and orchestrators send,
/// and SIGHUP, which reloads the certificate, blocked in the calling thread (and every thread it starts after).
fn block_signals() -> libc::sigset_t {
    // SAFETY: plain libc calls on a local signal set.
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGHUP);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    }
}

/// Whether one of the blocked `signals` that end the server is waiting. It stays.
fn told_to_stop(signals: &libc::sigset_t) -> bool {
    // SAFETY: plain libc calls on initialised signal sets.
    unsafe {
        let mut waiting = *signals;
        libc::sigpending(&mut waiting) == 0
            && [libc::SIGTERM, libc::SIGINT]
                .iter()
                .any(|&s| libc::sigismember(&waiting, s) == 1)
    }
}

/// Wait for one of the blocked `signals`.
fn wait_for(signals: &libc::sigset_t) -> libc::c_int {
    let mut sig = 0;
    // SAFETY: `signals` is an initialised set, `sig` a live int.
    while unsafe { libc::sigwait(signals, &mut sig) } != 0 {}
    sig
}
