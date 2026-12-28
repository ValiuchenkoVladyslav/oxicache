//! TCP front end: the framed protocol. Connections are accepted and served
//! on io_uring worker threads, one per CPU, requests handled inline and
//! answered in order. Request bodies are zero-copy slices of the receive
//! buffer; every request buffered is answered before the answers go out in
//! one send, so pipelined requests share a single send each way.
//!
//! A connection must authenticate with one `Auth` frame before anything
//! else; the check is a single well-predicted branch per frame afterwards.

use std::collections::VecDeque;
use std::fs::{File, TryLockError};
use std::hint::select_unpredictable;
use std::io::ErrorKind;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use oxicache_core::epoch::Guard;
use oxicache_wire::io::{FrameWriter, Mark, split_frame};
use oxicache_wire::{self as wire, HEADER_LEN, Identity, Op, Status};
use parking_lot::Mutex;
use tracing::{debug, info, warn};

use crate::error::{Error, Result};
use crate::hot;
use crate::log::Log;
use crate::metrics::Metrics;
use crate::worker::{FrontId, NewConn, Next, Session, Waker, Warm, Workers};
use oxicache_core::{
    Bucket, Cache, Entry, EntryRef, IncrError, Leased, Retimed, TakeError, Taken, TooLarge, Ttl,
    Vacant, Value, Verdict, WRITE_RUN, Warmed, epoch,
};

/// Largest request body accepted from an authenticated peer.
pub const MAX_FRAME: usize = wire::MAX_FRAME;
/// Largest frame accepted before authentication: room for a token, nothing
/// more, so an unauthenticated peer cannot make the server buffer much.
pub const MAX_AUTH_FRAME: usize = 4 << 10;
/// Largest response body produced. A `GET` may name the same large key many
/// times, so the total is bounded here rather than by the request size; it
/// matches what the client accepts.
pub const MAX_RESPONSE: usize = wire::MAX_FRAME;
/// Answers queued past this are written before more requests are served,
/// on both front ends: a burst of pipelined requests cannot queue
/// unbounded output.
pub(crate) const MAX_OUT: usize = 1 << 20;
/// GET values shorter than this are copied into the answer; longer ones are
/// queued as their entry's handle (see [`value`]). A handle costs two locked
/// operations on the entry's header (on a hot key, lines the workers take
/// turns writing) and a piece and an iovec of its own; up to about 1.5 KiB
/// the copy is cheaper (docs/performance.md, round 40).
const COPY_VALUE_BELOW: usize = 1536;
/// How long in-flight connections get to finish their current batch at shutdown.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Hard cap from accept to a successful AUTH, on both front ends. It is not
/// configurable: an unauthenticated peer gets no say in how long it may sit
/// on a connection slot, and the idle timeout (which it could keep resetting
/// with partial input) does not apply until it has authenticated.
pub const AUTH_TIMEOUT: Duration = Duration::from_secs(30);

/// Settings for [`Server::bind`] and [`Server::bind_http`].
/// Build with [`Options::new`] and the setters; a clone shares the
/// connection budget with the original, so binding both front ends from one
/// `Options` gives them one limit between them.
#[derive(Clone)]
pub struct Options {
    /// Shared secret every connection must present in an `Auth` frame before
    /// its first request. Must not be empty, as there is no unauthenticated
    /// mode, nor longer than [`MAX_AUTH_FRAME`], where it would not fit.
    pub token: Box<[u8]>,
    /// Who this server says it is, to every client of either front end.
    pub identity: Identity,
    /// Close a connection that sends nothing for this long (on HTTP: a
    /// keep-alive connection that starts no request). `None` never closes.
    pub idle_timeout: Option<Duration>,
    /// Cap on open connections across every listener bound with this
    /// `Options`.
    pub limit: Arc<ConnLimit>,
    /// Serve TLS with this configuration (see
    /// [`tls::server_config`](crate::tls::server_config)); `None` is plain
    /// TCP. The handshake counts against the [`AUTH_TIMEOUT`].
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Operation counters, served at `GET /metrics` by the HTTP front end.
    /// A clone shares them, like the connection budget.
    pub metrics: Arc<Metrics>,
    /// The invalidation log ([`Following::log`](crate::log::Following::log))
    /// that updates are to be written to.
    pub log: Option<Arc<Log>>,
    /// [`AUTH_TIMEOUT`], shortened by tests.
    auth_timeout: Duration,
    /// The threads connections are served on, one per CPU. A clone shares
    /// them, so both front ends bound from one `Options` use one pool.
    workers: Workers,
}

/// Idle timeout every `Options` starts with: three client heartbeats
/// ([`wire::KEEPALIVE`], 100 s), so a client on the default interval stays
/// connected even if two pings in a row are lost or late.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(3 * wire::KEEPALIVE.as_secs());
/// Connection cap every `Options` starts with.
pub const DEFAULT_MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

impl Options {
    /// [`DEFAULT_IDLE_TIMEOUT`] and [`DEFAULT_MAX_CONNECTIONS`], under a name
    /// drawn at random in zone `a` until [`identity`](Self::identity) gives
    /// it another. Starts the worker threads, one per CPU; if their rings
    /// cannot be set up (no io_uring), binding reports it.
    pub fn new(token: impl Into<Vec<u8>>) -> Self {
        Self::on(Workers::new(), token)
    }

    /// [`new`](Self::new), served by `workers`.
    fn on(workers: Workers, token: impl Into<Vec<u8>>) -> Self {
        let instance = instance();
        Self {
            token: token.into().into_boxed_slice(),
            identity: Identity {
                name: format!("server-{instance:016x}").into(),
                zone: "a".into(),
                instance,
                has_log: false,
                version: env!("CARGO_PKG_VERSION").into(),
            },
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            limit: Arc::new(ConnLimit::new(DEFAULT_MAX_CONNECTIONS)),
            tls: None,
            metrics: Arc::new(Metrics::new()),
            log: None,
            auth_timeout: AUTH_TIMEOUT,
            workers,
        }
    }

    /// Serve as `name` in `zone`. Binding refuses either if it is not a
    /// label ([`wire::is_label`]).
    pub fn identity(mut self, name: &str, zone: &str) -> Self {
        self.identity.name = name.into();
        self.identity.zone = zone.into();
        self
    }

    /// Write updates to `log`, and tell clients whether there is one.
    pub fn log(mut self, log: Option<Arc<Log>>) -> Self {
        self.identity.has_log = log.is_some();
        self.log = log;
        self
    }

    pub fn idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Allow at most `max` open connections in total.
    pub fn max_connections(mut self, max: NonZeroUsize) -> Self {
        self.limit = Arc::new(ConnLimit::new(max));
        self
    }

    pub fn tls(mut self, config: Option<Arc<rustls::ServerConfig>>) -> Self {
        self.tls = config;
        self
    }

    #[cfg(test)]
    pub(crate) fn auth_timeout(mut self, timeout: Duration) -> Self {
        self.auth_timeout = timeout;
        self
    }
}

/// An identifier no other start of a server has, but for a chance of one in
/// 2^64.
fn instance() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    // Seeded by the system's randomness, once per thread and stepped on
    // every use; the process and the time tell apart what a snapshot of a
    // virtual machine would start twice.
    RandomState::new().hash_one((std::process::id(), std::time::SystemTime::now()))
}

/// The token is a secret; a `{:?}` in a log must not print it.
impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("token", &"<redacted>")
            .field("identity", &self.identity)
            .field("idle_timeout", &self.idle_timeout)
            .field("limit", &self.limit)
            .field("tls", &self.tls.is_some())
            .field("workers", &self.workers.len())
            .finish()
    }
}

/// A budget of open connections. Every listener takes a permit *before*
/// `accept`, so a full server stops accepting (peers wait in the backlog)
/// rather than accepting and dropping.
#[derive(Debug)]
pub struct ConnLimit {
    max: NonZeroUsize,
    /// Permits not taken, and the listeners waiting for one.
    state: Mutex<Waiting>,
    /// Accepted connections still being served. Distinct from the permits
    /// in use: a listener about to `accept` also holds one, and that is not
    /// an open connection.
    open: AtomicUsize,
    /// Accepts that had to wait, for rate-limiting the warning.
    hits: AtomicU64,
}

/// Free permits go to the waiting listeners first come, first served: a
/// listener that just accepted and asks again must not take the permit
/// another front end has been waiting for. A permit given back while one
/// waits is handed to it directly.
#[derive(Debug, Default)]
struct Waiting {
    free: usize,
    queue: VecDeque<Waker>,
}

/// One warning per this many blocked accepts, so a saturated server does
/// not flood the log.
const LIMIT_WARN_EVERY: u64 = 1000;

impl ConnLimit {
    pub fn new(max: NonZeroUsize) -> Self {
        Self {
            max,
            state: Mutex::new(Waiting {
                free: max.get(),
                ..Waiting::default()
            }),
            open: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
        }
    }

    pub fn max(&self) -> NonZeroUsize {
        self.max
    }

    /// Connections currently open under this budget.
    pub fn open(&self) -> usize {
        self.open.load(Ordering::Relaxed)
    }

    /// Accepts that had to wait for a free slot.
    pub fn waits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// A free slot, or `None` and the [`Waker`] `waker` makes is queued,
    /// to be handed one when it is its turn. The slot is given back when
    /// the [`Permit`] (or the [`Slot`] it becomes) is dropped.
    fn acquire(self: &Arc<Self>, waker: impl FnOnce() -> Waker) -> Option<Permit> {
        let mut st = self.state.lock();
        if st.free > 0 && st.queue.is_empty() {
            st.free -= 1;
            return Some(Permit(Some(self.clone())));
        }
        // Another listener about to `accept` may hold the last permit
        // while a slot is still free; that is not the limit being hit.
        if self.open() >= self.max.get()
            && self
                .hits
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(LIMIT_WARN_EVERY)
        {
            warn!(max = self.max, "connection limit reached, not accepting");
        }
        st.queue.push_back(waker());
        None
    }

    fn release(self: &Arc<Self>) {
        let mut st = self.state.lock();
        let next = st.queue.pop_front();
        if next.is_none() {
            st.free += 1;
        }
        drop(st);
        // Outside the lock: the permit goes into the waiter's mailbox.
        if let Some(w) = next {
            w.admit(Permit(Some(self.clone())));
        }
    }

    /// Take `front`'s listener out of the queue.
    fn cancel(&self, front: FrontId) {
        self.state.lock().queue.retain(|w| w.front() != front);
    }
}

/// A slot taken from a [`ConnLimit`] before `accept`, given back on drop
/// if no connection came of it.
pub(crate) struct Permit(Option<Arc<ConnLimit>>);

impl Permit {
    /// Hand the slot to an accepted connection, which counts as open until
    /// the [`Slot`] is dropped.
    fn into_slot(mut self, shared: Arc<Shared>) -> Slot {
        if let Some(l) = self.0.take() {
            l.open.fetch_add(1, Ordering::Relaxed);
        }
        shared.conns.fetch_add(1, Ordering::Relaxed);
        Slot(shared)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(l) = self.0.take() {
            l.release();
        }
    }
}

/// What a connection is served with: the front end's [`Shared`] state and
/// its slot under the limit, counted as open and given back when this is
/// dropped, whatever ends the connection. The slot is reached through
/// `shared`, so a connection holds one refcount, not one for the state and
/// another for the limit.
pub(crate) struct Slot(Arc<Shared>);

impl std::ops::Deref for Slot {
    type Target = Shared;

    fn deref(&self) -> &Shared {
        &self.0
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.limit.open.fetch_sub(1, Ordering::Relaxed);
        self.limit.release();
        self.conns.fetch_sub(1, Ordering::Release);
    }
}

/// What requests change besides the cache.
#[derive(Default)]
pub struct Effects {
    pub metrics: Arc<Metrics>,
    pub log: Option<Arc<Log>>,
}

impl Effects {
    /// `key` was updated: what other servers hold of it is wrong.
    #[inline]
    fn changed(&self, cache: &Cache, key: &[u8]) {
        if let Some(log) = &self.log {
            log.changed(cache.hash(key));
        }
    }

    #[inline]
    fn all_changed<'a>(&self, cache: &Cache, keys: impl IntoIterator<Item = &'a [u8]>) {
        if let Some(log) = &self.log {
            for key in keys {
                log.changed(cache.hash(key));
            }
        }
    }

    /// A value was stored under `key`, which had none here.
    #[inline]
    fn filled(&self, cache: &Cache, key: &[u8]) {
        if let Some(log) = &self.log
            && log.logs_fills()
        {
            log.filled(cache.hash(key));
        }
    }
}

/// What a front end serves with, resolved from its `Options` once at bind
/// and shared by every connection it accepts: one refcount per connection
/// rather than one per field.
pub(crate) struct Shared {
    pub(crate) cache: Arc<Cache>,
    pub(crate) token: Box<[u8]>,
    /// The server's [`Identity`], as AUTH is answered with it.
    identity: Bytes,
    /// And as the header line of every HTTP response, after a `\r\n`.
    pub(crate) server_header: Box<str>,
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) limit: Arc<ConnLimit>,
    pub(crate) tls: Option<Arc<rustls::ServerConfig>>,
    pub(crate) effects: Effects,
    auth_timeout: Duration,
    id: FrontId,
    /// Connections being served, for the drain at shutdown.
    conns: AtomicUsize,
    workers: Workers,
}

impl Shared {
    /// Tells this front end from every other of the process.
    pub(crate) fn id(&self) -> FrontId {
        self.id
    }

    fn new(cache: Arc<Cache>, opts: Options) -> Result<Arc<Self>> {
        // A longer one would be refused as a frame, before it is looked at.
        if !(1..=MAX_AUTH_FRAME).contains(&opts.token.len()) {
            return Err(Error::Token);
        }
        let Identity {
            name,
            zone,
            instance,
            has_log,
            ..
        } = &opts.identity;
        for label in [name, zone] {
            if !wire::is_label(label) {
                return Err(Error::Label(label.to_string()));
            }
        }
        opts.workers.size_for(cache.stats().capacity);
        let log = u8::from(*has_log);
        let server_header = format!(
            "\r\noxicache-server: name={name}; zone={zone}; instance={instance:016x}; log={log}"
        );
        Ok(Arc::new(Self {
            cache,
            token: opts.token,
            identity: opts.identity.encode(),
            server_header: server_header.into(),
            idle_timeout: opts.idle_timeout,
            limit: opts.limit,
            tls: opts.tls,
            effects: Effects {
                metrics: opts.metrics,
                log: opts.log,
            },
            auth_timeout: opts.auth_timeout,
            id: crate::worker::front_id(),
            conns: AtomicUsize::new(0),
            workers: opts.workers,
        }))
    }
}

/// A bound listener and what its connections are served with. [`start`] it
/// to serve.
///
/// [`start`]: Server::start
pub struct Server {
    listener: Arc<Listener>,
    shared: Arc<Shared>,
    name: &'static str,
    session: fn(Slot, Instant) -> Box<dyn Session>,
}

impl Server {
    /// Bind `addr` serving `cache` over the framed protocol; peers must
    /// present `opts.token`.
    pub fn bind(addr: SocketAddr, cache: Arc<Cache>, opts: Options) -> Result<Self> {
        Self::bind_as(addr, cache, opts, "tcp", FramedConn::start)
    }

    /// Serve `cache` over the framed protocol on a Unix socket at `path`,
    /// for clients on this machine: the server takes about a quarter less CPU
    /// per request than over loopback. Peers must present `opts.token` here
    /// too; `opts.tls` is not used. A socket left there by a server that was
    /// killed is replaced, one that is served is not. Who may connect is up
    /// to the file's mode, set by the umask, and its directory's.
    pub fn bind_unix(path: &Path, cache: Arc<Cache>, opts: Options) -> Result<Self> {
        opts.workers.check()?;
        let shared = Shared::new(cache, opts.tls(None))?;
        let (listener, file) = unix_listener(path).map_err(|source| Error::BindUnix {
            path: path.into(),
            source,
        })?;
        Ok(Self {
            listener: Arc::new(Listener::Unix(listener, file)),
            shared,
            name: "unix",
            session: FramedConn::start,
        })
    }

    /// Bind `addr` serving `cache` over HTTP; requests must carry
    /// `opts.token`.
    pub fn bind_http(addr: SocketAddr, cache: Arc<Cache>, opts: Options) -> Result<Self> {
        Self::bind_as(addr, cache, opts, "http", crate::http::session)
    }

    /// Bind `addr` for connections that `session` serves; `name` is for
    /// the log.
    fn bind_as(
        addr: SocketAddr,
        cache: Arc<Cache>,
        opts: Options,
        name: &'static str,
        session: fn(Slot, Instant) -> Box<dyn Session>,
    ) -> Result<Self> {
        opts.workers.check()?;
        let shared = Shared::new(cache, opts)?;
        let listener = listener(addr).map_err(|source| Error::Bind { addr, source })?;
        Ok(Self {
            listener: Arc::new(Listener::Tcp(listener)),
            shared,
            name,
            session,
        })
    }

    /// The address bound.
    ///
    /// # Panics
    ///
    /// If it is a Unix socket's.
    pub fn local_addr(&self) -> SocketAddr {
        match &*self.listener {
            Listener::Tcp(l) => l.local_addr().expect("bound listener"),
            Listener::Unix(..) => panic!("a unix socket has no socket address"),
        }
    }

    /// Connections open under the shared limit.
    pub fn open_connections(&self) -> usize {
        self.shared.limit.open()
    }

    /// Whether connections are served over TLS.
    pub fn is_tls(&self) -> bool {
        self.shared.tls.is_some()
    }

    /// Start serving: connections are accepted on one of the worker
    /// threads, under the shared limit, and dealt out to all of them in
    /// turn. Serves until the handle is shut down ([`Running::shutdown`])
    /// or dropped.
    pub fn start(self) -> Running {
        let addr = match &*self.listener {
            Listener::Tcp(_) => self.local_addr().to_string(),
            Listener::Unix(_, file) => file.path.display().to_string(),
        };
        info!(%addr, tls = self.is_tls(), "listening ({})", self.name);
        let acceptor = Acceptor {
            listener: self.listener.clone(),
            shared: self.shared.clone(),
            session: self.session,
            permit: None,
        };
        self.shared.workers.listen(acceptor);
        Running {
            front: self,
            listening: true,
        }
    }
}

/// A [`Server`] being served. Dropping it stops at once: the listener is
/// closed and every connection it accepted is closed before `drop`
/// returns. [`shutdown`](Self::shutdown) stops gracefully.
pub struct Running {
    front: Server,
    /// Its connections are being accepted.
    listening: bool,
}

impl std::ops::Deref for Running {
    type Target = Server;

    fn deref(&self) -> &Server {
        &self.front
    }
}

impl Running {
    /// Stop accepting, tell open connections the server is stopping (HTTP
    /// closes them after the request in progress; framed connections are
    /// left to finish), give them two seconds (`DRAIN_TIMEOUT`) to close,
    /// then close the rest.
    pub fn shutdown(self) {
        Self::shutdown_all(vec![self]);
    }

    /// [`shutdown`](Self::shutdown) of several, which drain at once, so that
    /// none waits for a slower one.
    pub fn shutdown_all(mut servers: Vec<Self>) {
        for s in &mut servers {
            s.stop_accepting();
            let shared = &s.front.shared;
            let open = shared.conns.load(Ordering::Acquire);
            if open > 0 {
                info!(open, front = s.front.name, "draining connections");
                shared.workers.stop(shared.id);
            }
        }
        let end = Instant::now() + DRAIN_TIMEOUT;
        for s in &servers {
            wait_closed(&s.front.shared, end);
        }
        // Dropping closes what is left.
    }

    fn stop_accepting(&mut self) {
        if !std::mem::take(&mut self.listening) {
            return;
        }
        let shared = &self.front.shared;
        shared.workers.unlisten(shared.id);
        // Before the socket stops answering: from then on another server may
        // take its place, and the file would be that one's.
        if let Listener::Unix(_, file) = &*self.front.listener {
            file.remove();
        }
        // Refuse new connections from here on; those in the backlog are
        // reset when the listener closes.
        // SAFETY: plain syscall on a socket we own.
        unsafe { libc::shutdown(self.front.listener.fd(), libc::SHUT_RDWR) };
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop_accepting();
        let shared = &self.front.shared;
        if shared.conns.load(Ordering::Acquire) > 0 {
            shared.workers.abort(shared.id);
            wait_closed(shared, Instant::now() + Duration::from_secs(5));
        }
    }
}

/// Wait until every connection of `shared` is closed, or `end`.
fn wait_closed(shared: &Shared, end: Instant) {
    while shared.conns.load(Ordering::Acquire) > 0 && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// How long the kernel holds a connection that has sent nothing before it
/// is accepted all the same (`TCP_DEFER_ACCEPT`), as long as the AUTH
/// deadline. The kernel counts it in SYN-ACK retransmissions: 30 s is five,
/// which a silent peer answers 31 s in.
const DEFER_ACCEPT_SECS: libc::c_int = AUTH_TIMEOUT.as_secs() as libc::c_int;

/// What connections are accepted from.
enum Listener {
    Tcp(TcpListener),
    /// And its file, removed when the listener stops.
    Unix(UnixListener, SocketFile),
}

impl Listener {
    fn fd(&self) -> RawFd {
        match self {
            Self::Tcp(l) => l.as_raw_fd(),
            Self::Unix(l, _) => l.as_raw_fd(),
        }
    }
}

/// The file a Unix socket was bound at, told from one put in its place since
/// by its inode, which the socket keeps from being used again.
struct SocketFile {
    path: PathBuf,
    /// Device and inode.
    id: (u64, u64),
}

impl SocketFile {
    fn at(path: &Path) -> std::io::Result<Self> {
        let m = std::fs::symlink_metadata(path)?;
        Ok(Self {
            path: path.into(),
            id: (m.dev(), m.ino()),
        })
    }

    /// Remove it, unless it is another server's by now.
    fn remove(&self) {
        if Self::at(&self.path).is_ok_and(|f| f.id == self.id) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Lock the directory of `path`, for servers that start at once to take turns.
/// Another program's lock on it is waited for a second, no longer, and one that
/// cannot be had is gone without.
fn lock_dir(path: &Path) -> Option<File> {
    let dir = File::open(Path::new(".").join(path.parent()?)).ok()?;
    let end = Instant::now() + Duration::from_secs(1);
    while matches!(dir.try_lock(), Err(TryLockError::WouldBlock)) && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(1));
    }
    Some(dir)
}

/// A Unix socket listening at `path`, in place of one nobody serves any more.
fn unix_listener(path: &Path) -> std::io::Result<(UnixListener, SocketFile)> {
    // Else the socket another server has bound since it was found stale would
    // be removed, or one it has bound but does not listen on yet found stale.
    let _lock = lock_dir(path);
    let listener = match UnixListener::bind(path) {
        Err(e) if e.kind() == ErrorKind::AddrInUse && is_stale(path) => {
            std::fs::remove_file(path)?;
            UnixListener::bind(path)?
        }
        l => l?,
    };
    let file = SocketFile::at(path)?;
    // As for TCP. There is no `TCP_DEFER_ACCEPT` here: a silent peer holds a
    // slot until its AUTH deadline.
    listener.set_nonblocking(true)?;
    Ok((listener, file))
}

/// Whether `path` is a socket that refuses connections. Any other error may
/// be a server that is busy, or that this one may not connect to. Does not wait
/// for one whose backlog is full, which could take for ever.
fn is_stale(path: &Path) -> bool {
    use socket2::{Domain, SockAddr, Socket, Type};
    let connect = || {
        let socket = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        socket.set_nonblocking(true)?;
        socket.connect(&SockAddr::unix(path)?)
    };
    std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket())
        && connect().is_err_and(|e| e.kind() == ErrorKind::ConnectionRefused)
}

/// A listening socket with `SO_REUSEADDR`, shared by both front ends.
fn listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    // Every client of both front ends speaks first (an AUTH frame, a TLS
    // ClientHello, an HTTP request), so a connection is accepted once its
    // first bytes are in, and a peer that connects and sends nothing takes
    // no slot under `--max-conns` until the kernel stops waiting for it.
    // Its AUTH deadline starts when it is accepted. A hint: refused,
    // connections are accepted as before.
    // SAFETY: a valid socket and a pointer to a `c_int` of the size given.
    let r = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_DEFER_ACCEPT,
            (&DEFER_ACCEPT_SECS as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if r != 0 {
        debug!(error = %std::io::Error::last_os_error(), "TCP_DEFER_ACCEPT not set");
    }
    // The worker polls it, so `accept` must not block when a connection
    // that made the listener readable is gone by then.
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    Ok(socket.into())
}

/// A front end's listener as the worker accepting for it sees it: each
/// connection is admitted under the shared limit and served with a session
/// of the front end's protocol.
pub(crate) struct Acceptor {
    /// The front end's socket, let go of by the worker once it is done with
    /// it.
    listener: Arc<Listener>,
    shared: Arc<Shared>,
    session: fn(Slot, Instant) -> Box<dyn Session>,
    /// A slot taken for the next connection.
    permit: Option<Permit>,
}

impl Acceptor {
    pub fn front(&self) -> FrontId {
        self.shared.id
    }

    pub fn fd(&self) -> RawFd {
        self.listener.fd()
    }

    /// Take a slot under the limit for the next connection, unless one is
    /// held already. `false` at the limit: `waker` is then queued and
    /// handed a slot in turn (see [`admitted`](Self::admitted)).
    ///
    /// A slot is taken only once a connection is waiting, so an idle
    /// listener holds none: with the last slot free, whichever front end
    /// has a connection first gets it.
    pub fn admit(&mut self, waker: impl FnOnce() -> Waker) -> bool {
        if self.permit.is_some() {
            return true;
        }
        self.permit = self.shared.limit.acquire(waker);
        self.permit.is_some()
    }

    /// Whether a connection is waiting to be accepted.
    pub fn waiting(&self) -> bool {
        let mut fd = libc::pollfd {
            fd: self.fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one live `pollfd`, for a socket we own; no wait.
        unsafe { libc::poll(&mut fd, 1, 0) > 0 }
    }

    /// The slot this listener was waiting for.
    pub fn admitted(&mut self, permit: Permit) {
        debug_assert!(self.permit.is_none());
        self.permit = Some(permit);
    }

    /// Accept a connection under the slot taken for it: `Ok(None)` if it
    /// could not be set up, and `WouldBlock` if none is waiting. On an
    /// error the slot goes back.
    pub fn accept(&mut self) -> std::io::Result<Option<NewConn>> {
        let accepted = match &*self.listener {
            Listener::Tcp(l) => l.accept().map(|(s, remote)| (s.into(), Some(remote))),
            Listener::Unix(l, _) => l.accept().map(|(s, _)| (s.into(), None)),
        };
        let (fd, remote): (OwnedFd, Option<SocketAddr>) =
            accepted.inspect_err(|_| self.permit = None)?;
        let permit = self.permit.take().expect("admitted before `accept`");
        debug!(
            remote = remote.map(tracing::field::display),
            "connection open"
        );
        let fd = if remote.is_some() {
            let stream = TcpStream::from(fd);
            if let Err(e) = stream.set_nodelay(true) {
                debug!(error = %e, "connection not served");
                return Ok(None);
            }
            stream.into()
        } else {
            fd
        };
        let shared = &self.shared;
        // Held until the connection is done, whatever the reason.
        let slot = permit.into_slot(shared.clone());
        // The handshake, and on TCP the AUTH, must be done by then.
        let first = Instant::now() + shared.auth_timeout;
        Ok(Some(NewConn {
            fd,
            front: shared.id,
            tls: shared.tls.clone(),
            session: (self.session)(slot, first),
        }))
    }

    /// Accept no more: out of the queue for a slot, and any slot held
    /// given back.
    pub fn stop(&mut self) {
        self.shared.limit.cancel(self.shared.id);
        self.permit = None;
    }
}

/// A framed-protocol connection: authentication, then requests to
/// [`dispatch`].
struct FramedConn {
    slot: Slot,
    authed: bool,
    /// The largest body accepted: [`MAX_AUTH_FRAME`] until AUTH.
    max_frame: usize,
    /// Accept time plus the AUTH cap.
    auth_deadline: Instant,
}

impl FramedConn {
    fn start(slot: Slot, first: Instant) -> Box<dyn Session> {
        Box::new(Self {
            slot,
            authed: false,
            max_frame: MAX_AUTH_FRAME,
            auth_deadline: first,
        })
    }

    /// Serve the first request, which must be an AUTH: how much of `input`
    /// it took, and what is next if that is not to serve the rest.
    #[cold]
    fn authenticate(&mut self, input: &[u8], out: &mut FrameWriter) -> (usize, Option<Next>) {
        let shared = &*self.slot;
        let (op, body) = match split_frame(input, self.max_frame) {
            Ok(Some(f)) => f,
            Ok(None) => return (0, Some(Next::Read)),
            Err(e) => {
                refuse(out, Status::TooLarge, ALONE, e);
                return (0, Some(Next::Close));
            }
        };
        let used = HEADER_LEN + body.len();
        if op != Op::Auth as u8 || !ct_eq(&shared.token, body) {
            shared
                .effects
                .metrics
                .auth_failures
                .fetch_add(1, Ordering::Relaxed);
            let why = Bytes::from_static(b"auth required");
            out.frame(Status::Unauthorized as u8, why);
            return (used, Some(Next::Close));
        }
        out.frame(Status::Ok as u8, shared.identity.clone());
        self.authed = true;
        self.max_frame = MAX_FRAME;
        (used, None)
    }

    /// The fixed AUTH deadline, then `now` plus the idle timeout.
    fn deadline(&self, now: Instant) -> Option<Instant> {
        if self.authed {
            self.slot.idle_timeout.and_then(|d| now.checked_add(d))
        } else {
            Some(self.auth_deadline)
        }
    }
}

impl Session for FramedConn {
    fn serve(&mut self, input: &[u8], out: &mut FrameWriter, guard: &Guard) -> (usize, Next) {
        let mut used = 0;
        if !self.authed {
            match self.authenticate(input, out) {
                (n, None) => used = n,
                (n, Some(next)) => return (n, next),
            }
        }
        let shared = &*self.slot;
        let mut warmed = Warmed::new();
        let next = loop {
            if out.len() >= MAX_OUT {
                break Next::Full;
            }
            let rest = &input[used..];
            let (op, body) = match split_frame(rest, self.max_frame) {
                Ok(Some(f)) => f,
                Ok(None) => break Next::Read,
                Err(e) => {
                    refuse(out, Status::TooLarge, ALONE, e);
                    break Next::Close;
                }
            };
            let len = HEADER_LEN + body.len();
            used += match split_frame(&rest[len..], self.max_frame) {
                Ok(Some(_)) => {
                    let w = Window::of(rest, self.max_frame);
                    w.serve(rest, self.max_frame, shared, &mut warmed, out, guard)
                }
                // Alone: nothing for its misses to overlap with.
                _ => {
                    if op == Op::Get as u8 {
                        got(shared.cache.get_in(body, guard), out);
                    } else {
                        single(op, body, shared, out, guard);
                    }
                    len
                }
            };
        };
        (used, next)
    }

    fn sample(&self, served: &[u8]) {
        // Without the token nothing gets into the report.
        if !self.authed {
            return;
        }
        self.slot.effects.metrics.hot.sample_frames(served);
    }

    /// The keys of the complete frames, if there are no more than
    /// [`WARM_FRAMES`]: a deeper pipeline is a [`Window`]'s.
    fn warm<'a>(&'a self, input: &'a [u8], warm: &mut Warm<'a>) {
        if !self.authed {
            return;
        }
        let mut frames: [(u8, &[u8]); WARM_FRAMES] = [(0, &[]); WARM_FRAMES];
        let (mut at, mut n) = (0, 0);
        while let Ok(Some((op, body))) = split_frame(&input[at..], self.max_frame) {
            if n == WARM_FRAMES {
                return;
            }
            at += HEADER_LEN + body.len();
            frames[n] = (op, body);
            n += 1;
        }
        for &(op, body) in &frames[..n] {
            warm_op(op, body, &self.slot.cache, warm);
        }
    }

    fn need(&self, input: &[u8]) -> Option<usize> {
        Some(match input.first_chunk() {
            Some(h) => HEADER_LEN.saturating_add(wire::decode_header(h).1),
            None => HEADER_LEN,
        })
    }

    /// A SET or SETEX's value is received straight into the entry that
    /// stores it, once its key is in: a large value is not held whole in
    /// the input buffer and then copied. Anything the normal path would
    /// refuse (before AUTH, over the frame limit, malformed, too large for
    /// the cache) takes the normal path, which answers it.
    fn vacant(&mut self, input: &[u8]) -> Option<(usize, Vacant)> {
        if !self.authed {
            return None;
        }
        let (h, body) = input.split_first_chunk::<HEADER_LEN>()?;
        let (op, len) = wire::decode_header(h);
        if len > self.max_frame || !wire::is_set(op) {
            return None;
        }
        // `input` holds this request alone: all after the key is value.
        let (key, arrived, ttl) = set_body(op, body).ok()?;
        let start = input.len() - arrived.len();
        let value = (HEADER_LEN + len).checked_sub(start)?;
        let v = self.slot.cache.vacant(key, value, ttl).ok()?;
        Some((start, v))
    }

    /// Answered as a SET that refuses its value: a `rebalance` since
    /// `vacant` may have shrunk the shards below it.
    fn filled(&mut self, v: Vacant, out: &mut FrameWriter) {
        if hot::due() {
            self.slot.effects.metrics.hot.sample_key(v.key());
        }
        let Shared { cache, effects, .. } = &*self.slot;
        let hash = effects.log.as_ref().map(|_| cache.hash(v.key()));
        stored(cache.insert(v), effects, out, ALONE);
        if let (Some(log), Some(hash)) = (&effects.log, hash) {
            log.changed(hash);
        }
    }

    /// Until AUTH the deadline is fixed; after it the idle clock restarts
    /// at every wait, so a peer only has to move something within each
    /// `idle` window, not finish a request. An idle timeout too large to
    /// add to the clock is none.
    fn read_deadline(&mut self, now: Instant) -> Option<Instant> {
        self.deadline(now)
    }

    /// The flush is under the same clock: a peer that stops reading would
    /// otherwise hold its connection slot forever. The last answer before
    /// closing is bounded too, without an idle timeout by the AUTH one: the
    /// connection is going either way.
    fn flush_deadline(&self, now: Instant, closing: bool) -> Option<Instant> {
        let d = self.deadline(now);
        if closing {
            d.or_else(|| now.checked_add(AUTH_TIMEOUT))
        } else {
            d
        }
    }
}

/// `n` connections that no socket feeds, for [`Fed`](crate::Fed).
#[cfg(feature = "bench")]
pub(crate) fn sessions(
    cache: Arc<Cache>,
    token: &[u8],
    n: usize,
    http: bool,
) -> Vec<Box<dyn Session>> {
    let mut opts = Options::on(Workers::none(), token);
    // The same in every run, as its answers are to be.
    opts.identity.instance = 1;
    opts.identity.name = "bench".into();
    let shared = Shared::new(cache, opts).expect("a token");
    let start = if http {
        crate::http::session
    } else {
        FramedConn::start
    };
    let slot = || {
        let permit = shared.limit.acquire(|| unreachable!("a free slot"));
        permit.expect("a free slot").into_slot(shared.clone())
    };
    (0..n)
        .map(|_| start(slot(), Instant::now() + AUTH_TIMEOUT))
        .collect()
}

/// Have the lookup of a request that is served alone warmed.
#[inline]
pub(crate) fn warm_op<'a>(op: u8, body: &'a [u8], cache: &'a Cache, warm: &mut Warm<'a>) {
    if let Some(key) = frame_key(op, body) {
        let rewrite = has(REWRITE_OPS | RUN_OPS, op);
        warm.key(cache, key, has(READ_OPS, op), rewrite);
    }
}

/// Frames a [`Window`] holds: a client's pipeline depth, about. The lookups
/// of one are warmed together, and the next is made once those are served,
/// so the lines warmed are still in L1/L2 when they are read.
const LOOKAHEAD: usize = 16;

/// The first complete frames of some input, two at least, taken apart once
/// for all that is then done with them: a pass over all of them for each
/// step, as a vector of a column store or of VPP's packet graph goes through
/// one operator after another.
struct Window<'a> {
    /// The first `n` are frames.
    ops: [u8; LOOKAHEAD],
    bodies: [&'a [u8]; LOOKAHEAD],
    n: usize,
    kind: Kind,
}

/// What a [`Window`] holds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// GETs alone.
    Gets,
    /// Writes that all go in one run of [`write_run`].
    Run,
    Mixed,
}

impl<'a> Window<'a> {
    #[inline(always)]
    fn of(input: &'a [u8], max_frame: usize) -> Self {
        let mut ops = [0; LOOKAHEAD];
        let mut bodies: [&[u8]; LOOKAHEAD] = [&[]; LOOKAHEAD];
        let mut n = 0;
        let mut rest = input;
        // What the ops have that a GET has not.
        let mut others = 0;
        for (o, b) in ops.iter_mut().zip(&mut bodies) {
            let Ok(Some((op, body))) = split_frame(rest, max_frame) else {
                break;
            };
            rest = &rest[HEADER_LEN + body.len()..];
            (*o, *b) = (op, body);
            n += 1;
            others |= op ^ Op::Get as u8;
        }
        let kind = if others == 0 {
            Kind::Gets
        } else if has(RUN_OPS, ops[0]) && ops[..n].iter().all(|&op| same_run(ops[0], op)) {
            Kind::Run
        } else {
            Kind::Mixed
        };
        Self {
            ops,
            bodies,
            n,
            kind,
        }
    }

    /// Warm the cache lookups of the frames' keys, so that the memory misses
    /// of pipelined requests overlap the way a BATCH's do instead of each
    /// stalling in turn. A hint only: answers are what they would be without
    /// it. What the lookups learned is left in `warmed`, for the GETs among
    /// the frames to end them there.
    #[inline(always)]
    fn warm<'g>(&self, cache: &'g Cache, guard: &'g Guard, warmed: &mut Warmed<'g>)
    where
        'a: 'g,
    {
        let mut keys: [&[u8]; LOOKAHEAD] = [&[]; LOOKAHEAD];
        let mut ops = [0u8; LOOKAHEAD];
        let (mut n, mut reads) = (0, 0);
        // A bit for each op seen: GETs and SETs alone, as most passes are,
        // need no look at which of the frames rewrite.
        let mut seen = 0u32;
        for (&op, body) in self.ops.iter().zip(self.bodies).take(self.n) {
            if let Some(k) = mixed_key(op, body) {
                keys[n] = k;
                ops[n] = op;
                seen |= 1u32.wrapping_shl(u32::from(op));
                reads |= u32::from(has(READ_OPS, op)) << n;
                n += 1;
            }
        }
        let rewrites = if seen & REWRITE_OPS == 0 {
            0
        } else {
            rewriting(&ops[..n])
        };
        cache.warm(&keys[..n], reads, rewrites, guard, warmed);
    }

    /// Serve the frames, which `input` starts with, and those after them
    /// that go on a run of writes, until the output is over [`MAX_OUT`].
    /// Returns the bytes of `input` served.
    #[inline(always)]
    fn serve<'g>(
        &self,
        input: &[u8],
        max_frame: usize,
        shared: &'g Shared,
        warmed: &mut Warmed<'g>,
        out: &mut FrameWriter,
        guard: &'g Guard,
    ) -> usize
    where
        'a: 'g,
    {
        let Shared { cache, effects, .. } = shared;
        match self.kind {
            Kind::Gets => {
                cache.warm(&self.bodies[..self.n], !0, 0, guard, warmed);
                return gets(cache, warmed.all(), out, guard);
            }
            // A run of writes warms its own lookups.
            Kind::Run => {}
            Kind::Mixed => self.warm(cache, guard, warmed),
        }
        let ops = &self.ops[..self.n];
        let bodies = &self.bodies[..self.n];
        let (mut i, mut used) = (0, 0);
        while i < ops.len() && out.len() < MAX_OUT {
            let op = ops[i];
            if op == Op::Get as u8 {
                // Those in a row are counted together.
                let mut reads = cache.reads(guard);
                while i < ops.len() && ops[i] == op && out.len() < MAX_OUT {
                    let key = bodies[i];
                    match warmed.of(key) {
                        Some(w) => got(reads.get(w), out),
                        None => got(cache.get_in(key, guard), out),
                    }
                    used += HEADER_LEN + key.len();
                    i += 1;
                }
                continue;
            }
            let body = bodies[i];
            used += HEADER_LEN + body.len();
            i += 1;
            let rest = &input[used..];
            match writes(op, body, rest, max_frame, cache, effects, out) {
                Some(more) => {
                    let end = used + more;
                    while i < ops.len() && used < end {
                        used += HEADER_LEN + bodies[i].len();
                        i += 1;
                    }
                    used = end;
                }
                None => single(op, body, shared, out, guard),
            }
        }
        used
    }
}

/// Serve GETs of the keys warmed, until the output is over [`MAX_OUT`]; the
/// first in any case. Returns how many bytes of input their frames took.
#[inline(always)]
fn gets<'g>(
    cache: &'g Cache,
    keys: &[oxicache_core::Warm<'g>],
    out: &mut FrameWriter,
    guard: &'g Guard,
) -> usize {
    let mut reads = cache.reads(guard);
    let mut used = 0;
    for w in keys {
        got(reads.get(w), out);
        used += HEADER_LEN + w.key().len();
        if out.len() >= MAX_OUT {
            break;
        }
    }
    used
}

/// Serve a request, of an authenticated connection, that is in no run.
#[inline]
fn single(op: u8, body: &[u8], shared: &Shared, out: &mut FrameWriter, guard: &Guard) {
    // Once is enough, but asking again is no error.
    if op == Op::Auth as u8 {
        out.frame(Status::Ok as u8, shared.identity.clone());
    } else {
        dispatch(op, body, &shared.cache, &shared.effects, out, guard);
    }
}

/// Which of `ops` are [`REWRITE_OPS`], a bit each.
#[inline(never)]
fn rewriting(ops: &[u8]) -> u32 {
    ops.iter()
        .rev()
        .fold(0, |m, &op| m << 1 | u32::from(has(REWRITE_OPS, op)))
}

/// The most frames a connection's input may hold for [`Session::warm`] to
/// take their keys: a shallow pipeline, whose look-ahead overlaps little.
/// A deeper one warms its own.
const WARM_FRAMES: usize = 2;

/// A mask of the ops in `list`, one bit per op byte.
const fn ops(list: &[Op]) -> u32 {
    let mut mask = 0;
    let mut i = 0;
    while i < list.len() {
        mask |= 1 << list[i] as u8;
        i += 1;
    }
    mask
}

/// Whether `op` is in `mask` (built by [`ops`]): one shift and test, with
/// no branch per op.
#[inline(always)]
fn has(mask: u32, op: u8) -> bool {
    mask.checked_shr(u32::from(op)).is_some_and(|m| m & 1 == 1)
}

/// Ops whose body is the key alone.
const KEY_OPS: u32 = ops(&[Op::Get, Op::Del, Op::GetDel, Op::Persist, Op::Ttl]);
/// Ops that answer with the value.
const READ_OPS: u32 = ops(&[Op::Get, Op::GetDel, Op::LeaseGet]);
/// Ops that go to the queue slot of the entry the key has, but for
/// [`RUN_OPS`], whose runs warm it themselves. (An ADD or a LEASESET stores
/// where there is no entry.)
const REWRITE_OPS: u32 = ops(&[Op::Incr, Op::Decr, Op::Take, Op::Expire]);
/// Ops whose body has the key behind something else, but for the SETs.
const PREFIXED_OPS: u32 = ops(&[
    Op::LeaseGet,
    Op::LeaseSet,
    Op::Add,
    Op::Expire,
    Op::Take,
    Op::Incr,
    Op::Decr,
]);
/// Ops [`writes`] serves runs of.
const RUN_OPS: u32 = ops(&[Op::Set, Op::SetEx, Op::SetXf, Op::Del, Op::GetDel]);

/// Ops that [`batch_other`] serves one item at a time.
const SINGLE_OPS: u32 = ops(&[
    Op::LeaseGet,
    Op::LeaseSet,
    Op::Add,
    Op::Expire,
    Op::Persist,
    Op::Ttl,
    Op::Incr,
    Op::Decr,
]);

/// The key a frame looks up, the first of a TAKE's; `None` for a frame
/// without one. Some other bytes of the body if it does not parse, which
/// does no harm to a hint.
#[inline]
fn frame_key(op: u8, body: &[u8]) -> Option<&[u8]> {
    /// Out of line: the parsing of the rarer ops stays out of the loops
    /// that GETs and SETs run through.
    #[inline(never)]
    fn prefixed(op: u8, body: &[u8]) -> &[u8] {
        wire::key_of(op, body)
    }
    if has(KEY_OPS, op) {
        Some(body)
    } else if wire::is_set(op) {
        wire::any_set_body(op, body).ok().map(|(k, ..)| k)
    } else if has(PREFIXED_OPS, op) {
        Some(prefixed(op, body))
    } else {
        None
    }
}

/// [`frame_key`] of a frame among others. GETs and SETs, most of those, come
/// in no order the CPU could learn: which of the two it is picks where the
/// key is, not a branch.
#[inline(always)]
fn mixed_key(op: u8, body: &[u8]) -> Option<&[u8]> {
    let set = op == Op::Set as u8;
    if (set | (op == Op::Get as u8))
        && let Some(&klen) = body.first_chunk()
    {
        let klen = u32::from_le_bytes(klen) as usize;
        let (at, len) = select_unpredictable(set, (size_of::<u32>(), klen), (0, body.len()));
        return body.get(at..)?.get(..len);
    }
    frame_key(op, body)
}

/// Serve a run of pipelined SETs (and SETEXs and SETXFs), of DELs or of
/// GETDELs, that `op` and `body` start and the frames at the head of `rest`
/// go on, through [`Cache::set_many`], [`Cache::del_many`] or
/// [`Cache::getdel_many_while`], which take each shard's mutex
/// once for the run's writes to it. Every frame is answered as it would be
/// alone, in order: the writes of one shard keep their order, and the
/// client sent the run without waiting on any of it, so it cannot tell
/// the shards apart in time. Returns the bytes of `rest` served, or `None`
/// when `op` starts no run of two or more, for [`dispatch`] to serve.
///
/// The tests that rule a run out are inlined into the caller, so a frame
/// that starts none (every GET, a lone write) pays an op mask and a header
/// read, and no call.
#[inline(always)]
fn writes(
    op: u8,
    body: &[u8],
    rest: &[u8],
    max_frame: usize,
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
) -> Option<usize> {
    if !has(RUN_OPS, op) {
        return None;
    }
    let h = rest.first_chunk::<HEADER_LEN>()?;
    if !same_run(op, h[0]) {
        return None;
    }
    write_run(op, body, rest, max_frame, cache, effects, out)
}

/// Whether a frame of op `o` goes on a run that `op` starts: SETs, SETEXs
/// and SETXFs run together, DELs and GETDELs each with their own kind.
#[inline(always)]
fn same_run(op: u8, o: u8) -> bool {
    if wire::is_set(op) {
        wire::is_set(o)
    } else {
        o == op
    }
}

/// The body of [`writes`], for an `op` that the next frame may go on.
#[inline(never)]
fn write_run(
    op: u8,
    body: &[u8],
    rest: &[u8],
    max_frame: usize,
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
) -> Option<usize> {
    if !wire::is_set(op) {
        let mut keys: [&[u8]; WRITE_RUN] = [&[]; WRITE_RUN];
        keys[0] = body;
        let (mut n, mut at) = (1, 0);
        while n < WRITE_RUN
            && let Ok(Some((o, k))) = split_frame(&rest[at..], max_frame)
            && same_run(op, o)
        {
            keys[n] = k;
            n += 1;
            at += HEADER_LEN + k.len();
        }
        if n == 1 {
            return None;
        }
        if op == Op::Del as u8 {
            let keys = &keys[..n];
            cache.del_many(keys.iter().copied(), |found| found_or_not(found, out));
            effects.all_changed(cache, keys.iter().copied());
            return Some(at);
        }
        // Only the frames answered are consumed: the rest wait, as they
        // would one by one, until the output drains below `MAX_OUT`.
        let answered = getdel_pipelined(&keys[..n], cache, out);
        effects.all_changed(cache, keys[..answered].iter().copied());
        return Some(keys[1..answered].iter().map(|k| HEADER_LEN + k.len()).sum());
    }
    let mut entries: [(&[u8], &[u8], Ttl); WRITE_RUN] = [(&[], &[], Ttl::NONE); WRITE_RUN];
    entries[0] = set_body(op, body).ok()?;
    let (mut n, mut at) = (1, 0);
    // A frame that does not parse ends the run, to be refused on its own.
    while n < WRITE_RUN
        && let Ok(Some((o, b))) = split_frame(&rest[at..], max_frame)
        && same_run(op, o)
        && let Ok(kv) = set_body(o, b)
    {
        entries[n] = kv;
        n += 1;
        at += HEADER_LEN + b.len();
    }
    if n == 1 {
        return None;
    }
    let entries = &entries[..n];
    match cache.set_many(entries.iter().copied()) {
        Ok(()) => {
            for _ in entries {
                out.header(Status::Ok as u8, 0);
            }
        }
        // Something does not fit: store what does, one by one, so each
        // frame answers for itself.
        Err(_) => {
            for &(k, v, ttl) in entries {
                stored(cache.set_ex(k, v, ttl), effects, out, ALONE);
            }
        }
    }
    // Those refused as well: they removed what was there.
    effects.all_changed(cache, entries.iter().map(|(k, ..)| *k));
    Some(at)
}

/// The key, value and expiry of a SET, SETEX or SETXF body, by its op.
#[inline(always)]
fn set_body(op: u8, body: &[u8]) -> std::result::Result<(&[u8], &[u8], Ttl), wire::DecodeError> {
    let (k, v, ttl, early) = wire::any_set_body(op, body)?;
    Ok((k, v, Ttl::with_early(ttl, u64::from(early))))
}

/// Constant-time byte comparison (`subtle`), so a wrong token's reply time
/// does not reveal how many leading bytes matched. Unequal lengths compare
/// unequal at once: that reveals only the token's length, which is not
/// secret.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    a.ct_eq(b).into()
}

/// Route a request to the cache and append the response frame to `out`.
/// `guard` is the caller's epoch pin; a GET's entry is borrowed under it
/// (and cloned only when the value is written by reference).
pub fn dispatch(
    op: u8,
    body: &[u8],
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
    guard: &Guard,
) {
    match Op::from_u8(op) {
        Some(Op::Get) => got(cache.get_in(body, guard), out),
        Some(Op::Set | Op::SetEx | Op::SetXf) => match set_body(op, body) {
            // The cache copies key and value into its own allocation, so the
            // request body is released as soon as this returns.
            Ok((k, v, ttl)) => {
                stored(cache.set_ex(k, v, ttl), effects, out, ALONE);
                effects.changed(cache, k);
            }
            Err(e) => refuse(out, Status::BadRequest, ALONE, e),
        },
        Some(Op::Del) => {
            found_or_not(cache.del(body), out);
            effects.changed(cache, body);
        }
        Some(Op::GetDel) => getdel(body, cache, effects, out, guard),
        Some(Op::LeaseGet | Op::LeaseSet) => lease(op, body, cache, effects, out, guard, ALONE),
        Some(Op::Add) => add(body, cache, effects, out, ALONE),
        Some(Op::Expire | Op::Persist | Op::Ttl) => ttl(op, body, cache, effects, out, ALONE),
        Some(Op::Take) => take(body, cache, out),
        Some(Op::Incr | Op::Decr) => incr(op, body, cache, out, ALONE),
        Some(Op::Batch) => batch(body, cache, effects, out),
        // AUTH here means already authenticated: a no-op. PING is the
        // client's heartbeat; its body is ignored rather than validated, so
        // a future client can attach something without being refused.
        Some(Op::Auth | Op::Ping) => out.header(Status::Ok as u8, 0),
        None => refuse(
            out,
            Status::UnknownOp,
            ALONE,
            format_args!("unknown op {op}"),
        ),
    }
}

/// Answer a GET with what was found.
#[inline(always)]
fn got(found: Option<EntryRef<'_>>, out: &mut FrameWriter) {
    match found {
        Some(e) => match e.value() {
            Value::Bytes(v) if v.len() < COPY_VALUE_BELOW => out.frame_slice(Status::Ok as u8, v),
            v => got_other(&e, v, out),
        },
        None => out.header(Status::NotFound as u8, 0),
    }
}

/// [`got`] a value that is a number or not short.
#[inline(never)]
fn got_other(e: &Entry, v: Value<'_>, out: &mut FrameWriter) {
    if v.len() > MAX_RESPONSE {
        refuse(out, Status::TooLarge, ALONE, over_limit(v.len()))
    } else {
        value(e, v, out)
    }
}

/// Why a value or a reply of `len` bytes is refused.
#[cold]
pub(crate) fn over_limit(len: usize) -> String {
    format!("response of {len} bytes exceeds the limit")
}

/// Why a value of `len` bytes is refused as an item of a batch.
#[cold]
fn over_rest(len: usize) -> String {
    format!("value of {len} bytes does not fit in the rest of the batch's response")
}

/// Serve one GETDEL. Out of line, as [`getdel_pipelined`] is, so that GETDEL's
/// code does not grow [`dispatch`], [`batch`] and [`writes`]: grown, they
/// stop being inlined into their callers, and GET pays for the call.
#[inline(never)]
fn getdel(key: &[u8], cache: &Cache, effects: &Effects, out: &mut FrameWriter, guard: &Guard) {
    taken(cache.getdel_in(key, guard), out);
    effects.changed(cache, key);
}

/// Serve one LEASEGET or LEASESET, its answer kept within `room` bytes
/// (header included): a value that does not fit is `TooLarge`, a refusal's
/// message is left out where it does not fit. Out of line, as [`getdel`]
/// is.
#[inline(never)]
fn lease(
    op: u8,
    body: &[u8],
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
    guard: &Guard,
    room: usize,
) {
    if op == Op::LeaseGet as u8 {
        let (ms, key) = match wire::lease_get_body(body) {
            Ok(b) => b,
            Err(e) => return refuse(out, Status::BadRequest, room, e),
        };
        // A won lease answers with its token, the longest answer that is
        // not a value. Without room for it (the end of a full batch), take
        // no lease: one whose token is lost would make every other reader
        // of the key wait until it lapses, and an answer past `room` would
        // throw the whole batch reply away after its items took effect.
        if room < U64_ANSWER {
            return refuse(
                out,
                Status::TooLarge,
                room,
                "no room left in the reply for a lease",
            );
        }
        match cache.lease_get_in(key, u64::from(ms), guard) {
            Leased::Hit(e) => match e.value() {
                v if HEADER_LEN + v.len() <= room => value(&e, v, out),
                v => refuse(out, Status::TooLarge, room, over_limit(v.len())),
            },
            Leased::Won(token) => u64_answer(out, Status::Lease, token),
            Leased::Wait(ms) => {
                out.header(Status::Retry as u8, 4);
                out.put_slice(&ms.to_le_bytes());
            }
            Leased::Miss => out.header(Status::NotFound as u8, 0),
        }
        return;
    }
    let l = match wire::lease_set_body(body) {
        Ok(b) => b,
        Err(e) => return refuse(out, Status::BadRequest, room, e),
    };
    let ttl = Ttl::with_early(l.ttl_ms, u64::from(l.early_ms));
    match cache.lease_set(l.token, l.key, l.value, ttl) {
        Ok(true) => {
            out.header(Status::Ok as u8, 0);
            effects.filled(cache, l.key);
        }
        Ok(false) => out.header(Status::NotFound as u8, 0),
        Err(e) => too_large(e, effects, out, room),
    }
}

/// Serve one ADD: `Ok` if it stored, `Exists` if the key is cached, its
/// refusal kept within `room` bytes (header included). Out of line, as
/// [`getdel`] is.
#[inline(never)]
fn add(body: &[u8], cache: &Cache, effects: &Effects, out: &mut FrameWriter, room: usize) {
    let (ttl, early, k, v) = match wire::set_xf_body(body) {
        Ok(b) => b,
        Err(e) => return refuse(out, Status::BadRequest, room, e),
    };
    match cache.add(k, v, Ttl::with_early(ttl, u64::from(early))) {
        Ok(true) => {
            out.header(Status::Ok as u8, 0);
            effects.filled(cache, k);
        }
        Ok(false) => out.header(Status::Exists as u8, 0),
        Err(e) => too_large(e, effects, out, room),
    }
}

/// The size of an answer that is one `u64`: a LEASE token, a TTL or what
/// an INCR or DECR came to.
const U64_ANSWER: usize = HEADER_LEN + 8;

/// Write an answer of `status` whose body is `n`, little-endian.
#[inline]
fn u64_answer(out: &mut FrameWriter, status: Status, n: u64) {
    out.header(status as u8, 8);
    out.put_slice(&n.to_le_bytes());
}

/// Serve one EXPIRE, PERSIST or TTL, its answer kept within `room` bytes
/// (header included). Out of line, as [`getdel`] is.
#[inline(never)]
fn ttl(op: u8, body: &[u8], cache: &Cache, effects: &Effects, out: &mut FrameWriter, room: usize) {
    let found = match Op::from_u8(op) {
        Some(Op::Expire) => match wire::expire_body(body) {
            Ok((ms, key)) => {
                let retimed = cache.retime(key, ms);
                // Copies that live longer than was asked for are wrong. Without
                // one here, it is not known how long others do. 0 is no end,
                // which none is past.
                if ms > 0 && retimed != Retimed::Later {
                    effects.changed(cache, key);
                }
                retimed != Retimed::Missing
            }
            Err(e) => return refuse(out, Status::BadRequest, room, e),
        },
        Some(Op::Persist) => cache.persist(body),
        _ => return ttl_look(body, cache, out, room),
    };
    found_or_not(found, out)
}

/// Serve one TTL: the milliseconds the key has left, 0 for no expiry.
fn ttl_look(key: &[u8], cache: &Cache, out: &mut FrameWriter, room: usize) {
    // The end of a full batch may have no room for the answer; a look
    // changes nothing, so refusing it loses nothing.
    if room < U64_ANSWER {
        return refuse(
            out,
            Status::TooLarge,
            room,
            "no room left in the reply for a TTL",
        );
    }
    match cache.ttl(key) {
        Some(left) => u64_answer(out, Status::Ok, left.map_or(0, |ms| ms.get())),
        None => out.header(Status::NotFound as u8, 0),
    }
}

/// Serve one INCR or DECR, its answer kept within `room` bytes (header included).
/// Out of line, as [`getdel`] is.
#[inline(never)]
fn incr(op: u8, body: &[u8], cache: &Cache, out: &mut FrameWriter, room: usize) {
    let (delta, ttl, key) = match wire::incr_body(body) {
        Ok(b) => b,
        Err(e) => return refuse(out, Status::BadRequest, room, e),
    };
    // Before anything is changed: a result that cannot be answered would leave
    // the client not knowing that it was made.
    if room < U64_ANSWER {
        return refuse(
            out,
            Status::TooLarge,
            room,
            "no room left in the reply for the result",
        );
    }
    let changed = if op == Op::Decr as u8 {
        cache.decr(key, delta, ttl)
    } else {
        cache.incr(key, delta, ttl)
    };
    match changed {
        Ok(n) => u64_answer(out, Status::Ok, n as u64),
        Err(e @ IncrError::TooLarge(_)) => refuse(out, Status::TooLarge, room, e),
        Err(e) => refuse(out, Status::BadRequest, room, e),
    }
}

/// Serve one TAKE. Out of line, as [`getdel`] is.
#[inline(never)]
fn take(body: &[u8], cache: &Cache, out: &mut FrameWriter) {
    let (asked, n) = match wire::take_body(body) {
        Ok(b) => b,
        Err(e) => return refuse(out, Status::BadRequest, ALONE, e),
    };
    let buckets = asked.map(|b| Bucket {
        key: b.key,
        capacity: b.capacity,
        refill_us: b.refill_us,
    });
    match cache.take_tokens(&buckets[..n]) {
        Ok(t) => {
            out.header(Status::Ok as u8, wire::take_reply_size(n));
            out.put_slice(&t.retry_us.to_le_bytes());
            out.put_slice(&(t.refused_by as u32).to_le_bytes());
            for left in t.remaining() {
                out.put_slice(&left.to_le_bytes());
            }
        }
        Err(e @ TakeError::TooLarge(_)) => refuse(out, Status::TooLarge, ALONE, e),
        Err(e) => refuse(out, Status::BadRequest, ALONE, e),
    }
}

/// Serve a run of pipelined GETDELs through [`Cache::getdel_many_while`]
/// (see [`getdel`]): answered in order while the output is
/// under [`MAX_OUT`] before each, as the loop of
/// [`serve`](FramedConn::serve) would answer them one by one, so a run
/// queues no more than single frames would. The first is always answered
/// (the loop only starts a frame below the limit). Returns how many were.
#[inline(never)]
fn getdel_pipelined(keys: &[&[u8]], cache: &Cache, out: &mut FrameWriter) -> usize {
    let mut queued = out.len();
    cache.getdel_many_while(
        keys.iter().copied(),
        |len| {
            if queued >= MAX_OUT {
                return Verdict::Stop;
            }
            queued += HEADER_LEN + len.unwrap_or(0);
            Verdict::Take
        },
        |t| match t {
            Taken::Value(e) => taken(Some(e), out),
            Taken::Missing | Taken::Kept(_) => taken(None, out),
        },
    )
}

/// A run of GETDELs in the batch begun at `mark`, with `later` items after
/// it: a value goes in while the reply has room for it and a header for
/// every item still to come; one that does not is left in the cache and
/// answered `TooLarge` on its own. So a batch never takes a key whose value
/// it could not return.
#[inline(never)]
fn getdel_batched(
    keys: &[&[u8]],
    later: usize,
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
    mark: Mark,
) {
    // Bytes left for values and refusal messages, a header for every item
    // set aside. Shared with the answers: a refusal's message is written
    // after later keys of its cache chunk were decided, but before those of
    // the next chunk, which must not count on the bytes it took.
    let left = std::cell::Cell::new(room(out, mark, later + keys.len()));
    // Values taken and not yet written, which a refusal's message must
    // leave room for.
    let pending = std::cell::Cell::new(0);
    let mut answered = 0;
    cache.getdel_many_while(
        keys.iter().copied(),
        |len| match len {
            Some(l) if l > left.get() => Verdict::Keep,
            Some(l) => {
                left.set(left.get() - l);
                pending.set(pending.get() + l);
                Verdict::Take
            }
            None => Verdict::Take,
        },
        |t| {
            if !matches!(t, Taken::Kept(_)) {
                effects.changed(cache, keys[answered]);
            }
            answered += 1;
            match t {
                Taken::Value(e) => {
                    pending.set(pending.get() - e.value().len());
                    taken(Some(e), out)
                }
                Taken::Missing => taken(None, out),
                Taken::Kept(l) => {
                    let room = room(out, mark, later + keys.len() - answered)
                        .saturating_sub(pending.get());
                    let before = out.len();
                    refuse(out, Status::TooLarge, room, over_rest(l));
                    // Its header was set aside; its message was not.
                    let msg = out.len() - before - HEADER_LEN;
                    left.set(left.get().saturating_sub(msg));
                }
            }
        },
    );
}

/// The room of an answer that is not a batch's item: any that goes out fits.
const ALONE: usize = HEADER_LEN + MAX_RESPONSE;

/// Bytes the batch reply begun at `mark` has left for the item being
/// answered, once each of the `later` items after it has room for its
/// header: keeping every item's answer within this keeps the reply within
/// [`MAX_RESPONSE`].
#[inline(always)]
fn room(out: &FrameWriter, mark: Mark, later: usize) -> usize {
    MAX_RESPONSE.saturating_sub(out.since(mark) + later * HEADER_LEN)
}

/// A request or an item refused with `status` in `room` bytes: its message
/// if that fits, else the status alone (a header always does; see [`room`]).
#[cold]
#[inline(never)]
fn refuse(out: &mut FrameWriter, status: Status, room: usize, msg: impl std::fmt::Display) {
    let msg = msg.to_string();
    if HEADER_LEN + msg.len() <= room {
        out.frame(status as u8, Bytes::from(msg));
    } else {
        out.header(status as u8, 0);
    }
}

/// A run of GETs in the batch begun at `mark`, with `later` items after
/// it, whose values do not all fit: each value goes in while it fits its
/// [`room`], and one that does not is answered `TooLarge`.
#[cold]
#[inline(never)]
fn gets_fitted(found: &[Option<EntryRef<'_>>], later: usize, out: &mut FrameWriter, mark: Mark) {
    for (i, e) in found.iter().enumerate() {
        let room = room(out, mark, later + found.len() - i - 1);
        match e {
            Some(e) => match e.value() {
                v if HEADER_LEN + v.len() <= room => value(e, v, out),
                v => refuse(out, Status::TooLarge, room, over_rest(v.len())),
            },
            None => out.header(Status::NotFound as u8, 0),
        }
    }
}

/// A GETDEL's answer: the value it removed, or `NotFound`. A value always
/// fits a response, since it came in a frame of at most `MAX_FRAME` bytes
/// with its key, so there is no `TooLarge` to give after the entry is gone.
#[inline]
fn taken(e: Option<EntryRef<'_>>, out: &mut FrameWriter) {
    match e {
        Some(e) => {
            let v = e.value();
            debug_assert!(v.len() <= MAX_RESPONSE);
            value(&e, v, out)
        }
        None => out.header(Status::NotFound as u8, 0),
    }
}

/// Room for the keys of a run in a batch: most runs are short, and are kept
/// on the stack.
struct Keys<'a> {
    few: [&'a [u8]; WRITE_RUN],
    many: Vec<&'a [u8]>,
}

impl<'a> Keys<'a> {
    const fn new() -> Self {
        Self {
            few: [&[]; WRITE_RUN],
            many: Vec::new(),
        }
    }

    /// Those of the run of `op` items that `first` starts, taken off
    /// `items`.
    #[inline]
    fn run(
        &mut self,
        op: u8,
        first: &'a [u8],
        items: &mut std::iter::Peekable<wire::Frames<'a>>,
    ) -> &[&'a [u8]] {
        self.few[0] = first;
        let mut n = 1;
        while let Some((_, k)) = items.next_if(|(o, _)| *o == op) {
            if n == WRITE_RUN {
                self.many.clear();
                self.many.reserve(WRITE_RUN + 1 + items.len());
                self.many.extend(self.few);
                self.many.push(k);
                self.many.extend(
                    std::iter::from_fn(|| items.next_if(|(o, _)| *o == op)).map(|(_, k)| k),
                );
                return &self.many;
            }
            self.few[n] = k;
            n += 1;
        }
        &self.few[..n]
    }
}

/// The answer of an op that says whether its key was cached.
#[inline(always)]
fn found_or_not(found: bool, out: &mut FrameWriter) {
    out.header(if found { Status::Ok } else { Status::NotFound } as u8, 0)
}

/// Refuse an entry that could never fit its shard, and count it (see
/// [`refuse`]).
#[cold]
fn too_large(e: TooLarge, effects: &Effects, out: &mut FrameWriter, room: usize) {
    effects
        .metrics
        .set_too_large
        .fetch_add(1, Ordering::Relaxed);
    refuse(out, Status::TooLarge, room, e);
}

/// A SET's answer: `Ok`, or `TooLarge` (counted) for an entry that could
/// never fit its shard, its message kept within `room` bytes (header included).
#[inline]
fn stored(
    r: std::result::Result<(), TooLarge>,
    effects: &Effects,
    out: &mut FrameWriter,
    room: usize,
) {
    match r {
        Ok(()) => out.header(Status::Ok as u8, 0),
        Err(e) => too_large(e, effects, out, room),
    }
}

/// How many entries ahead of the value being copied a batch fetches the end
/// of the next one ([`Entry::prefetch_rest`]).
const VALUES_AHEAD: usize = 4;

/// An `Ok` frame carrying `v`, the value of `e`: copied while shorter than
/// [`COPY_VALUE_BELOW`], referenced from the cache entry (and read in place
/// by `writev`) once it is not. Read once by the caller, which has looked at
/// its length: a counter's can be longer the next time.
#[inline]
fn value(e: &Entry, v: Value<'_>, out: &mut FrameWriter) {
    match v {
        Value::Bytes(v) if v.len() < COPY_VALUE_BELOW => out.frame_slice(Status::Ok as u8, v),
        Value::Bytes(v) => {
            out.header(Status::Ok as u8, v.len());
            value_bytes(e, v, out);
        }
        Value::Number(n) => out.frame_slice(Status::Ok as u8, &n),
    }
}

/// [`value`] without the frame's header: `v` are `e`'s bytes.
#[inline(always)]
pub(crate) fn value_bytes(e: &Entry, v: &[u8], out: &mut FrameWriter) {
    if v.len() < COPY_VALUE_BELOW {
        out.put_slice(v);
    } else {
        let owner = Entry::clone(e).into_raw();
        // SAFETY: the value lives in the entry, unchanged, as long as the
        // handle `owner` is; `release_entry` drops exactly that handle.
        unsafe { out.put_held(v as *const [u8], owner.cast(), release_entry) };
    }
}

/// Drop the entry handle a queued value held (see [`value`]).
///
/// # Safety
/// `p` must be an [`Entry::into_raw`] handle, released once.
unsafe fn release_entry(p: *const ()) {
    // SAFETY: the caller's contract.
    drop(unsafe { Entry::from_raw(p.cast()) });
}

/// The [`batch`] items that are not GET, SET or DEL: runs of GETDELs, and
/// the others one by one, up to [`LOOKAHEAD`] of them with their lookups
/// warmed together. Out of line, so that `batch`'s loop compiles as it did
/// before GETDEL, register for register.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn batch_other<'a>(
    op: u8,
    first: &'a [u8],
    items: &mut std::iter::Peekable<wire::Frames<'a>>,
    keys: &mut Keys<'a>,
    cache: &Cache,
    effects: &Effects,
    out: &mut FrameWriter,
    mark: Mark,
) {
    if op == Op::GetDel as u8 {
        let keys = keys.run(op, first, items);
        return getdel_batched(keys, items.len(), cache, effects, out, mark);
    }
    let mut some: [(u8, &[u8]); LOOKAHEAD] = [(op, first); LOOKAHEAD];
    let mut n = 1;
    while n < LOOKAHEAD
        && let Some(item) = items.next_if(|(o, _)| has(SINGLE_OPS, *o))
    {
        some[n] = item;
        n += 1;
    }
    // One pin for all: those the ops take themselves nest in it.
    let guard = epoch::pin();
    if n > 1 {
        let (mut m, mut reads, mut rewrites) = (0, 0, 0);
        for &(op, body) in &some[..n] {
            // The first may be an op that no batch takes, without a key.
            if let Some(k) = frame_key(op, body) {
                reads |= u32::from(has(READ_OPS, op)) << m;
                rewrites |= u32::from(has(REWRITE_OPS, op)) << m;
                keys.few[m] = k;
                m += 1;
            }
        }
        cache.prefetch(&keys.few[..m], reads, rewrites, &guard);
    }
    for (i, &(op, body)) in some[..n].iter().enumerate() {
        let room = room(out, mark, items.len() + n - i - 1);
        match Op::from_u8(op) {
            Some(Op::LeaseGet | Op::LeaseSet) => lease(op, body, cache, effects, out, &guard, room),
            Some(Op::Add) => add(body, cache, effects, out, room),
            Some(Op::Expire | Op::Persist | Op::Ttl) => ttl(op, body, cache, effects, out, room),
            Some(Op::Incr | Op::Decr) => incr(op, body, cache, out, room),
            _ => refuse(
                out,
                Status::UnknownOp,
                room,
                format_args!("op {op} is not allowed in a batch"),
            ),
        }
    }
}

/// Serve a BATCH body: every item answered as its op would be on its own,
/// in order, written as it is produced under a header patched at the end.
/// Runs of the same op go to the cache together (one epoch pin, prefetched
/// lookups), which is what makes a batch of GETs cheaper than the same GETs
/// pipelined. The reply stays within [`MAX_RESPONSE`]: a value that would
/// take it past is that item's `TooLarge` (see [`room`]), and a GETDEL
/// refused so keeps its key.
fn batch(body: &[u8], cache: &Cache, effects: &Effects, out: &mut FrameWriter) {
    let items = match wire::frames(body) {
        Ok(items) => items,
        Err(e) => return refuse(out, Status::BadRequest, ALONE, e),
    };
    let mark = out.begin(Status::Ok as u8);
    out.put_slice(&(items.len() as u32).to_le_bytes());
    // Scratch for the runs below. Collecting a run first gives the cache call
    // an exact length; an unknown-length iterator makes the cache's own
    // scratch grow from a size hint of 1.
    let mut keys = Keys::new();
    let mut entries: Vec<(&[u8], &[u8], Ttl)> = Vec::new();
    let mut items = items.peekable();
    while let Some((op, b)) = items.next() {
        match Op::from_u8(op) {
            Some(Op::Get) => {
                let keys = keys.run(op, b, &mut items);
                let later = items.len();
                let at = out.point();
                cache.get_many(keys.iter().copied(), |found| {
                    for e in found.iter().take(VALUES_AHEAD).flatten() {
                        e.prefetch_rest();
                    }
                    for (i, e) in found.iter().enumerate() {
                        if let Some(Some(e)) = found.get(i + VALUES_AHEAD) {
                            e.prefetch_rest();
                        }
                        match e {
                            Some(e) => value(e, e.value(), out),
                            None => out.header(Status::NotFound as u8, 0),
                        }
                    }
                    // Checked once for the run, which usually fits. One that
                    // does not is answered again item by item: GETs change
                    // nothing, so only the reply is redone.
                    if out.since(mark) + later * HEADER_LEN > MAX_RESPONSE {
                        out.rewind(at);
                        gets_fitted(found, later, out, mark);
                    }
                });
            }
            Some(Op::Set | Op::SetEx | Op::SetXf) => {
                // SETs, SETEXs and SETXFs form one run. A run ends at the first item
                // that does not parse; that one is refused on its own and
                // the next run starts after it.
                entries.clear();
                entries.reserve(items.len() + 1);
                let mut bad = None;
                let mut item = Some((op, b));
                while let Some((o, b)) = item {
                    match set_body(o, b) {
                        Ok(kv) => entries.push(kv),
                        Err(e) => {
                            bad = Some(e);
                            break;
                        }
                    }
                    item = items.next_if(|(o, _)| wire::is_set(*o));
                }
                match cache.set_many(entries.iter().copied()) {
                    Ok(()) => {
                        for _ in &entries {
                            out.header(Status::Ok as u8, 0);
                        }
                    }
                    // Something does not fit: store what does, one by one,
                    // so each item answers for itself.
                    Err(_) => {
                        let mut later = items.len() + usize::from(bad.is_some()) + entries.len();
                        for &(k, v, ttl) in &entries {
                            later -= 1;
                            let room = room(out, mark, later);
                            stored(cache.set_ex(k, v, ttl), effects, out, room);
                        }
                    }
                }
                effects.all_changed(cache, entries.iter().map(|(k, ..)| *k));
                if let Some(e) = bad {
                    let room = room(out, mark, items.len());
                    refuse(out, Status::BadRequest, room, e);
                }
            }
            Some(Op::Del) => {
                let keys = keys.run(op, b, &mut items);
                cache.del_many(keys.iter().copied(), |found| found_or_not(found, out));
                effects.all_changed(cache, keys.iter().copied());
            }
            _ => batch_other(op, b, &mut items, &mut keys, cache, effects, out, mark),
        }
    }
    let total = out.since(mark);
    // Never: every item's answer is kept within its `room`. Were it to
    // happen, a frame over the limit is worse than a lost reply.
    debug_assert!(total <= MAX_RESPONSE, "batch reply of {total} bytes");
    if total > MAX_RESPONSE {
        out.rewind(mark);
        return refuse(out, Status::TooLarge, ALONE, over_limit(total));
    }
    out.end(mark);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(cache: &Cache, op: u8, body: Bytes) -> (Status, Bytes) {
        let mut out = FrameWriter::new();
        dispatch(
            op,
            &body,
            cache,
            &Effects::default(),
            &mut out,
            &oxicache_core::epoch::pin(),
        );
        let (status, body) = out.take_frame();
        (Status::from_u8(status).unwrap(), body)
    }

    /// The answers to a batch's items.
    fn run_batch(cache: &Cache, b: wire::BatchEncoder) -> Vec<(Status, Bytes)> {
        let (st, body) = call(cache, Op::Batch as u8, b.finish());
        assert_eq!(st, Status::Ok);
        assert!(body.len() <= MAX_RESPONSE);
        let replies = wire::decode_replies(body).unwrap().into_iter();
        replies
            .map(|(s, body)| (Status::from_u8(s).unwrap(), body))
            .collect()
    }

    fn statuses(replies: &[(Status, Bytes)]) -> Vec<Status> {
        replies.iter().map(|(s, _)| *s).collect()
    }

    #[test]
    fn dispatch_roundtrip() {
        let cache = Cache::for_tests(1 << 20, 2);
        let big = vec![9u8; COPY_VALUE_BELOW * 2];
        let set = |k: &[u8], v: &[u8]| call(&cache, Op::Set as u8, wire::encode_set(k, v));
        let get = |k: &'static [u8]| call(&cache, Op::Get as u8, Bytes::from_static(k));
        let del = |k: &'static [u8]| call(&cache, Op::Del as u8, Bytes::from_static(k));
        assert_eq!(set(b"k", b"v"), (Status::Ok, Bytes::new()));
        assert_eq!(set(b"big", &big), (Status::Ok, Bytes::new()));
        assert_eq!(get(b"k"), (Status::Ok, Bytes::from_static(b"v")));
        assert_eq!(get(b"x"), (Status::NotFound, Bytes::new()));
        assert_eq!(get(b"big"), (Status::Ok, Bytes::from(big.clone())));
        assert_eq!(del(b"k"), (Status::Ok, Bytes::new()));
        assert_eq!(del(b"k"), (Status::NotFound, Bytes::new()));
        assert_eq!(get(b"k").0, Status::NotFound);
        let getdel = |k: &'static [u8]| call(&cache, Op::GetDel as u8, Bytes::from_static(k));
        assert_eq!(set(b"k", b"w"), (Status::Ok, Bytes::new()));
        assert_eq!(getdel(b"k"), (Status::Ok, Bytes::from_static(b"w")));
        assert_eq!(getdel(b"k"), (Status::NotFound, Bytes::new()));
        assert_eq!(get(b"k").0, Status::NotFound);
        assert_eq!(getdel(b"big"), (Status::Ok, Bytes::from(big.clone())));
        assert_eq!(get(b"big").0, Status::NotFound);
        // An empty key is a key.
        assert_eq!(set(b"", b""), (Status::Ok, Bytes::new()));
        assert_eq!(get(b""), (Status::Ok, Bytes::new()));
    }

    #[test]
    fn add_over_dispatch_and_in_a_batch() {
        let cache = Cache::for_tests(1 << 20, 1);
        let add = |k: &[u8], v: &[u8], ttl| {
            call(&cache, Op::Add as u8, wire::encode_set_xf(k, v, ttl, 0))
        };
        let get = |k: &'static [u8]| call(&cache, Op::Get as u8, Bytes::from_static(k));
        assert_eq!(add(b"k", b"1", 0), (Status::Ok, Bytes::new()));
        assert_eq!(add(b"k", b"2", 0), (Status::Exists, Bytes::new()));
        assert_eq!(get(b"k"), (Status::Ok, Bytes::from_static(b"1")));
        assert_eq!(add(b"t", b"1", 100), (Status::Ok, Bytes::new()));
        cache.advance(100);
        assert_eq!(add(b"t", b"2", 0), (Status::Ok, Bytes::new()), "expired");
        assert_eq!(get(b"t"), (Status::Ok, Bytes::from_static(b"2")));
        assert_eq!(add(b"big", &vec![0; 2 << 20], 0).0, Status::TooLarge);
        assert_eq!(
            call(&cache, Op::Add as u8, Bytes::from_static(b"k")).0,
            Status::BadRequest
        );

        // In a batch: each ADD sees the items before it.
        let mut b = wire::BatchEncoder::new();
        b.push(Op::Add as u8, &wire::encode_set_xf(b"a", b"x", 0, 0));
        b.push(Op::Add as u8, &wire::encode_set_xf(b"a", b"y", 0, 0));
        b.del(b"a");
        b.push(Op::Add as u8, &wire::encode_set_xf(b"a", b"z", 0, 0));
        b.get(b"a");
        b.push(Op::Add as u8, b"bad");
        let r = run_batch(&cache, b);
        assert_eq!(
            statuses(&r),
            [
                Status::Ok,
                Status::Exists,
                Status::Ok,
                Status::Ok,
                Status::Ok,
                Status::BadRequest,
            ]
        );
        assert_eq!(&r[4].1[..], b"z");
    }

    #[test]
    fn take_over_dispatch() {
        // The two crates' limits are one.
        assert_eq!(wire::MAX_BUCKETS, oxicache_core::MAX_BUCKETS);
        let cache = Cache::for_tests(1 << 20, 4);
        let bucket = |key, capacity| wire::Bucket {
            key,
            capacity,
            refill_us: 60_000_000,
        };
        let take = |buckets: &[wire::Bucket<'_>]| {
            let body = wire::encode_take(buckets.iter().copied());
            let (st, body) = call(&cache, Op::Take as u8, body);
            assert_eq!(st, Status::Ok);
            wire::take_reply(&body, buckets.len()).unwrap()
        };
        let both = [bucket(b"user", 5), bucket(b"ip", 1)];
        let r = take(&both);
        assert_eq!((r.retry_us, &r.remaining[..]), (0, &[4, 0][..]));
        let r = take(&both);
        assert!((59_000_000..=60_000_000).contains(&r.retry_us), "{r:?}");
        assert_eq!((r.refused_by, &r.remaining[..]), (1, &[4, 0][..]));

        cache.set(b"v", b"value").unwrap();
        for body in [
            Bytes::from_static(b"junk"),
            wire::encode_take([]),
            wire::encode_take([bucket(b"a", 0)]),
            wire::encode_take([bucket(b"a", 1), bucket(b"a", 1)]),
            wire::encode_take([bucket(b"a", 1), bucket(b"v", 1)]),
        ] {
            let (st, message) = call(&cache, Op::Take as u8, body);
            assert_eq!(st, Status::BadRequest);
            assert!(!message.is_empty());
        }
        let long = vec![0; 2 << 20];
        let body = wire::encode_take([bucket(b"a", 1), bucket(&long, 1)]);
        assert_eq!(call(&cache, Op::Take as u8, body).0, Status::TooLarge);
        assert!(cache.get(b"a").is_none(), "nothing was taken");

        // Not an op a batch carries.
        let mut b = wire::BatchEncoder::new();
        b.push(Op::Take as u8, &wire::encode_take([bucket(b"a", 1)]));
        b.get(b"v");
        let r = run_batch(&cache, b);
        assert_eq!(r[0].0, Status::UnknownOp);
        assert_eq!(&r[1].1[..], b"value");
        assert!(cache.get(b"a").is_none());
    }

    #[test]
    fn incr_over_dispatch_and_in_a_batch() {
        let cache = Cache::for_tests(1 << 20, 1);
        let incr = |k: &[u8], delta| call(&cache, Op::Incr as u8, wire::encode_incr(k, delta, 0));
        let sum = |(st, body): (Status, Bytes)| {
            assert_eq!(st, Status::Ok);
            wire::incr_value(&body).unwrap()
        };
        assert_eq!(sum(incr(b"n", 5)), 5);
        assert_eq!(sum(incr(b"n", -7)), -2);
        let decr = call(&cache, Op::Decr as u8, wire::encode_incr(b"n", 3, 0));
        assert_eq!(sum(decr), -5);
        cache.set(b"s", b"\xa15").unwrap();
        for (k, delta) in [(b"s", 1), (b"n", i64::MIN)] {
            let (st, message) = incr(k, delta);
            assert_eq!(st, Status::BadRequest);
            assert!(!message.is_empty());
        }
        let bad = call(&cache, Op::Incr as u8, Bytes::from_static(b"bad"));
        assert_eq!(bad.0, Status::BadRequest);
        assert_eq!(incr(&vec![0; 2 << 20], 1).0, Status::TooLarge);

        // In a batch: each sees the items before it, and one refused leaves
        // the others be.
        let mut b = wire::BatchEncoder::new();
        b.set(b"a", &[41]);
        b.incr(b"a", 1, 0);
        b.incr(b"s", 1, 0);
        b.decr(b"a", 2, 0);
        b.get(b"a");
        let r = run_batch(&cache, b);
        assert_eq!(wire::incr_value(&r[1].1), Ok(42));
        assert_eq!(r[2].0, Status::BadRequest);
        assert_eq!(wire::incr_value(&r[3].1), Ok(40));
        assert_eq!(&r[4].1[..], [40]);

        // Without room to answer, nothing is added.
        let mut out = FrameWriter::new();
        let body = wire::encode_incr(b"a", 1, 0);
        super::incr(Op::Incr as u8, &body, &cache, &mut out, U64_ANSWER - 1);
        assert_eq!(cache.get(b"a").unwrap().value(), [40]);
    }

    #[test]
    fn ttl_ops_over_dispatch_and_in_a_batch() {
        let cache = Cache::for_tests(1 << 20, 1);
        let expire = |k: &[u8], ms| call(&cache, Op::Expire as u8, wire::encode_expire(k, ms));
        let persist = |k: &'static [u8]| call(&cache, Op::Persist as u8, Bytes::from_static(k));
        let ttl = |k: &'static [u8]| {
            let (st, body) = call(&cache, Op::Ttl as u8, Bytes::from_static(k));
            (st, (st == Status::Ok).then(|| wire::ttl_ms(&body).unwrap()))
        };
        let get = |k: &'static [u8]| call(&cache, Op::Get as u8, Bytes::from_static(k));
        assert_eq!(expire(b"k", 100), (Status::NotFound, Bytes::new()));
        assert_eq!(persist(b"k"), (Status::NotFound, Bytes::new()));
        assert_eq!(ttl(b"k"), (Status::NotFound, None));
        cache.set(b"k", b"v").unwrap();
        assert_eq!(ttl(b"k"), (Status::Ok, Some(0)), "0 is no expiry");
        // What is left of a minute given after `start`: the clock runs, and
        // moves a tick (10 ms at most) at a time.
        let near = |ms: u64, start: Instant| {
            let gone = start.elapsed().as_millis() as u64 + 10;
            assert!((60_000 - gone..=60_000).contains(&ms), "{ms}");
        };
        let start = Instant::now();
        assert_eq!(expire(b"k", 60_000), (Status::Ok, Bytes::new()));
        let (st, left) = ttl(b"k");
        assert_eq!(st, Status::Ok);
        near(left.unwrap(), start);
        assert_eq!(persist(b"k"), (Status::Ok, Bytes::new()));
        assert_eq!(ttl(b"k"), (Status::Ok, Some(0)));
        assert_eq!(expire(b"k", 100), (Status::Ok, Bytes::new()));
        cache.advance(100);
        assert_eq!(get(b"k").0, Status::NotFound);
        assert_eq!(expire(b"k", 100).0, Status::NotFound);
        assert_eq!(
            call(&cache, Op::Expire as u8, Bytes::from_static(b"k")).0,
            Status::BadRequest
        );

        // In a batch: each sees the items before it.
        let mut b = wire::BatchEncoder::new();
        b.set(b"a", b"x");
        b.expire(b"a", 60_000);
        b.ttl(b"a");
        b.persist(b"a");
        b.ttl(b"a");
        b.expire(b"gone", 5_000);
        b.ttl(b"gone");
        b.push(Op::Expire as u8, b"bad");
        let start = Instant::now();
        let r = run_batch(&cache, b);
        let (ok, miss) = (Status::Ok, Status::NotFound);
        let want = [ok, ok, ok, ok, ok, miss, miss, Status::BadRequest];
        assert_eq!(statuses(&r), want);
        near(wire::ttl_ms(&r[2].1).unwrap(), start);
        assert_eq!(wire::ttl_ms(&r[4].1), Ok(0));
    }

    /// One nested frame per item, in order, each answered as the op would
    /// be on its own; a later item sees an earlier one's write.
    #[test]
    fn leases_over_dispatch_and_in_a_batch() {
        let cache = Cache::for_tests(1 << 20, 1);
        let lget = |k: &[u8]| {
            call(
                &cache,
                Op::LeaseGet as u8,
                wire::encode_lease_get(k, 10_000),
            )
        };
        let lset = |k: &[u8], v: &[u8], t: u64| {
            call(
                &cache,
                Op::LeaseSet as u8,
                wire::encode_lease_set(k, v, t, 0, 0),
            )
        };
        let start = Instant::now();
        let (st, body) = lget(b"k");
        assert_eq!(st, Status::Lease);
        let token = wire::lease_token(&body).unwrap();
        let (st, body) = lget(b"k");
        assert_eq!(st, Status::Retry);
        // How long the lease has been out, at least 1 ms, on a clock that
        // moves a tick (10 ms at most) at a time.
        let wait = u128::from(wire::retry_ms(&body).unwrap());
        assert!(
            (1..=start.elapsed().as_millis() + 10).contains(&wait),
            "{wait}"
        );
        assert_eq!(
            lset(b"k", b"v", token ^ 1),
            (Status::NotFound, Bytes::new())
        );
        assert_eq!(lset(b"k", b"v", token), (Status::Ok, Bytes::new()));
        assert_eq!(lget(b"k"), (Status::Ok, Bytes::from_static(b"v")));
        assert_eq!(lset(b"k", b"w", token), (Status::NotFound, Bytes::new()));
        // A DEL between the lease and the refill turns the refill away.
        let token = wire::lease_token(&lget(b"j").1).unwrap();
        call(&cache, Op::Del as u8, Bytes::from_static(b"j"));
        assert_eq!(lset(b"j", b"stale", token).0, Status::NotFound);
        assert_eq!(
            call(&cache, Op::Get as u8, Bytes::from_static(b"j")).0,
            Status::NotFound
        );
        assert_eq!(
            call(&cache, Op::LeaseGet as u8, Bytes::from_static(b"k")).0,
            Status::BadRequest
        );
        assert_eq!(
            call(&cache, Op::LeaseSet as u8, Bytes::from_static(b"k")).0,
            Status::BadRequest
        );

        // In a batch: the items answer as they would alone, in order.
        let mut b = wire::BatchEncoder::new();
        b.push(Op::LeaseGet as u8, &wire::encode_lease_get(b"b", 1_000));
        b.push(Op::LeaseGet as u8, &wire::encode_lease_get(b"b", 1_000));
        b.push(Op::LeaseGet as u8, &wire::encode_lease_get(b"k", 1_000));
        b.get(b"b");
        let r = run_batch(&cache, b);
        assert_eq!(r[0].0, Status::Lease);
        assert_eq!(r[1].0, Status::Retry);
        assert_eq!(r[2], (Status::Ok, Bytes::from_static(b"v")));
        assert_eq!(r[3], (Status::NotFound, Bytes::new()));
        let token = wire::lease_token(&r[0].1).unwrap();
        let mut b = wire::BatchEncoder::new();
        b.push(
            Op::LeaseSet as u8,
            &wire::encode_lease_set(b"b", b"1", token, 0, 0),
        );
        b.push(
            Op::LeaseSet as u8,
            &wire::encode_lease_set(b"b", b"2", token, 0, 0),
        );
        b.get(b"b");
        let r = run_batch(&cache, b);
        assert_eq!(r[0], (Status::Ok, Bytes::new()));
        assert_eq!(r[1], (Status::NotFound, Bytes::new()));
        assert_eq!(r[2], (Status::Ok, Bytes::from_static(b"1")));
    }

    /// Which operations tell other servers of their keys, by [`Op`].
    #[test]
    fn what_is_logged() {
        let cache = Cache::for_tests(64 << 20, 2);
        let log = Arc::new(Log::for_tests(true));
        let effects = Effects {
            log: Some(log.clone()),
            ..Effects::default()
        };
        let huge = vec![0; 60 << 20];
        let _ = cache.set(b"there", b"v");
        let lease = |key: &[u8]| {
            let r = call(
                &cache,
                Op::LeaseGet as u8,
                wire::encode_lease_get(key, 60_000),
            );
            assert_eq!(r.0, Status::Lease);
            wire::lease_token(&r.1).unwrap()
        };
        // What it is, the op, the keys updated and the keys filled.
        type Case<'a> = (Op, Bytes, &'a [&'a str], &'a [&'a str]);
        let k = |k: &'static str| Bytes::from_static(k.as_bytes());
        let cases: Vec<Case<'_>> = vec![
            (Op::Get, k("there"), &[], &[]),
            (Op::Set, wire::encode_set(b"a", b"1"), &["a"], &[]),
            (
                Op::SetEx,
                wire::encode_set_ex(b"b", b"1", 60_000),
                &["b"],
                &[],
            ),
            (
                Op::SetXf,
                wire::encode_set_xf(b"c", b"1", 60_000, 9),
                &["c"],
                &[],
            ),
            // Refused, but what was there is wrong.
            (Op::Set, wire::encode_set(b"a", &huge), &["a"], &[]),
            (Op::Del, k("b"), &["b"], &[]),
            (Op::Del, k("nothing"), &["nothing"], &[]),
            (Op::GetDel, k("c"), &["c"], &[]),
            (Op::GetDel, k("nothing"), &["nothing"], &[]),
            (
                Op::Add,
                wire::encode_set_xf(b"d", b"1", 60_000, 0),
                &[],
                &["d"],
            ),
            // It is there.
            (
                Op::Add,
                wire::encode_set_xf(b"d", b"1", 60_000, 0),
                &[],
                &[],
            ),
            (Op::Expire, wire::encode_expire(b"d", 90_000), &[], &[]),
            (Op::Expire, wire::encode_expire(b"d", 9_000), &["d"], &[]),
            (
                Op::Expire,
                wire::encode_expire(b"nothing", 9_000),
                &["nothing"],
                &[],
            ),
            (Op::Persist, k("d"), &[], &[]),
            (Op::Expire, wire::encode_expire(b"d", 90_000), &["d"], &[]),
            (Op::Expire, wire::encode_expire(b"d", 0), &[], &[]),
            (Op::Ttl, k("d"), &[], &[]),
            (Op::Incr, wire::encode_incr(b"n", 1, 0), &[], &[]),
            (
                Op::LeaseSet,
                wire::encode_lease_set(b"l", b"1", lease(b"l"), 0, 0),
                &[],
                &["l"],
            ),
            // Its lease is over.
            (
                Op::LeaseSet,
                wire::encode_lease_set(b"l", b"1", 1, 0, 0),
                &[],
                &[],
            ),
            // What was read is right elsewhere, though it does not fit here.
            (
                Op::LeaseSet,
                wire::encode_lease_set(b"m", &huge, lease(b"m"), 0, 0),
                &[],
                &[],
            ),
        ];
        let hashes = |keys: &[&str]| {
            let mut h: Vec<u64> = keys.iter().map(|k| cache.hash(k.as_bytes())).collect();
            h.sort_unstable();
            h.dedup();
            h
        };
        let guard = epoch::pin();
        let mut out = FrameWriter::new();
        for (op, body, updated, filled) in &cases {
            dispatch(*op as u8, body, &cache, &effects, &mut out, &guard);
            let logged = [hashes(updated), hashes(filled)];
            assert_eq!(log.logged(), logged, "{op:?} {updated:?} {filled:?}");
        }

        // The same in batches: of a mix, and of several of a kind.
        let mut mix = wire::BatchEncoder::new();
        mix.push(Op::Set as u8, &wire::encode_set(b"a", b"1"));
        mix.push(Op::GetDel as u8, b"b");
        mix.push(Op::Add as u8, &wire::encode_set_xf(b"new", b"1", 0, 0));
        mix.push(Op::Expire as u8, &wire::encode_expire(b"x", 5));
        mix.push(Op::Persist as u8, b"a");
        let ops = [Op::Set, Op::Del, Op::GetDel];
        let mut runs = ops.map(|_| wire::BatchEncoder::new());
        for (op, run) in ops.iter().zip(&mut runs) {
            for i in 0..100u8 {
                match op {
                    Op::Set => run.push(*op as u8, &wire::encode_set(&[b'r', i], b"1")),
                    op => run.push(*op as u8, &[b'r', i]),
                }
            }
        }
        let batch = |b: wire::BatchEncoder| {
            let mut out = FrameWriter::new();
            let body = b.finish();
            dispatch(Op::Batch as u8, &body, &cache, &effects, &mut out, &guard);
            log.logged()
        };
        assert_eq!(batch(mix), [hashes(&["a", "b", "x"]), hashes(&["new"])]);
        let mut all: Vec<u64> = (0..100).map(|i| cache.hash(&[b'r', i])).collect();
        all.sort_unstable();
        for run in runs {
            assert_eq!(batch(run), [all.clone(), vec![]]);
        }
        // One that is left in the cache, as its answer has no room, was not updated.
        let roomy = Cache::for_tests(256 << 20, 1);
        let mut kept = wire::BatchEncoder::new();
        for key in ["big1", "big2", "big3"] {
            let half = vec![0; MAX_RESPONSE / 2 - 100];
            roomy.set(key.as_bytes(), &half).unwrap();
            kept.push(Op::GetDel as u8, key.as_bytes());
        }
        let kept = kept.finish();
        dispatch(Op::Batch as u8, &kept, &roomy, &effects, &mut out, &guard);
        let mut taken = [roomy.hash(b"big1"), roomy.hash(b"big2")];
        taken.sort_unstable();
        assert_eq!(log.logged()[0], taken);
        assert!(roomy.get(b"big3").is_some());

        // And as frames that came together, as many as are served at once.
        let mut all: Vec<u64> = (0..WRITE_RUN as u8)
            .map(|i| cache.hash(&[b'r', i]))
            .collect();
        all.sort_unstable();
        for op in ops {
            let mut rest = Vec::new();
            let body = |i: u8| match op {
                Op::Set => wire::encode_set(&[b'r', i], b"1"),
                _ => Bytes::copy_from_slice(&[b'r', i]),
            };
            (1..WRITE_RUN as u8).for_each(|i| frame(&mut rest, op as u8, &body(i)));
            let mut out = FrameWriter::new();
            let first = body(0);
            let used = writes(
                op as u8, &first, &rest, MAX_FRAME, &cache, &effects, &mut out,
            );
            assert_eq!(used, Some(rest.len()), "{op:?}");
            assert_eq!(log.logged(), [all.clone(), vec![]], "{op:?}");
        }

        // With everybody there, fills are nobody's business.
        let effects = Effects {
            log: Some(Arc::new(Log::for_tests(false))),
            ..Effects::default()
        };
        let add = wire::encode_set_xf(b"newer", b"1", 0, 0);
        dispatch(Op::Add as u8, &add, &cache, &effects, &mut out, &guard);
        assert!(effects.log.unwrap().logged().iter().all(Vec::is_empty));
    }

    /// A value received straight into the cache is an update as others are.
    #[tokio::test]
    async fn a_large_value_is_logged() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 2));
        let log = Arc::new(Log::for_tests(true));
        let s = serve(&cache, opts().log(Some(log.clone())));
        let mut c = connect(&s).await;
        auth(&mut c).await;
        send(&mut c, Op::Set, &wire::encode_set(b"k", &vec![1; 4 << 20])).await;
        assert_eq!(reply(&mut c).await.0, Status::Ok);
        // Refused while it is received.
        send(&mut c, Op::Set, &wire::encode_set(b"l", &vec![1; 50 << 20])).await;
        assert_eq!(reply(&mut c).await.0, Status::TooLarge);
        let mut hashes = vec![cache.hash(b"k"), cache.hash(b"l")];
        hashes.sort_unstable();
        assert_eq!(log.logged(), [hashes, vec![]]);
        shut_down(s).join().unwrap();
    }

    #[test]
    fn batch_answers_every_item_in_order() {
        let cache = Cache::for_tests(1 << 20, 1);
        let big = vec![9u8; COPY_VALUE_BELOW * 2];
        let mut b = wire::BatchEncoder::new();
        b.get(b"k");
        b.set(b"k", b"v");
        b.set(b"big", &big);
        b.get(b"k");
        b.get(b"big");
        b.del(b"k");
        b.del(b"k");
        b.get(b"k");
        b.getdel(b"big");
        b.getdel(b"big");
        b.get(b"big");
        let replies = run_batch(&cache, b);
        let expect: [(Status, &[u8]); 11] = [
            (Status::NotFound, b""),
            (Status::Ok, b""),
            (Status::Ok, b""),
            (Status::Ok, b"v"),
            (Status::Ok, &big),
            (Status::Ok, b""),
            (Status::NotFound, b""),
            (Status::NotFound, b""),
            (Status::Ok, &big),
            (Status::NotFound, b""),
            (Status::NotFound, b""),
        ];
        assert_eq!(replies.len(), expect.len());
        for (i, ((st, body), (est, eb))) in replies.iter().zip(expect).enumerate() {
            assert_eq!((*st, &body[..]), (est, eb), "item {i}");
        }
        assert!(run_batch(&cache, wire::BatchEncoder::new()).is_empty());
    }

    /// Items that are served one by one, in runs longer than are warmed
    /// together and with some that are refused among them, answer as the
    /// same ops do on their own.
    #[test]
    fn a_long_mixed_batch_answers_as_its_ops_do_alone() {
        let (alone, batched) = (Cache::for_tests(1 << 20, 4), Cache::for_tests(1 << 20, 4));
        let mut items = Vec::new();
        for i in 0..3 * LOOKAHEAD as i64 {
            let k = format!("k{}", i % 7);
            let k = k.as_bytes();
            items.extend([
                (Op::Incr, wire::encode_incr(k, i, 0)),
                (Op::Decr, wire::encode_incr(k, 2, 60_000)),
                (Op::Ttl, Bytes::copy_from_slice(k)),
                (Op::Expire, wire::encode_expire(k, 0)),
                (Op::Expire, wire::encode_expire(b"none", 5)),
                (Op::Add, wire::encode_set_xf(k, b"v", 0, 0)),
                (Op::Persist, Bytes::copy_from_slice(k)),
            ]);
            match i % 9 {
                // Too short to have a key.
                3 => items.push((Op::Incr, Bytes::from_static(b"short"))),
                5 => items.push((Op::Ping, Bytes::new())),
                7 => items.push((Op::Del, Bytes::copy_from_slice(k))),
                8 => items.push((Op::LeaseGet, wire::encode_lease_get(k, 1_000))),
                _ => {}
            }
        }
        let mut body = (items.len() as u32).to_le_bytes().to_vec();
        for (op, b) in &items {
            body.extend(wire::encode_header(*op as u8, b.len()));
            body.extend(&b[..]);
        }
        let (status, replies) = call(&batched, Op::Batch as u8, body.into());
        assert_eq!(status, Status::Ok);
        let replies = wire::decode_replies(replies).unwrap();
        assert_eq!(replies.len(), items.len());
        for (i, ((op, b), (status, reply))) in items.into_iter().zip(replies).enumerate() {
            if op == Op::Ping {
                assert_eq!(status, Status::UnknownOp as u8, "item {i}");
                continue;
            }
            let (want, answer) = call(&alone, op as u8, b);
            assert_eq!(status, want as u8, "item {i}, {op:?}");
            // A lease's token is drawn at random.
            if want != Status::Lease {
                assert_eq!(reply, answer, "item {i}, {op:?}");
            }
        }
    }

    /// A refused item does not take its neighbours down with it: the SET
    /// that fits is stored, the one that does not answers TooLarge, a
    /// malformed item is BadRequest, an op that is not GET/SET/DEL is
    /// UnknownOp.
    #[test]
    fn batch_items_fail_individually() {
        let cache = Cache::for_tests(1 << 20, 1);
        let big = vec![0u8; 1 << 20];
        cache.set(b"big", b"old").unwrap();
        let mut b = wire::BatchEncoder::new();
        for (op, body) in [
            (Op::Set as u8, wire::encode_set(b"small", b"v")),
            (Op::Set as u8, wire::encode_set(b"big", &big)),
            (Op::Set as u8, wire::encode_set(b"after", b"w")),
            (Op::Set as u8, Bytes::from_static(&[9, 0, 0, 0, 1])),
            (Op::Ping as u8, Bytes::new()),
        ] {
            b.push(op, &body);
        }
        let replies = run_batch(&cache, b);
        assert_eq!(
            statuses(&replies),
            [
                Status::Ok,
                Status::TooLarge,
                Status::Ok,
                Status::BadRequest,
                Status::UnknownOp
            ]
        );
        assert!(
            std::str::from_utf8(&replies[4].1)
                .unwrap()
                .contains("not allowed in a batch")
        );
        assert!(cache.get(b"small").is_some());
        assert!(cache.get(b"big").is_none(), "nor what it was to replace");
        assert!(cache.get(b"after").is_some());
    }

    #[test]
    fn set_ex_expires() {
        let cache = Cache::for_tests(1 << 20, 2);
        let set_ex =
            |k: &[u8], v: &[u8], ttl| call(&cache, Op::SetEx as u8, wire::encode_set_ex(k, v, ttl));
        let get = |k: &'static [u8]| call(&cache, Op::Get as u8, Bytes::from_static(k));
        assert_eq!(set_ex(b"t", b"v", 1_000), (Status::Ok, Bytes::new()));
        assert_eq!(set_ex(b"n", b"v", 0), (Status::Ok, Bytes::new()));
        assert_eq!(get(b"t"), (Status::Ok, Bytes::from_static(b"v")));
        cache.advance(1_500);
        assert_eq!(get(b"t"), (Status::NotFound, Bytes::new()));
        assert_eq!(
            get(b"n"),
            (Status::Ok, Bytes::from_static(b"v")),
            "0 is no TTL"
        );
        assert_eq!(
            call(&cache, Op::Del as u8, Bytes::from_static(b"t")).0,
            Status::NotFound
        );
        assert_eq!(
            call(&cache, Op::SetEx as u8, Bytes::from_static(&[1, 0, 0])).0,
            Status::BadRequest
        );
        assert_eq!(set_ex(b"big", &vec![0; 2 << 20], 1_000).0, Status::TooLarge);
    }

    /// SETXF stores a TTL and an early refresh window: far from the
    /// deadline every GET hits, near it some miss and the entry stays,
    /// past it all miss. A window of 0 is SETEX; a malformed body is
    /// refused.
    #[test]
    fn set_xf_refreshes_early() {
        let cache = Cache::for_tests(1 << 20, 2);
        let set_xf = |k: &[u8], v: &[u8], ttl, early| {
            call(
                &cache,
                Op::SetXf as u8,
                wire::encode_set_xf(k, v, ttl, early),
            )
        };
        let get = |k: &'static [u8]| call(&cache, Op::Get as u8, Bytes::from_static(k)).0;
        assert_eq!(
            set_xf(b"e", b"v", 60_000, 1_000),
            (Status::Ok, Bytes::new())
        );
        assert_eq!(set_xf(b"t", b"v", 60_000, 0), (Status::Ok, Bytes::new()));
        assert_eq!(set_xf(b"n", b"v", 0, 1_000), (Status::Ok, Bytes::new()));
        assert!(cache.get(b"e").unwrap().early() > 0);
        assert_eq!(cache.get(b"t").unwrap().early(), 0, "no window is SETEX");
        assert_eq!(cache.get(b"n").unwrap().deadline(), 0, "0 is no TTL");
        assert!((0..500).all(|_| get(b"e") == Status::Ok));
        cache.advance(59_700);
        let missed = (0..1_000).filter(|_| get(b"e") == Status::NotFound).count();
        assert!((500..1_000).contains(&missed), "{missed} early misses");
        assert!((0..500).all(|_| get(b"t") == Status::Ok));
        assert_eq!(cache.len(), 3, "an early miss keeps the entry");
        cache.advance(1_000);
        assert_eq!(get(b"e"), Status::NotFound);
        assert_eq!(get(b"n"), Status::Ok);
        assert_eq!(
            call(&cache, Op::SetXf as u8, wire::encode_set_ex(b"k", b"v", 1)).0,
            Status::BadRequest
        );
        assert_eq!(
            set_xf(b"big", &vec![0; 2 << 20], 1_000, 1).0,
            Status::TooLarge
        );
        // In a batch, in one run with a SET.
        let mut b = wire::BatchEncoder::new();
        b.push(
            Op::SetXf as u8,
            &wire::encode_set_xf(b"bx", b"v", 60_000, 1_000),
        );
        b.push(Op::Set as u8, &wire::encode_set(b"bs", b"v"));
        assert_eq!(statuses(&run_batch(&cache, b)), [Status::Ok; 2]);
        assert!(cache.get(b"bx").unwrap().early() > 0);
        assert!(cache.get(b"bs").is_some());
    }

    /// SET and SETEX items form one run, each with its own TTL, and a
    /// malformed SETEX is refused on its own like a malformed SET.
    #[test]
    fn batch_mixes_set_and_set_ex() {
        let cache = Cache::for_tests(1 << 20, 1);
        let mut b = wire::BatchEncoder::new();
        for (op, body) in [
            (Op::Set as u8, wire::encode_set(b"plain", b"1")),
            (Op::SetEx as u8, wire::encode_set_ex(b"short", b"2", 1_000)),
            (Op::SetEx as u8, wire::encode_set_ex(b"long", b"3", 60_000)),
            (Op::SetEx as u8, Bytes::from_static(&[0; 9])),
            (Op::Set as u8, wire::encode_set(b"after", b"4")),
            (Op::Get as u8, Bytes::from_static(b"short")),
        ] {
            b.push(op, &body);
        }
        assert_eq!(
            statuses(&run_batch(&cache, b)),
            [
                Status::Ok,
                Status::Ok,
                Status::Ok,
                Status::BadRequest,
                Status::Ok,
                Status::Ok
            ]
        );
        cache.advance(2_000);
        let mut b = wire::BatchEncoder::new();
        for k in [&b"plain"[..], b"short", b"long", b"after"] {
            b.get(k);
        }
        let (ok, miss) = (Status::Ok, Status::NotFound);
        assert_eq!(statuses(&run_batch(&cache, b)), [ok, miss, ok, ok]);
    }

    #[test]
    fn dispatch_ping_is_ok_and_ignores_its_body() {
        let cache = Cache::for_tests(1 << 20, 1);
        assert_eq!(
            call(&cache, Op::Ping as u8, Bytes::new()),
            (Status::Ok, Bytes::new())
        );
        assert_eq!(
            call(&cache, Op::Ping as u8, Bytes::from_static(b"anything")),
            (Status::Ok, Bytes::new())
        );
    }

    #[test]
    fn dispatch_errors() {
        let cache = Cache::for_tests(1 << 20, 1);
        assert_eq!(call(&cache, 42, Bytes::new()).0, Status::UnknownOp);
        // A SET whose key length runs past the body.
        assert_eq!(
            call(&cache, Op::Set as u8, Bytes::from_static(&[9, 0, 0, 0, 1])).0,
            Status::BadRequest
        );
        // A batch envelope that ends mid-item is refused whole.
        assert_eq!(
            call(
                &cache,
                Op::Batch as u8,
                Bytes::from_static(&[1, 0, 0, 0, 1, 0])
            )
            .0,
            Status::BadRequest
        );
        // A count beyond the item limit is rejected before any work is done.
        let mut huge = Vec::new();
        huge.extend_from_slice(&((wire::MAX_ITEMS + 1) as u32).to_le_bytes());
        huge.resize(4 + wire::HEADER_LEN * (wire::MAX_ITEMS + 1), 0);
        let (st, msg) = call(&cache, Op::Batch as u8, Bytes::from(huge));
        assert_eq!(st, Status::BadRequest);
        assert!(
            std::str::from_utf8(&msg)
                .unwrap()
                .contains("exceeds the limit")
        );
    }

    #[test]
    fn oversized_set_is_refused() {
        let cache = Cache::for_tests(1 << 20, 1);
        let big = vec![0u8; 1 << 20];
        let (st, _) = call(&cache, Op::Set as u8, wire::encode_set(b"big", &big));
        assert_eq!(st, Status::TooLarge);
        assert!(cache.get(b"big").is_none());
    }

    use std::os::unix::net::UnixStream;
    use std::thread::JoinHandle;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// What [`opts`] has a server say it is.
    fn who() -> Identity {
        Identity {
            name: "cache-0".into(),
            zone: "eu-1a".into(),
            instance: 7,
            has_log: false,
            version: "1.2.3".into(),
        }
    }

    fn opts() -> Options {
        Options {
            identity: who(),
            ..Options::new(b"t".to_vec())
        }
    }

    #[test]
    fn a_name_or_zone_that_is_no_label_is_refused() {
        for (name, zone) in [("", "a"), ("a b", "a"), ("a", ""), ("a", "x\r\ny")] {
            let cache = Arc::new(Cache::for_tests(1 << 20, 1));
            let opts = Options::new("t").identity(name, zone);
            let refused = Server::bind("127.0.0.1:0".parse().unwrap(), cache, opts);
            assert!(matches!(refused, Err(Error::Label(_))), "{name:?} {zone:?}");
        }
        assert_ne!(
            Options::new("t").identity.instance,
            Options::new("t").identity.instance
        );
    }

    fn server() -> Running {
        server_with(opts())
    }

    fn server_with(opts: Options) -> Running {
        serve(&Arc::new(Cache::for_tests(1 << 20, 1)), opts)
    }

    /// A server of `cache` on a port of its own.
    fn serve(cache: &Arc<Cache>, opts: Options) -> Running {
        Server::bind("127.0.0.1:0".parse().unwrap(), cache.clone(), opts)
            .unwrap()
            .start()
    }

    /// Run `shutdown` on a thread of its own; the test watches it finish.
    fn shut_down(s: Running) -> JoinHandle<()> {
        std::thread::spawn(move || s.shutdown())
    }

    /// Wait up to `limit` for `t` to finish.
    async fn finishes(t: &JoinHandle<()>, limit: Duration) -> bool {
        let end = Instant::now() + limit;
        while !t.is_finished() && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        t.is_finished()
    }

    #[test]
    fn bind_failure_is_reported() {
        let first = server();
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let err = Server::bind(first.local_addr(), cache.clone(), opts())
            .err()
            .expect("port in use");
        assert!(matches!(err, Error::Bind { addr, .. } if addr == first.local_addr()));
        for len in [0, MAX_AUTH_FRAME + 1] {
            let opts = Options::new(vec![b't'; len]);
            let err = Server::bind("127.0.0.1:0".parse().unwrap(), cache.clone(), opts)
                .err()
                .expect("a token nobody can present");
            assert!(matches!(err, Error::Token), "{err}");
        }
    }

    /// Where a test may put a socket, with nothing there.
    fn socket_path(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("oxicache-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    /// A Unix socket at `path`, on a cache of its own.
    fn at(path: &Path) -> Result<Running> {
        let cache = Arc::new(Cache::for_tests(16 << 20, 1));
        Server::bind_unix(path, cache, opts()).map(Server::start)
    }

    /// The file of a Unix socket goes with its server. One that is left is
    /// replaced; one in use, and what is not a socket, are not.
    #[test]
    fn a_unix_socket_takes_only_a_stale_place() {
        let path = socket_path("place");
        // As a killed server leaves it.
        drop(UnixListener::bind(&path).unwrap());
        assert!(path.exists());
        let s = at(&path).unwrap();
        let in_use = |e: Error| match e {
            Error::BindUnix { path: p, source } => {
                p == path && source.kind() == ErrorKind::AddrInUse
            }
            _ => false,
        };
        assert!(at(&path).err().is_some_and(in_use));
        UnixStream::connect(&path).unwrap();
        s.shutdown();
        assert!(!path.exists());
        std::fs::write(&path, b"my data").unwrap();
        assert!(at(&path).err().is_some_and(in_use));
        assert_eq!(std::fs::read(&path).unwrap(), b"my data");
        std::fs::remove_file(&path).unwrap();
    }

    /// Of servers that start at once on a stale socket one gets its place, and
    /// is the one clients reach there.
    #[test]
    fn a_stale_unix_socket_goes_to_one_of_many_servers() {
        let path = socket_path("race");
        for _ in 0..200 {
            let _ = std::fs::remove_file(&path);
            drop(UnixListener::bind(&path).unwrap());
            let start = std::sync::Barrier::new(4);
            let bind = || {
                start.wait();
                unix_listener(&path)
            };
            let bound: Vec<_> = std::thread::scope(|s| {
                let threads = [(); 4].map(|()| s.spawn(bind));
                threads.map(|t| t.join().unwrap()).into_iter().collect()
            });
            let mut won = bound.into_iter().filter_map(std::io::Result::ok);
            let (listener, _) = won.next().expect("one server");
            assert_eq!(won.count(), 0, "others that believe they have it");
            UnixStream::connect(&path).unwrap();
            listener.accept().expect("the client's connection");
        }
        std::fs::remove_file(&path).unwrap();
    }

    /// A server leaves a socket that has taken the place of its own.
    #[test]
    fn a_unix_socket_that_was_replaced_stays() {
        let path = socket_path("other");
        let old = at(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let new = at(&path).unwrap();
        old.shutdown();
        UnixStream::connect(&path).expect("the new server's socket");
        new.shutdown();
        assert!(!path.exists());
    }

    /// A start does not wait for a server too busy to accept.
    #[test]
    fn a_unix_socket_with_a_full_backlog_is_in_use() {
        use socket2::{Domain, SockAddr, Socket, Type};
        let path = socket_path("busy");
        let addr = SockAddr::unix(&path).unwrap();
        let socket = || Socket::new(Domain::UNIX, Type::STREAM, None).unwrap();
        let busy = socket();
        busy.bind(&addr).unwrap();
        busy.listen(0).unwrap();
        let waiting = socket();
        waiting.connect(&addr).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let at = path.clone();
        std::thread::spawn(move || tx.send(unix_listener(&at).err().map(|e| e.kind())));
        let refused = rx.recv_timeout(Duration::from_secs(5));
        assert_eq!(refused, Ok(Some(ErrorKind::AddrInUse)));
        std::fs::remove_file(&path).unwrap();
    }

    /// Requests are served though their client has hung up, which on a Unix
    /// socket the poll reports at once, like a reset, with all of them unread.
    #[test]
    fn a_unix_client_may_write_and_leave() {
        let path = socket_path("leave");
        let s = at(&path).unwrap();
        for i in 0..200 {
            let mut bytes = Vec::new();
            frame(&mut bytes, Op::Auth as u8, b"t");
            for j in 0..20 {
                let key = format!("{i}/{j}");
                let set = wire::encode_set(key.as_bytes(), &[7; 1000]);
                frame(&mut bytes, Op::Set as u8, &set);
            }
            let mut c = UnixStream::connect(&path).unwrap();
            std::io::Write::write_all(&mut c, &bytes).unwrap();
            drop(c);
            let end = Instant::now() + Duration::from_secs(5);
            while s.shared.cache.len() < (i + 1) * 20 || s.open_connections() > 0 {
                assert!(Instant::now() < end, "{} stored", s.shared.cache.len());
                std::thread::yield_now();
            }
        }
    }

    /// A client on a Unix socket that sends requests and shuts its write side
    /// while its worker is busy is answered and then disconnected at once, not
    /// at the idle timeout. The first receive finds all of it, and waits for a
    /// wakeup after the most buffers it fills in one go (33): it gets one, for
    /// the rest of the data and the FIN together (see `Worker::on_watch`).
    #[test]
    fn a_half_close_behind_queued_data_is_noticed() {
        let path = socket_path("half");
        let mut o = opts();
        o.workers = Workers::with(1, 512);
        let workers = o.workers.clone();
        let cache = Arc::new(Cache::for_tests(128 << 20, 1));
        let _s = Server::bind_unix(&path, cache, o)
            .map(Server::start)
            .unwrap();
        // Enough clients at once that the worker queues more than 33 buffers,
        // then one that fills 45.
        for (clients, len) in [(100, 1), (100, 1), (100, 1), (1, 45 * 512)] {
            let mut bytes = Vec::new();
            frame(&mut bytes, Op::Auth as u8, b"t");
            while bytes.len() < len {
                frame(&mut bytes, Op::Get as u8, &[b'k'; 100]);
            }
            workers.pause(Duration::from_millis(100));
            let clients: Vec<_> = (0..clients)
                .map(|_| {
                    let mut c = UnixStream::connect(&path).unwrap();
                    std::io::Write::write_all(&mut c, &bytes).unwrap();
                    c.shutdown(std::net::Shutdown::Write).unwrap();
                    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                    c
                })
                .collect();
            for mut c in clients {
                std::io::Read::read_to_end(&mut c, &mut Vec::new()).expect("closed");
            }
        }
    }

    /// Dropping the handle closes the listener and every connection before
    /// it returns: the address can be bound again at once.
    #[tokio::test]
    async fn dropping_the_handle_closes_everything() {
        let s = server();
        let addr = s.local_addr();
        let mut c = connect(&s).await;
        drop(s);
        let mut rest = Vec::new();
        let n = c.read_to_end(&mut rest).await.unwrap_or(0);
        assert_eq!(n, 0, "closed without a frame");
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let again = Server::bind(addr, cache, opts()).unwrap().start();
        let _c = connect(&again).await;
        assert_eq!(again.open_connections(), 1);
    }

    /// A refused token is counted; the counter is shared through `Options`.
    #[tokio::test]
    async fn wrong_token_counts_an_auth_failure() {
        let s = server();
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        send(&mut c, Op::Auth, b"wrong").await;
        assert_eq!(reply(&mut c).await.0, Status::Unauthorized);
        assert_eq!(
            s.shared
                .effects
                .metrics
                .auth_failures
                .load(Ordering::Relaxed),
            1
        );
    }

    /// PING is an op like any other: before AUTH it is refused and the
    /// connection closed, so it cannot be used to probe without a token.
    #[tokio::test]
    async fn ping_before_auth_is_unauthorized() {
        let s = server();
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        send(&mut c, Op::Ping, b"").await;
        let refused = (Status::Unauthorized, b"auth required".to_vec());
        assert_eq!(reply(&mut c).await, refused);
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty(), "then disconnected");
    }

    /// Requests pipelined in one write, frames split across writes at every
    /// byte, and a body far larger than a receive buffer: all answered, in
    /// order.
    #[tokio::test]
    async fn pipelined_and_split_requests_are_answered_in_order() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let s = serve(&cache, opts());
        let c = connect(&s).await;
        let big = vec![3u8; 3 << 20];
        let mut req = Vec::new();
        let mut want = Vec::new();
        for i in 0..200u32 {
            let k = i.to_le_bytes();
            let v = if i == 7 { &big[..] } else { &k[..] };
            let set = wire::encode_set(&k, v);
            frame(&mut req, Op::Set as u8, &set);
            frame(&mut req, Op::Get as u8, &k);
            frame(&mut want, Status::Ok as u8, b"");
            frame(&mut want, Status::Ok as u8, v);
        }
        let (mut r, mut w) = c.into_split();
        let writer = tokio::spawn(async move {
            // Small writes first, a byte at a time, then the rest at once.
            for b in &req[..300] {
                w.write_all(std::slice::from_ref(b)).await.unwrap();
            }
            w.write_all(&req[300..]).await.unwrap();
            w
        });
        let mut got = vec![0u8; want.len()];
        r.read_exact(&mut got).await.unwrap();
        assert!(got == want, "answers differ");
        drop(writer.await.unwrap());
    }

    /// Runs of pipelined SETs, SETEXs and DELs over several shards, served
    /// a run at a time: each frame answered as it would be alone, in order.
    /// A key written twice in a run keeps the later value, a SET that does
    /// not parse or does not fit is refused alone, and a key deleted twice
    /// is found once.
    #[tokio::test]
    async fn pipelined_runs_of_writes_answer_each_frame() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 4));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        let key = |i: u32| i.to_le_bytes();
        let mut req = Vec::new();
        let mut want: Vec<(Status, &[u8])> = Vec::new();
        for i in 0..40 {
            frame(
                &mut req,
                Op::Set as u8,
                &wire::encode_set(&key(i), b"first"),
            );
            want.push((Status::Ok, b""));
        }
        frame(
            &mut req,
            Op::Set as u8,
            &wire::encode_set(&key(3), b"later"),
        );
        frame(&mut req, Op::Set as u8, b"\xff");
        frame(
            &mut req,
            Op::SetEx as u8,
            &wire::encode_set_ex(&key(5), b"brief", 60_000),
        );
        frame(
            &mut req,
            Op::SetXf as u8,
            &wire::encode_set_xf(&key(9), b"early", 60_000, 1_000),
        );
        frame(
            &mut req,
            Op::Set as u8,
            &wire::encode_set(b"big", &vec![0u8; 2 << 20]),
        );
        frame(
            &mut req,
            Op::Set as u8,
            &wire::encode_set(&key(6), b"after"),
        );
        want.extend([
            (Status::Ok, &b""[..]),
            (Status::BadRequest, b"*"),
            (Status::Ok, b""),
            (Status::Ok, b""),
            (Status::TooLarge, b"*"),
            (Status::Ok, b""),
        ]);
        for (i, found) in [
            (0, true),
            (1, true),
            (2, true),
            (1, false),
            (99, false),
            (7, true),
        ] {
            frame(&mut req, Op::Del as u8, &key(i));
            want.push((if found { Status::Ok } else { Status::NotFound }, b""));
        }
        // A run of GETDELs answers each with its value, a key taken twice
        // once.
        for (i, v) in [
            (10, &b"first"[..]),
            (11, b"first"),
            (10, b""),
            (99, b""),
            (12, b"first"),
        ] {
            frame(&mut req, Op::GetDel as u8, &key(i));
            want.push(if v.is_empty() {
                (Status::NotFound, v)
            } else {
                (Status::Ok, v)
            });
        }
        for (i, v) in [
            (10, &b""[..]),
            (3, &b"later"[..]),
            (5, b"brief"),
            (6, b"after"),
            (1, b""),
            (8, b"first"),
        ] {
            frame(&mut req, Op::Get as u8, &key(i));
            want.push(if v.is_empty() {
                (Status::NotFound, v)
            } else {
                (Status::Ok, v)
            });
        }
        c.write_all(&req).await.unwrap();
        for (i, (status, body)) in want.into_iter().enumerate() {
            let (st, got) = reply(&mut c).await;

            assert_eq!(st, status, "frame {i}");
            if body != b"*" {
                assert_eq!(got, body, "frame {i}");
            }
        }
        assert_eq!(cache.len(), 40 - 4 - 3);
        let e = cache.get(&key(9)).unwrap();
        assert!(e.deadline() != 0 && e.early() != 0, "SETXF in a run");
        assert_eq!(cache.get(&key(5)).unwrap().early(), 0);
    }

    /// AUTH and the requests after it in one write: the look-ahead that
    /// warms pipelined lookups starts with AUTH, and hits, misses, a
    /// replaced value and a DEL are answered as they would be one by one.
    /// Before AUTH, pipelined GETs are refused at the first.
    #[tokio::test]
    async fn auth_and_pipelined_requests_in_one_write() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let s = serve(&cache, opts());
        let mut refused = Vec::new();
        for _ in 0..20 {
            frame(&mut refused, Op::Get as u8, b"k");
        }
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        c.write_all(&refused).await.unwrap();
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert_eq!(
            wire::decode_header(rest.first_chunk().unwrap()).0,
            Status::Unauthorized as u8
        );
        assert_eq!(&rest[wire::HEADER_LEN..], b"auth required");

        let (mut req, mut want) = (Vec::new(), Vec::new());
        // Twice: the second is no error, and answered alike.
        for _ in 0..2 {
            frame(&mut req, Op::Auth as u8, b"t");
            frame(&mut want, Status::Ok as u8, &who().encode());
        }
        for i in 0..40u32 {
            let k = (i % 7).to_le_bytes();
            let v = i.to_le_bytes();
            match i % 4 {
                0 => {
                    frame(&mut req, Op::Set as u8, &wire::encode_set(&k, &v));
                    frame(&mut want, Status::Ok as u8, b"");
                    frame(&mut req, Op::Get as u8, &k);
                    frame(&mut want, Status::Ok as u8, &v);
                }
                1 => {
                    frame(&mut req, Op::Get as u8, b"absent");
                    frame(&mut want, Status::NotFound as u8, b"");
                }
                2 => {
                    frame(&mut req, Op::Del as u8, b"never set");
                    frame(&mut want, Status::NotFound as u8, b"");
                }
                _ => {
                    frame(&mut req, Op::Del as u8, &(((i - 3) % 7).to_le_bytes()));
                    frame(&mut want, Status::Ok as u8, b"");
                    frame(&mut req, Op::Get as u8, &(((i - 3) % 7).to_le_bytes()));
                    frame(&mut want, Status::NotFound as u8, b"");
                }
            }
        }
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        c.write_all(&req).await.unwrap();
        let mut got = vec![0u8; want.len()];
        c.read_exact(&mut got).await.unwrap();
        assert!(got == want, "answers differ");
    }

    /// A large value is received straight into the entry that stores it,
    /// arriving in pieces; small requests after it (received straight
    /// into the connection's buffer for a while), a large SETEX, a value
    /// too large for the cache (refused, as without this) and a second
    /// large one are answered in order.
    #[tokio::test]
    async fn large_values_are_received_straight_where_they_go() {
        let cache = Arc::new(Cache::for_tests(8 << 20, 1));
        let opts = opts();
        let workers = opts.workers.clone();
        let s = serve(&cache, opts);
        let c = connect(&s).await;
        let a: Vec<u8> = (0..3u32 << 20).map(|i| (i % 253) as u8).collect();
        let b = vec![9u8; 1 << 20];
        let x: Vec<u8> = (0..200u32 << 10).map(|i| (i % 241) as u8).collect();
        let huge = vec![1u8; 9 << 20];
        let refused = Cache::for_tests(8 << 20, 1)
            .vacant(b"z", huge.len(), 0)
            .unwrap_err()
            .to_string();
        let mut req = Vec::new();
        let mut want = Vec::new();
        let set = |req: &mut Vec<u8>, want: &mut Vec<u8>, k: &[u8], v: &[u8]| {
            let set = wire::encode_set(k, v);
            frame(req, Op::Set as u8, &set);
            frame(want, Status::Ok as u8, b"");
        };
        let get = |req: &mut Vec<u8>, want: &mut Vec<u8>, k: &[u8], v: &[u8]| {
            frame(req, Op::Get as u8, k);
            frame(want, Status::Ok as u8, v);
        };
        set(&mut req, &mut want, b"a", &a);
        for i in 0..20u8 {
            set(&mut req, &mut want, &[i], &[i; 3]);
            get(&mut req, &mut want, &[i], &[i; 3]);
        }
        let setex = wire::encode_set_ex(b"x", &x, 60_000);
        frame(&mut req, Op::SetEx as u8, &setex);
        frame(&mut want, Status::Ok as u8, b"");
        let setxf = wire::encode_set_xf(b"y", &x, 60_000, 1_000);
        frame(&mut req, Op::SetXf as u8, &setxf);
        frame(&mut want, Status::Ok as u8, b"");
        set(&mut req, &mut want, b"z", b"old");
        let z = wire::encode_set(b"z", &huge);
        frame(&mut req, Op::Set as u8, &z);
        want.extend_from_slice(&wire::encode_header(Status::TooLarge as u8, refused.len()));
        want.extend_from_slice(refused.as_bytes());
        set(&mut req, &mut want, b"b", &b);
        get(&mut req, &mut want, b"a", &a);
        get(&mut req, &mut want, b"x", &x);
        get(&mut req, &mut want, b"y", &x);
        get(&mut req, &mut want, b"b", &b);
        let (mut r, mut w) = c.into_split();
        let writer = tokio::spawn(async move {
            for piece in req.chunks(100 << 10) {
                w.write_all(piece).await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            w
        });
        let mut got = vec![0u8; want.len()];
        r.read_exact(&mut got).await.unwrap();
        assert!(got == want, "answers differ");
        drop(writer.await.unwrap());
        let direct = workers.probe().direct_received.load(Ordering::Relaxed);
        assert!(direct >= 3 << 20, "only {direct} bytes received directly");
        let filled = workers.probe().values_filled.load(Ordering::Relaxed);
        assert!(filled >= 3, "only {filled} values received where they go");
        assert!(cache.get(b"z").is_none());
        assert!(
            cache.get(b"x").unwrap().deadline() != 0,
            "SETEX keeps its TTL"
        );
        let y = cache.get(b"y").unwrap();
        assert!(
            y.deadline() != 0 && y.early() != 0,
            "SETXF keeps its window"
        );
        assert_eq!(cache.get(b"x").unwrap().early(), 0);
    }

    /// A peer that goes away halfway through a large value stores nothing,
    /// and the next connection is served.
    #[tokio::test]
    async fn a_large_value_cut_off_is_not_stored() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        let set = wire::encode_set(b"k", &vec![3u8; 4 << 20]);
        c.write_all(&wire::encode_header(Op::Set as u8, set.len()))
            .await
            .unwrap();
        c.write_all(&set[..set.len() / 2]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(c);
        let mut c = connect(&s).await;
        send(&mut c, Op::Get, b"k").await;
        assert_eq!(reply(&mut c).await, (Status::NotFound, vec![]));
        assert!(cache.get(b"k").is_none());
    }

    /// A peer that sends a batch and then never reads its reply is closed
    /// by the idle timeout too, so it cannot pin a connection slot.
    #[tokio::test]
    async fn stalled_reader_is_closed_after_the_timeout() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let opts = opts().idle_timeout(Some(Duration::from_millis(200)));
        let s = serve(&cache, opts);
        let mut c = connect(&s).await;
        let big = vec![7u8; 4 << 20];
        let set = wire::encode_set(b"k", &big);
        send(&mut c, Op::Set, &set).await;
        assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        // 15 × 4 MiB stays under the response cap but far above what the
        // socket buffers can absorb unread.
        let mut get = wire::BatchEncoder::new();
        for _ in 0..15 {
            get.get(b"k");
        }
        let get = get.finish();
        send(&mut c, Op::Batch, &get).await;
        // Do not read for a while: the server's flush blocks on our full
        // receive buffer, gives up, and closes. Draining afterwards must
        // then end well short of the full 60 MiB reply.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let mut drained = Vec::new();
        let n = tokio::time::timeout(Duration::from_secs(5), c.read_to_end(&mut drained))
            .await
            .expect("closed by the server")
            .unwrap_or(drained.len());
        assert!(n < 15 * big.len(), "reply was not cut short: {n} bytes");
    }

    /// An answer that takes longer than the idle timeout to read is not cut
    /// off while the peer keeps reading it, and keeps sending.
    #[tokio::test]
    async fn a_steady_reader_is_not_cut_at_the_timeout() {
        const IDLE: Duration = Duration::from_millis(500);
        let cache = Arc::new(Cache::for_tests(128 << 20, 1));
        let s = serve(&cache, opts().idle_timeout(Some(IDLE)));
        let big = vec![7u8; 40 << 20];
        cache.set(b"k", &big).unwrap();
        let mut c = connect(&s).await;
        send(&mut c, Op::Get, b"k").await;
        let start = Instant::now();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        let mut part = vec![0u8; 1 << 20];
        for i in 0..40 {
            if let Err(e) = c.read_exact(&mut part).await {
                panic!("cut after {i} of 40 MiB, {:?}: {e}", start.elapsed());
            }
            tokio::time::sleep(IDLE / 10).await;
            send(&mut c, Op::Ping, b"").await;
        }
        assert!(start.elapsed() > 3 * IDLE);
        for _ in 0..40 {
            assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        }
    }

    /// The reply flushed before a refusing close is under the idle timeout
    /// too: a peer that sends an oversized frame and stops reading does not
    /// keep the connection open.
    #[tokio::test]
    async fn closing_flush_is_bounded_by_the_timeout() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let opts = opts().idle_timeout(Some(Duration::from_millis(200)));
        let s = serve(&cache, opts);
        let mut c = connect(&s).await;
        let big = vec![7u8; 4 << 20];
        let set = wire::encode_set(b"k", &big);
        send(&mut c, Op::Set, &set).await;
        assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        // A 60 MiB reply, then a frame the server refuses and closes on.
        let mut get = wire::BatchEncoder::new();
        for _ in 0..15 {
            get.get(b"k");
        }
        let get = get.finish();
        let mut req = Vec::new();
        frame(&mut req, Op::Batch as u8, &get);
        req.extend_from_slice(&wire::encode_header(Op::Get as u8, MAX_FRAME + 1));
        c.write_all(&req).await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        let mut drained = Vec::new();
        let n = tokio::time::timeout(Duration::from_secs(5), c.read_to_end(&mut drained))
            .await
            .expect("closed by the server")
            .unwrap_or(drained.len());
        assert!(n < 15 * big.len(), "reply was not cut short: {n} bytes");
    }

    /// A large value the cache took the start of is checked again once
    /// all of it is in: if a `rebalance` shrank the shard below it
    /// meanwhile, it is refused as a SET would be, not stored at the cost
    /// of every other entry.
    #[tokio::test]
    async fn a_large_value_the_budget_shrank_under_is_refused() {
        let cache = Arc::new(Cache::for_tests(8 << 20, 1));
        let s = serve(&cache, opts());
        let mut c = connect(&s).await;
        for i in 0..100u32 {
            cache.set(&i.to_be_bytes(), b"v").unwrap();
        }
        // Fits the shard as it starts, not once `rebalance` has run.
        let big = vec![3u8; (8 << 20) - (128 << 10)];
        let set = wire::encode_set(b"big", &big);
        let mut req = Vec::new();
        frame(&mut req, Op::Set as u8, &set);
        let (head, rest) = req.split_at(1 << 20);
        c.write_all(head).await.unwrap();
        // Time for the server to start receiving it into its entry.
        tokio::time::sleep(Duration::from_millis(200)).await;
        cache.rebalance();
        c.write_all(rest).await.unwrap();
        let (status, _) = reply(&mut c).await;
        assert_eq!(status, Status::TooLarge);

        assert!(cache.get(b"big").is_none());
        assert_eq!(cache.len(), 100, "nothing evicted");
    }

    /// Append a frame of `tag`, an op or a status, to `out`.
    fn frame(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
        out.extend_from_slice(&wire::encode_header(tag, body.len()));
        out.extend_from_slice(body);
    }

    async fn send(c: &mut (impl AsyncWriteExt + Unpin), op: Op, body: &[u8]) {
        let mut req = Vec::new();
        frame(&mut req, op as u8, body);
        c.write_all(&req).await.unwrap();
    }

    /// The next answer: its status and body.
    async fn reply(c: &mut (impl AsyncReadExt + Unpin)) -> (Status, Vec<u8>) {
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        let (status, len) = wire::decode_header(&hdr);
        let mut body = vec![0u8; len];
        c.read_exact(&mut body).await.unwrap();
        (Status::from_u8(status).unwrap(), body)
    }

    async fn auth(c: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin)) {
        send(c, Op::Auth, b"t").await;
        let (status, body) = reply(c).await;
        let got = Identity::decode(&body).unwrap();
        // Which it has in few of the tests.
        let has_log = got.has_log;
        assert_eq!((status, got), (Status::Ok, Identity { has_log, ..who() }));
    }

    /// A connection to `s` past its AUTH.
    async fn connect(s: &Running) -> TcpStream {
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut c).await;
        c
    }

    /// The same over TLS, before its AUTH.
    async fn connect_tls(s: &Running) -> tokio_rustls::client::TlsStream<TcpStream> {
        let (connector, name) = crate::tls::testing::client();
        let tcp = TcpStream::connect(s.local_addr()).await.unwrap();
        connector.connect(name, tcp).await.unwrap()
    }

    /// What `c` still gets until the server closes it, within `limit`.
    async fn until_closed(c: &mut TcpStream, limit: Duration) -> Vec<u8> {
        let mut rest = Vec::new();
        tokio::time::timeout(limit, c.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        rest
    }

    /// Connections handed to the worker threads are counted under one
    /// limit and all drained at shutdown.
    #[tokio::test]
    async fn connections_on_every_worker_are_drained() {
        let o = opts();
        let limit = o.limit.clone();
        let s = server_with(o);
        let mut conns = Vec::new();
        for _ in 0..5 {
            let c = connect(&s).await;
            conns.push(c);
        }
        assert_eq!(s.open_connections(), 5);
        let run = shut_down(s);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!run.is_finished(), "open connections are drained first");
        drop(conns);
        assert!(
            finishes(&run, Duration::from_secs(5)).await,
            "drain ends once the connections close"
        );
        assert_eq!(limit.open(), 0);
    }

    /// Past the drain timeout, connections still open are closed.
    #[tokio::test]
    async fn shutdown_closes_what_outlasts_the_drain() {
        let s = server();
        let mut c = connect(&s).await;
        let start = Instant::now();
        let run = shut_down(s);
        until_closed(&mut c, DRAIN_TIMEOUT * 2).await;
        assert!(start.elapsed() >= DRAIN_TIMEOUT - Duration::from_millis(100));
        assert!(finishes(&run, Duration::from_secs(1)).await);
    }

    #[tokio::test]
    async fn oversized_frame_is_refused() {
        let s = server();
        let mut c = connect(&s).await;
        c.write_all(&wire::encode_header(Op::Get as u8, MAX_FRAME + 1))
            .await
            .unwrap();
        assert_eq!(reply(&mut c).await.0, Status::TooLarge);
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty(), "then disconnected");
    }

    #[tokio::test]
    async fn reset_connection_is_reported_not_fatal() {
        let s = server();
        let addr = s.local_addr();
        let c = TcpStream::connect(addr).await.unwrap();
        socket2::SockRef::from(&c)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(c); // RST rather than FIN
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The server is still accepting.
        let (st, _) = call(&s.shared.cache, Op::Get as u8, Bytes::from_static(b"k"));
        assert_eq!(st, Status::NotFound);
        let mut c = connect(&s).await;
        send(&mut c, Op::Set, b"").await;
        assert_eq!(reply(&mut c).await.0, Status::BadRequest);
        assert_eq!(s.open_connections(), 1, "the reset one is gone");
    }

    /// A peer that sends part of a request and resets, both while its
    /// worker is busy, is closed at once, not at the idle timeout. With
    /// small buffers the multishot receive is re-armed (out of buffers)
    /// while the data and the reset are queued, and the receive that
    /// empties the socket would then wait for a wakeup the reset already
    /// spent (see `Worker::on_watch`).
    #[tokio::test]
    async fn a_reset_behind_queued_data_is_noticed() {
        let mut o = opts();
        o.workers = Workers::with(4, 512);
        let workers = o.workers.clone();
        let s = server_with(o);
        let mut c = connect(&s).await;
        workers.pause(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut req = wire::encode_header(Op::Set as u8, 1 << 20).to_vec();
        req.resize(48 << 10, 7);
        c.write_all(&req).await.unwrap();
        socket2::SockRef::from(&c)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(c); // RST, behind the data
        let end = Instant::now() + Duration::from_secs(3);
        while s.open_connections() != 0 && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(s.open_connections(), 0, "the reset one is gone");
    }

    /// A connection that always has more input than its worker has buffers
    /// for does not keep them from the worker's other connections.
    #[tokio::test]
    async fn a_connection_that_never_pauses_starves_no_other() {
        let mut o = opts();
        o.workers = Workers::with(4, 512);
        let workers = o.workers.len();
        let s = server_with(o);
        let busy = connect(&s).await;
        // Dealt out in turn: the last one is on the busy one's worker.
        let mut others = Vec::new();
        for _ in 0..workers {
            let c = connect(&s).await;
            others.push(c);
        }
        let c = others.last_mut().expect("a worker");
        let busy = busy.into_std().unwrap();
        busy.set_nonblocking(false).unwrap();
        let (mut r, mut w) = (busy.try_clone().unwrap(), busy.try_clone().unwrap());
        let reads = std::thread::spawn(move || std::io::copy(&mut r, &mut std::io::sink()));
        let writes = std::thread::spawn(move || {
            let pings = wire::encode_header(Op::Ping as u8, 0).repeat(200_000);
            while std::io::Write::write_all(&mut w, &pings).is_ok() {}
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let served = tokio::time::timeout(Duration::from_secs(10), async {
            for _ in 0..200 {
                send(c, Op::Ping, b"").await;
                assert_eq!(reply(c).await.0, Status::Ok);
            }
        })
        .await;
        busy.shutdown(std::net::Shutdown::Both).unwrap();
        writes.join().unwrap();
        let _ = reads.join().unwrap();
        served.expect("the other connection is served too");
    }

    /// A server with one worker, and the options it has.
    fn on_one_worker(tls: Option<Arc<rustls::ServerConfig>>) -> Running {
        let mut o = opts().tls(tls);
        o.workers = Workers::with(1, 32 << 10);
        server_with(o)
    }

    /// Send `n` pings on `c`, each once the last is answered.
    async fn pings(c: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin), n: u32) {
        for _ in 0..n {
            send(c, Op::Ping, b"").await;
            c.flush().await.unwrap();
            assert_eq!(reply(c).await.0, Status::Ok);
        }
    }

    /// Of several connections that never pause, each gets a buffer while another
    /// waits for one, and not all the buffers there are.
    #[tokio::test]
    async fn many_connections_that_never_pause_share_the_buffers() {
        use std::io::{Read, Write};
        let s = on_one_worker(None);
        let mut c = connect(&s).await;
        let answered = Arc::new(AtomicUsize::new(0));
        let mut busy = Vec::new();
        for _ in 0..12 {
            let answered = answered.clone();
            let mut b = std::net::TcpStream::connect(s.local_addr()).unwrap();
            let (mut r, mut w) = (b.try_clone().unwrap(), b.try_clone().unwrap());
            busy.push(std::thread::spawn(move || {
                let mut sink = vec![0; 1 << 20];
                while let Ok(n @ 1..) = r.read(&mut sink) {
                    answered.fetch_add(n, Ordering::Relaxed);
                }
            }));
            let mut auth = Vec::new();
            frame(&mut auth, Op::Auth as u8, b"t");
            b.write_all(&auth).unwrap();
            busy.push(std::thread::spawn(move || {
                let pings = wire::encode_header(Op::Ping as u8, 0).repeat(200_000);
                while w.write_all(&pings).is_ok() {}
            }));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let before = answered.load(Ordering::Relaxed);
        pings(&mut c, 20).await;
        let n = answered.load(Ordering::Relaxed) - before;
        drop(s);
        for b in busy {
            b.join().unwrap();
        }
        // 15 MB, and 140 before.
        assert!(n < 60_000_000, "{n} bytes of answers to others meanwhile");
    }

    /// Peers that connect without end are taken in no faster than what they
    /// ask for is done, so those that are served already do not wait for
    /// them all.
    #[tokio::test]
    async fn a_flood_of_connections_starves_no_other() {
        use std::io::{Read, Write};
        let s = on_one_worker(None);
        let mut c = connect(&s).await;
        let addr = s.local_addr();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let floods: Vec<_> = (0..4)
            .map(|_| {
                let stop = stop.clone();
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let mut peers: Vec<_> = (0..200)
                            .filter_map(|_| std::net::TcpStream::connect(addr).ok())
                            .collect();
                        for p in &mut peers {
                            // Refused, as it comes before AUTH.
                            let _ = p.write_all(&wire::encode_header(Op::Ping as u8, 0));
                        }
                        for p in &mut peers {
                            let _ = p.read(&mut [0; 16]);
                        }
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let served = tokio::time::timeout(Duration::from_secs(10), pings(&mut c, 50)).await;
        stop.store(true, Ordering::Relaxed);
        // Those still connected would wait for their turn as well.
        drop(s);
        for f in floods {
            f.join().unwrap();
        }
        served.expect("the other connection is served too");
    }

    /// A client's first message of a TLS handshake.
    fn client_hello() -> Vec<u8> {
        let (connector, name) = crate::tls::testing::client();
        let mut tls = rustls::ClientConnection::new(connector.config().clone(), name).unwrap();
        let mut hello = Vec::new();
        tls.write_tls(&mut hello).unwrap();
        hello
    }

    /// Clients that all start a TLS handshake at once do not hold up one that
    /// is connected already until they all have their answer.
    #[tokio::test]
    async fn a_burst_of_handshakes_is_answered_between_other_requests() {
        use std::io::Write;
        let s = on_one_worker(Some(crate::tls::testing::server()));
        let mut c = connect_tls(&s).await;
        auth(&mut c).await;
        let hello = client_hello();
        let peers: Vec<_> = (0..300)
            .map(|_| {
                let mut p = std::net::TcpStream::connect(s.local_addr()).unwrap();
                // Its first byte has it accepted.
                p.write_all(&hello[..1]).unwrap();
                p.set_nonblocking(true).unwrap();
                p
            })
            .collect();
        while s.open_connections() <= peers.len() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // The worker finds them all, and the ping behind them, at once.
        s.shared.workers.pause(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(100)).await;
        for mut p in &peers {
            p.write_all(&hello[1..]).unwrap();
        }
        pings(&mut c, 1).await;
        let answered = |p: &&std::net::TcpStream| p.peek(&mut [0]).is_ok();
        let n = peers.iter().filter(answered).count();
        assert!(n < peers.len() / 2, "{n} were answered first");
        while peers.iter().filter(answered).count() < peers.len() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// A TLS 1.2 session that is resumed never agrees on a key exchange. What
    /// comes over it is still a request and no handshake, also while a large
    /// answer is written.
    #[tokio::test]
    async fn a_resumed_session_without_a_key_exchange_is_served() {
        let tls12 = [&rustls::version::TLS12];
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let cert = crate::tls::testing::server().cert_resolver.clone();
        let server = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&tls12)
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(cert);
        let s = on_one_worker(Some(Arc::new(server)));
        let (connector, name) = crate::tls::testing::client();
        let value = vec![7; 256 << 10];
        for resumed in [false, true] {
            let tcp = TcpStream::connect(s.local_addr()).await.unwrap();
            let mut c = connector.connect(name.clone(), tcp).await.unwrap();
            let kind = c.get_ref().1.handshake_kind();
            let is = kind == Some(rustls::HandshakeKind::Resumed);
            assert_eq!(is, resumed, "{kind:?}");
            auth(&mut c).await;
            send(&mut c, Op::Set, &wire::encode_set(b"k", &value)).await;
            assert_eq!(reply(&mut c).await.0, Status::Ok);
            for _ in 0..64 {
                send(&mut c, Op::Get, b"k").await;
            }
            c.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            // The worker finds the ping, and behind it that the peer took a
            // part of the answers, at once.
            s.shared.workers.pause(Duration::from_millis(300));
            tokio::time::sleep(Duration::from_millis(100)).await;
            send(&mut c, Op::Ping, b"").await;
            c.flush().await.unwrap();
            let answers = async {
                for _ in 0..64 {
                    assert_eq!(reply(&mut c).await, (Status::Ok, value.clone()));
                }
                assert_eq!(reply(&mut c).await.0, Status::Ok);
            };
            let answered = tokio::time::timeout(Duration::from_secs(20), answers).await;
            answered.unwrap_or_else(|_| panic!("resumed: {resumed}"));
        }
    }

    /// The cap is fixed from accept; trickling bytes does not extend it,
    /// and no idle timeout (here: none at all) softens it.
    #[tokio::test]
    async fn unauthenticated_connection_is_cut_at_the_hard_cap() {
        let cap = Duration::from_millis(500);
        let s = server_with(opts().idle_timeout(None).auth_timeout(cap));
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        let start = Instant::now();
        // Half an AUTH header, a byte at a time: never a complete frame.
        for b in [Op::Auth as u8, 1] {
            tokio::time::sleep(cap / 4).await;
            c.write_all(&[b]).await.unwrap();
        }
        let rest = until_closed(&mut c, cap * 4).await;
        assert!(rest.is_empty(), "no reply to an incomplete frame");
        assert!(
            start.elapsed() >= cap - Duration::from_millis(50),
            "cut early"
        );
    }

    /// Connections that come and go leave stale entries in a worker's
    /// timer heap until it is rebuilt; a connection whose deadline was set
    /// as the heap was rebuilt must still be cut at it.
    #[tokio::test]
    async fn deadlines_survive_a_timer_rebuild() {
        let cap = Duration::from_millis(500);
        let s = server_with(opts().idle_timeout(None).auth_timeout(cap));
        let mut kept = Vec::new();
        // Each sends a first byte, or the listener would not hand it over
        // yet (`TCP_DEFER_ACCEPT`).
        let open = || async {
            let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
            c.write_all(&[Op::Auth as u8]).await.unwrap();
            c
        };
        for _ in 0..3 {
            for _ in 0..8 {
                drop(open().await);
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            for _ in 0..4 {
                kept.push(open().await);
            }
        }
        for mut c in kept {
            until_closed(&mut c, cap * 4).await;
        }
    }

    #[tokio::test]
    async fn idle_connection_is_closed_after_the_timeout() {
        let s = server_with(opts().idle_timeout(Some(Duration::from_millis(200))));
        let mut c = connect(&s).await;
        let start = Instant::now();
        let rest = until_closed(&mut c, Duration::from_secs(5)).await;
        assert!(rest.is_empty());
        assert!(start.elapsed() >= Duration::from_millis(150), "not before");
    }

    /// Input moves the idle deadline: a connection that keeps sending is
    /// not closed, however long it lives.
    #[tokio::test]
    async fn activity_keeps_a_connection_open() {
        let s = server_with(opts().idle_timeout(Some(Duration::from_millis(300))));
        let mut c = connect(&s).await;
        for _ in 0..8 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            send(&mut c, Op::Ping, b"").await;
            assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        }
    }

    #[tokio::test]
    async fn connections_over_the_limit_wait_for_a_slot() {
        let s = server_with(opts().max_connections(NonZeroUsize::MIN));
        let addr = s.local_addr();
        let first = connect(&s).await;
        assert_eq!(s.open_connections(), 1);
        // The second lands in the backlog: connected, but nobody answers.
        let mut second = TcpStream::connect(addr).await.unwrap();
        send(&mut second, Op::Auth, b"t").await;
        let mut hdr = [0u8; wire::HEADER_LEN];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), second.read_exact(&mut hdr))
                .await
                .is_err(),
            "served while the limit is reached"
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(5), second.read_exact(&mut hdr))
            .await
            .expect("served once a slot frees up")
            .unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::Ok as u8);
        assert_eq!(s.open_connections(), 1);
    }

    /// A peer that connects and sends nothing is not accepted yet
    /// (`TCP_DEFER_ACCEPT`), so it takes no slot from one that speaks.
    #[tokio::test]
    async fn a_silent_connection_takes_no_slot() {
        let s = server_with(opts().max_connections(NonZeroUsize::MIN));
        let addr = s.local_addr();
        let _silent = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(s.open_connections(), 0);
        let mut c = TcpStream::connect(addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), auth(&mut c))
            .await
            .expect("served beside the silent one");
    }

    #[tokio::test]
    async fn tls_connection_authenticates_and_serves() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let opts = opts().tls(Some(crate::tls::testing::server()));
        let s = serve(&cache, opts);
        assert!(s.is_tls());
        let addr = s.local_addr();
        let mut c = connect_tls(&s).await;
        // Post-quantum, and not P-384, which costs twice as much.
        let kx = c.get_ref().1.negotiated_key_exchange_group();
        assert_eq!(kx.unwrap().name(), rustls::NamedGroup::X25519MLKEM768);
        send(&mut c, Op::Auth, b"t").await;
        // A TLS stream may keep the last records of a write until it is
        // flushed (see `FrameWriter::flush`).
        c.flush().await.unwrap();
        assert_eq!(reply(&mut c).await.0, Status::Ok);
        send(&mut c, Op::Del, b"k").await;
        c.flush().await.unwrap();
        assert_eq!(reply(&mut c).await, (Status::NotFound, vec![]));
        // Pipelined, and a value larger than a TLS record, both ways.
        let big = vec![5u8; 100 << 10];
        let set = wire::encode_set(b"big", &big);
        let mut req = Vec::new();
        frame(&mut req, Op::Set as u8, &set);
        for _ in 0..3 {
            frame(&mut req, Op::Get as u8, b"big");
        }
        c.write_all(&req).await.unwrap();
        c.flush().await.unwrap();
        assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        for _ in 0..3 {
            assert!(reply(&mut c).await == (Status::Ok, big.clone()));
        }
        // A plain-text peer is not a TLS client: closed without a reply.
        let mut plain = TcpStream::connect(addr).await.unwrap();
        send(&mut plain, Op::Auth, b"t").await;
        let rest = until_closed(&mut plain, Duration::from_secs(5)).await;
        // At most a TLS alert record (content type 21), never a frame.
        assert!(rest.is_empty() || rest[0] == 0x15, "{rest:?}");
    }

    /// Complete a TLS handshake with `addr` on a blocking socket, then send
    /// the records of `plain` followed by whatever `then` adds, in one
    /// write, and read until the server closes.
    async fn tls_raw(
        addr: SocketAddr,
        plain: Vec<u8>,
        then: impl FnOnce(&mut rustls::ClientConnection, &mut Vec<u8>) + Send + 'static,
    ) {
        use std::io::{Read, Write};
        let (connector, name) = crate::tls::testing::client();
        let config = connector.config().clone();
        tokio::task::spawn_blocking(move || {
            let mut tcp = std::net::TcpStream::connect(addr).unwrap();
            let mut tls = rustls::ClientConnection::new(config, name).unwrap();
            while tls.is_handshaking() {
                tls.complete_io(&mut tcp).unwrap();
            }
            tls.writer().write_all(&plain).unwrap();
            let mut raw = Vec::new();
            while tls.wants_write() {
                tls.write_tls(&mut raw).unwrap();
            }
            then(&mut tls, &mut raw);
            tcp.write_all(&raw).unwrap();
            tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut rest = Vec::new();
            let _ = tcp.read_to_end(&mut rest);
        })
        .await
        .unwrap();
    }

    /// Every worker of `s` still completes handshakes and answers.
    async fn tls_serves_on(s: &Running) {
        for _ in 0..16 {
            let mut c = tokio::time::timeout(Duration::from_secs(2), connect_tls(s))
                .await
                .expect("handshake served");
            send(&mut c, Op::Auth, b"t").await;
            c.flush().await.unwrap();
            let answer = tokio::time::timeout(Duration::from_secs(2), reply(&mut c))
                .await
                .expect("answered");
            assert_eq!(answer.0, Status::Ok);
        }
    }

    /// A large answer is encrypted a part at a time, each once the last is
    /// sent: a TLS peer that asks for a large value holds a bounded
    /// ciphertext buffer, not a copy of the whole answer (a peer that does
    /// not read would otherwise pin one per request).
    #[tokio::test]
    async fn a_large_tls_answer_is_encrypted_in_parts() {
        let cache = Arc::new(Cache::for_tests(64 << 20, 1));
        let opts = opts().tls(Some(crate::tls::testing::server()));
        let workers = opts.workers.clone();
        let s = serve(&cache, opts);
        let mut c = connect_tls(&s).await;
        let big: Vec<u8> = (0..4u32 << 20).map(|i| (i % 251) as u8).collect();
        let set = wire::encode_set(b"k", &big);
        let mut req = Vec::new();
        frame(&mut req, Op::Auth as u8, b"t");
        frame(&mut req, Op::Set as u8, &set);
        for _ in 0..2 {
            req.extend_from_slice(&wire::encode_header(Op::Get as u8, 1));
            req.push(b'k');
        }
        c.write_all(&req).await.unwrap();
        // Without it, the request's last records can stay in the client's
        // TLS stream when the socket is full, and the server waits for them.
        c.flush().await.unwrap();
        assert_eq!(reply(&mut c).await.0, Status::Ok);
        assert_eq!(reply(&mut c).await, (Status::Ok, vec![]));
        for _ in 0..2 {
            assert!(reply(&mut c).await == (Status::Ok, big.clone()));
        }
        let peak = workers.probe().tls_out_peak.load(Ordering::Relaxed);
        assert!(peak <= 64 << 10, "ciphertext buffer grew to {peak} bytes");
    }

    /// A record that fails to decrypt, after records whose requests were
    /// answered in the same receive: the alert goes out, the connection
    /// closes, and the worker serves on.
    #[tokio::test]
    async fn a_bad_record_after_answered_ones_closes_only_its_connection() {
        let s = server_with(opts().tls(Some(crate::tls::testing::server())));
        // AUTH, then a SET of 10 KiB: records that end past rustls's first
        // 4 KiB read, then garbage claiming to be a record.
        let set = wire::encode_set(b"k", &[1u8; 10 << 10]);
        let mut plain = Vec::new();
        frame(&mut plain, Op::Auth as u8, b"t");
        frame(&mut plain, Op::Set as u8, &set);
        tls_raw(s.local_addr(), plain, |_, raw| {
            raw.extend_from_slice(&[0x17, 0x03, 0x03, 0x10, 0x00]);
            raw.extend_from_slice(&[0x55; 0x1000]);
        })
        .await;
        tls_serves_on(&s).await;
    }

    /// Bytes after the peer's `close_notify`, in the same receive, are
    /// dropped: rustls takes nothing after it.
    #[tokio::test]
    async fn input_after_close_notify_is_dropped() {
        let s = server_with(opts().tls(Some(crate::tls::testing::server())));
        let mut plain = Vec::new();
        frame(&mut plain, Op::Auth as u8, b"t");
        tls_raw(s.local_addr(), plain, |tls, raw| {
            tls.send_close_notify();
            while tls.wants_write() {
                tls.write_tls(raw).unwrap();
            }
            // More than rustls reads at once, so some is left to offer it.
            raw.extend_from_slice(&[0x17; 10 << 10]);
        })
        .await;
        tls_serves_on(&s).await;
    }

    /// The handshake is under the AUTH cap: a peer that opens a socket to
    /// a TLS listener and never finishes its ClientHello is cut at the
    /// deadline.
    #[tokio::test]
    async fn unfinished_tls_handshake_is_cut_at_the_hard_cap() {
        let cap = Duration::from_millis(500);
        let s = server_with(
            opts()
                .idle_timeout(None)
                .auth_timeout(cap)
                .tls(Some(crate::tls::testing::server())),
        );
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        // The first byte of a handshake record: the connection is handed
        // over (`TCP_DEFER_ACCEPT`), and the handshake waits for the rest.
        c.write_all(&[0x16]).await.unwrap();
        let start = Instant::now();
        let rest = until_closed(&mut c, cap * 4).await;
        assert!(rest.is_empty());
        assert!(
            start.elapsed() >= cap - Duration::from_millis(50),
            "cut early"
        );
    }

    #[test]
    fn oversized_response_is_refused() {
        let cache = Cache::for_tests(256 << 20, 1);
        let v = vec![0u8; MAX_RESPONSE / 2];
        cache.set(b"a", &v).unwrap();
        cache.set(b"b", &v).unwrap();
        cache.set(b"c", b"v").unwrap();
        let mut b = wire::BatchEncoder::new();
        b.get(b"a");
        b.del(b"c");
        b.get(b"b");
        b.get(b"c");
        let replies = run_batch(&cache, b);
        // The value that does not fit is refused on its own; the rest run
        // and answer as usual.
        assert_eq!(
            statuses(&replies),
            [Status::Ok, Status::Ok, Status::TooLarge, Status::NotFound]
        );
        assert_eq!(replies[0].1.len(), v.len());
        assert!(cache.get(b"c").is_none());
    }

    /// A GETDEL whose value would take the batch reply over the limit
    /// leaves its key where it is: nothing is deleted unseen.
    #[test]
    fn batch_getdel_keeps_what_does_not_fit() {
        // Room for every value below in one shard (512 MiB each), whatever
        // shards the hash seed puts them in: no eviction may stand in for
        // a key kept.
        let cache = Cache::for_tests(1 << 30, 2);
        let v = vec![1u8; MAX_RESPONSE / 2];
        for k in [&b"a"[..], b"b", b"c"] {
            cache.set(k, &v).unwrap();
        }
        cache.set(b"s", b"small").unwrap();
        let mut b = wire::BatchEncoder::new();
        b.getdel(b"a");
        b.getdel(b"b");
        b.getdel(b"s");
        b.getdel(b"none");
        b.get(b"c");
        b.getdel(b"c");
        let replies = run_batch(&cache, b);
        assert_eq!(
            statuses(&replies),
            [
                Status::Ok,
                Status::TooLarge,
                Status::Ok,
                Status::NotFound,
                Status::TooLarge,
                Status::TooLarge,
            ]
        );
        assert_eq!(replies[0].1.len(), v.len());
        assert_eq!(&replies[2].1[..], b"small");
        assert!(!replies[1].1.is_empty(), "a refusal says why");
        assert!(cache.get(b"a").is_none());
        assert_eq!(cache.get(b"b").unwrap().value().len(), v.len(), "kept");
        assert_eq!(cache.get(b"c").unwrap().value().len(), v.len(), "kept");
        assert!(cache.get(b"s").is_none());

        // A reply filled to the brim still has a header for every item.
        // Exactly what is left once the count and 41 headers are counted.
        let w = vec![2u8; MAX_RESPONSE - 4 - 41 * HEADER_LEN];
        cache.set(b"w", &w).unwrap();
        let mut b = wire::BatchEncoder::new();
        b.get(b"w");
        for _ in 0..20 {
            b.getdel(b"b");
            b.push(42, b"x");
        }
        let (st, body) = call(&cache, Op::Batch as u8, b.finish());
        assert_eq!(st, Status::Ok);
        assert_eq!(body.len(), MAX_RESPONSE, "filled exactly");
        let replies = wire::decode_replies(body).unwrap();
        assert_eq!(replies.len(), 41);
        assert_eq!(replies[0].1.len(), w.len());
        for (i, (s, _)) in replies.iter().enumerate().skip(1) {
            let want = if i % 2 == 1 {
                Status::TooLarge
            } else {
                Status::UnknownOp
            };
            assert_eq!(Status::from_u8(*s), Some(want), "item {i}");
            assert!(replies[i].1.is_empty(), "no room for a message");
        }
        assert!(cache.get(b"b").is_some());
    }

    /// A LEASEGET at the end of a full batch takes no lease when its token
    /// would not fit: the reply stays within the limit, the GETDEL before it
    /// keeps its value, and the key is free for the next reader.
    #[test]
    fn batch_leaseget_without_room_takes_no_lease() {
        let cache = Cache::for_tests(256 << 20, 2);
        cache.set(b"gd", b"precious").unwrap();
        // GETDEL gd answers 5 + 8 bytes; what is left after `w` and the
        // LEASEGET's header is 7 bytes, short of a token.
        let w = vec![1u8; MAX_RESPONSE - 4 - 3 * HEADER_LEN - 8 - 7];
        cache.set(b"w", &w).unwrap();
        let mut b = wire::BatchEncoder::new();
        b.getdel(b"gd");
        b.get(b"w");
        b.push(Op::LeaseGet as u8, &wire::encode_lease_get(b"c", 60_000));
        let replies = run_batch(&cache, b);
        assert_eq!(replies.len(), 3);
        assert_eq!(&replies[0].1[..], b"precious");
        assert_eq!(replies[1].1.len(), w.len());
        assert_eq!(replies[2].0, Status::TooLarge);
        // No lease was taken: the next reader wins one.
        let g = epoch::pin();
        assert!(matches!(
            cache.lease_get_in(b"c", 60_000, &g),
            oxicache_core::Leased::Won(_)
        ));
    }

    /// A refusal's message takes bytes of the reply too: a GETDEL in a
    /// later chunk of the cache's run (`WRITE_RUN` keys) that would fit
    /// only without that message is kept, not taken and then lost with a
    /// reply over the limit.
    #[test]
    fn batch_getdel_counts_refusal_messages_across_chunks() {
        let cache = Cache::for_tests(256 << 20, 2);
        // 33 items: the last is in the second chunk of 32.
        let room = MAX_RESPONSE - 4 - 33 * HEADER_LEN;
        let tail = 1000;
        cache.set(b"a", &vec![1u8; room - tail]).unwrap();
        cache.set(b"b", &vec![2u8; 2 * tail]).unwrap();
        cache.set(b"c", &vec![3u8; tail]).unwrap();
        let mut b = wire::BatchEncoder::new();
        b.getdel(b"a");
        b.getdel(b"b");
        for i in 0..30u8 {
            b.getdel(&[b'm', i]);
        }
        b.getdel(b"c");
        let replies = run_batch(&cache, b);
        assert_eq!(replies.len(), 33);
        assert_eq!(replies[0].0, Status::Ok);
        assert_eq!(replies[0].1.len(), room - tail);
        assert_eq!(replies[1].0, Status::TooLarge);
        assert!(!replies[1].1.is_empty(), "a refusal says why");
        for (s, _) in &replies[2..32] {
            assert_eq!(*s, Status::NotFound);
        }
        assert_eq!(replies[32].0, Status::TooLarge);
        // Only what was returned is gone.
        assert!(cache.get(b"a").is_none());
        assert_eq!(cache.get(b"b").unwrap().value().len(), 2 * tail, "kept");
        assert_eq!(cache.get(b"c").unwrap().value().len(), tail, "kept");
    }

    /// A connection past its AUTH.
    fn authed(cache: &Arc<Cache>) -> FramedConn {
        let shared = Shared::new(cache.clone(), opts()).unwrap();
        let permit = shared.limit.acquire(|| unreachable!("a free slot"));
        FramedConn {
            slot: permit.unwrap().into_slot(shared.clone()),
            authed: true,
            max_frame: MAX_FRAME,
            auth_deadline: Instant::now(),
        }
    }

    /// Any frames that arrive together are answered as they are one by one,
    /// whatever ops follow each other on whatever keys, and wherever the
    /// input is cut; and no more of them are served than fit [`MAX_OUT`].
    #[test]
    fn frames_that_arrive_together_answer_as_alone() {
        let mut x = 1u64;
        let mut below = |n: usize| {
            x = x
                .wrapping_mul(0x5851_F42D_4C95_7F2D)
                .wrapping_add(0x1405_7B7E_F767_814F);
            (x >> 33) as usize % n
        };
        for round in 0..90 {
            let caches = [0, 1].map(|_| Arc::new(Cache::for_tests(64 << 20, 2)));
            // Rounds of GETs mostly, of writes mostly, and of all alike.
            let bias = round % 3;
            let big = if round % 10 == 9 { MAX_OUT / 5 } else { 2_000 };
            let mut input = Vec::new();
            let mut ends = Vec::new();
            for i in 0..below(120) as i64 {
                let key = format!("key{}", below(6));
                let k = key.as_bytes();
                let v = vec![i as u8; below(big)];
                let (op, body) = match (bias, below(20)) {
                    (0, 0..16) | (_, 0..4) => (Op::Get, k.to_vec()),
                    (1, 4..14) | (_, 4..6) => (Op::Set, wire::encode_set(k, &v).to_vec()),
                    (_, 6) => (Op::SetEx, wire::encode_set_ex(k, &v, 60_000).to_vec()),
                    (_, 7) => (Op::Set, b"\xff".to_vec()),
                    (_, 8..10) => (Op::Del, k.to_vec()),
                    (_, 10..12) => (Op::GetDel, k.to_vec()),
                    (_, 12) => (Op::Incr, wire::encode_incr(k, i, 0).to_vec()),
                    (_, 13) => (Op::Expire, wire::encode_expire(k, 0).to_vec()),
                    (_, 14) => (Op::Persist, k.to_vec()),
                    (_, 15) => (Op::Ping, k.to_vec()),
                    (_, 16) => (Op::Auth, k.to_vec()),
                    (_, 17) => (Op::Get, Vec::new()),
                    (_, 18) => (Op::Add, wire::encode_set_xf(k, &v, 0, 0).to_vec()),
                    _ => (Op::Batch, b"\x01\0\0\0".to_vec()),
                };
                // Some with an op there is not.
                let op = if below(50) == 0 { 200 } else { op as u8 };
                frame(&mut input, op, &body);
                ends.push(input.len());
            }
            if below(4) == 0 {
                frame(&mut input, Op::Get as u8, &[0; 9]);
                input.pop();
            }

            let guard = epoch::pin();
            let answers = |out: &mut FrameWriter| {
                let all: Vec<u8> = out.slices().flatten().copied().collect();
                out.advance(out.len());
                all
            };
            let mut out = FrameWriter::new();
            let mut alone = authed(&caches[0]);
            let mut want = Vec::new();
            let mut start = 0;
            for &end in &ends {
                let served = alone.serve(&input[start..end], &mut out, &guard);
                assert_eq!(served, (end - start, Next::Read));
                want.push(answers(&mut out));
                start = end;
            }

            let mut together = authed(&caches[1]);
            let (mut at, mut arrived, mut served) = (0, 0, 0);
            while arrived < input.len() {
                arrived += 1 + below(2 * input.len()).min(input.len() - arrived - 1);
                loop {
                    let (n, next) = together.serve(&input[at..arrived], &mut out, &guard);
                    at += n;
                    let got = answers(&mut out);
                    let first = served;
                    while served < ends.len() && ends[served] <= at {
                        served += 1;
                    }
                    assert!(
                        got == want[first..served].concat(),
                        "round {round}, from {first}"
                    );
                    // A run of SETs is let finish.
                    let most = MAX_OUT + big + WRITE_RUN * HEADER_LEN;
                    assert!(got.len() < most, "{} queued", got.len());
                    match next {
                        Next::Full => assert!(got.len() >= MAX_OUT),
                        _ => break assert_eq!(next, Next::Read),
                    }
                }
            }
            assert_eq!(served, ends.len());
        }
    }

    /// Pipelined GETDELs gathered into a run stop where the output reaches
    /// `MAX_OUT`, as frames served one by one would: the frames after it
    /// are left unread, their keys in place.
    #[test]
    fn pipelined_getdel_run_stops_at_the_output_limit() {
        let cache = Cache::for_tests(64 << 20, 4);
        let v = vec![3u8; MAX_OUT / 2 + 1];
        let keys: Vec<[u8; 1]> = (0..6u8).map(|i| [i]).collect();
        for k in &keys {
            cache.set(k, &v).unwrap();
        }
        let mut rest = Vec::new();
        for k in &keys[1..] {
            frame(&mut rest, Op::GetDel as u8, k);
        }
        let mut out = FrameWriter::new();
        let effects = Effects::default();
        let used = writes(
            Op::GetDel as u8,
            &keys[0],
            &rest,
            MAX_FRAME,
            &cache,
            &effects,
            &mut out,
        )
        .unwrap();
        // Two answered (the second starts below the limit and ends past
        // it): one frame of `rest` consumed.
        assert_eq!(used, HEADER_LEN + 1);
        assert_eq!(out.len(), 2 * (HEADER_LEN + v.len()));
        assert!(cache.get(&keys[0]).is_none() && cache.get(&keys[1]).is_none());
        assert!(keys[2..].iter().all(|k| cache.get(k).is_some()));

        // Small values: the whole run, as before.
        let mut rest = Vec::new();
        for i in 0..20u32 {
            cache.set(&i.to_be_bytes(), b"v").unwrap();
            if i > 0 {
                rest.extend_from_slice(&wire::encode_header(Op::GetDel as u8, 4));
                rest.extend_from_slice(&i.to_be_bytes());
            }
        }
        let mut out = FrameWriter::new();
        let used = writes(
            Op::GetDel as u8,
            &0u32.to_be_bytes(),
            &rest,
            MAX_FRAME,
            &cache,
            &effects,
            &mut out,
        )
        .unwrap();
        assert_eq!(used, rest.len());
        assert_eq!(out.len(), 20 * (HEADER_LEN + 1));
    }
}
