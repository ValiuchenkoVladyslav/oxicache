//! TCP client for oxicache. A [`Cluster`] spreads the keyspace over one or
//! more servers, each key's picked by consistent hashing. It is cheap to
//! clone, and pipelines calls from any number of tasks onto one connection
//! per server, authenticated with a token. Keys are
//! bytes; values are any serde type stored as MessagePack (`rmp-serde`,
//! structs as maps, the same encoding as the TypeScript client, so each can
//! read the other's values). `get` decodes into the type the caller names;
//! there is no byte-level value API.
//!
//! ```ignore
//! let c = Cluster::connect(["10.0.0.1:4433"], "s3cret").await?;
//! c.set("user:7", &user).await?;
//! let user = c.get::<User>("user:7").await?;          // Option<User>
//! let gone = c.del("user:7").await?;                  // bool
//! let job = c.getdel::<Job>("job:3").await?;          // Option<Job>, and it is gone
//! c.set("session:9", &token).ex(Duration::from_secs(1800)).await?; // gone in 30 min
//! // Stored only if the key is missing: of racing callers, one gets `true`.
//! let locked = c.set("lock:7", &me).ex(Duration::from_secs(30)).if_absent().await?;
//! // Gone in an hour, and refreshed by some reader a little before that.
//! c.set("page:/", &html).ex(Duration::from_secs(3600)).early(Duration::from_secs(2)).await?;
//! // Its TTL changed, taken off, read back; the value stays (memcached's touch).
//! let cached = c.expire("session:9", Duration::from_secs(3600)).await?; // bool
//! c.persist("session:9").await?;
//! let left = c.ttl("session:9").await?;               // Option<Expiry>
//! let views = c.incr("views:7", 1).await?;            // i64, the sum
//! let seats = c.decr("seats:7", 1).await?;            // i64, the difference
//!
//! // Any number of gets, sets and dels in one round trip, answered in order.
//! let mut b = Batch::new();
//! let user = b.get::<User>("user:7");
//! let hits = b.get::<u64>("hits:7");
//! b.set("seen:7", true)?;
//! b.set_ex("lock:7", 1, Duration::from_millis(500))?;
//! let out = c.batch(b).await?;
//! let (user, hits) = (out.get(user)?, out.get(hits)?);  // Option<User>, Option<u64>
//! ```
//!
//! `get` and `set` hand back a [`Get`] and a [`Set`]: builders whose
//! options (`.ex`, `.early`, `.lease`) are methods checked when it compiles
//! and that send when awaited; see [`cmd`].
//!
//! A [`Batch`] hands out a typed [`Slot`] per item; the [`Outcome`] answers
//! each slot as the standalone call would (`Option<V>` for a get, `()` for
//! a set, `bool` for a del, an add, an expire or a persist, `Option<V>` for
//! a getdel, `Option<Expiry>` for a ttl, `i64` for an incr or a decr) or with that item's
//! own error, so one refused
//! item does not hide the others.
//!
//! [`Builder::compress_above`] has values longer than a threshold stored
//! LZ4-compressed. Compressed values are recognised and read by every
//! client, whatever its own threshold, or none.
//!
//! The server closes a connection silent for its idle timeout (300 s by
//! default), so a client that has sent nothing for
//! [`KEEPALIVE`](oxicache_wire::KEEPALIVE) (100 s) pings on its own.
//!
//! A connection that calls wait on and that brings nothing for 5 s
//! ([`Tcp::silence`]) is taken for lost: a machine that lost its power or its
//! network does not hang up.
//!
//! A lost connection (server idle timeout or restart, or the network) is
//! reconnected lazily by the next call, which re-authenticates and re-issues
//! the in-flight calls once: every call not yet written, and the reads (get,
//! ttl, ping) that were. A set, add, del, getdel, expire, persist, incr, decr, lease get or
//! set, or batch that may have
//! reached the server fails with [`Error::Closed`] instead, since repeating it could change its
//! answer (a del that removed the key would report it absent) or undo a
//! newer write. A connect that takes longer than 5 s (for each address the host has, and for the
//! TLS handshake) has failed. Failed attempts back off from 100 ms to 5 s. A refused token
//! or a server that does not speak the protocol is permanent: every call to
//! that server fails with that error (until discovery replaces it). Status, encoding and decoding
//! errors are the call's alone; the connection stays.
//!
//! A server that cannot be reached is not asked for anything until a ping finds
//! it back ([`Failover`]). Another zone answers for its keys, and what it missed
//! is deleted in every zone before it is used again; see [`Cluster`]. The servers
//! are a list, or what a DNS name answers ([`Cluster::discover`]): SRV records
//! ([`Dns`], `srv` with the `dns` feature) or addresses.
//!
//! [`Cluster::builder`] has the settings: those of the cluster are its
//! methods, and those of each server's connection, such as [`Tls`] for one
//! started with `OXICACHE_TLS_CERT`, are the [`Tcp`] it is given per server.
//!
//! The `tracing` feature (off by default) emits connection-lifecycle events
//! under the `oxicache_client` target: connects at DEBUG, reconnects at INFO,
//! failed attempts and their backoff at WARN, fatal errors at ERROR,
//! keepalive pings at TRACE. A cluster's DNS lookups that fail are WARN, and
//! the servers they add or remove INFO. Requests are never traced.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::io::{BUF, FrameReader, FrameWriter};
use oxicache_wire::{self as wire, Identity, MAX_FRAME, Op};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;

mod cluster;
pub mod cmd;
mod dns;
mod lz4;
mod missed;
mod ring;
mod route;

pub use cluster::{Builder, Cluster, Confirm, Failover, Servers};
pub use cmd::{Bucket, Get, Incr, Set, TakeTokens, Tokens};
pub use dns::Dns;
pub use oxicache_wire::{DecodeError, Status};
pub use rustls;
pub use rustls_pki_types::ServerName;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("connection closed")]
    Closed,
    #[error("server returned {status:?}: {message}")]
    Status { status: Status, message: String },
    #[error("invalid status byte {0}")]
    InvalidStatus(u8),
    #[error("decode: {0}")]
    Decode(#[from] wire::DecodeError),
    #[error("response of {0} bytes exceeds the client limit of {MAX_FRAME}")]
    ResponseTooLarge(usize),
    /// Refused before sending: the server would refuse it and close the
    /// connection, failing every other call on it.
    #[error("request of {0} bytes exceeds the limit of {MAX_FRAME}")]
    RequestTooLarge(usize),
    #[error("serialize: {0}")]
    Serialize(#[from] rmp_serde::encode::Error),
    #[error("deserialize: {0}")]
    Deserialize(#[from] rmp_serde::decode::Error),
    #[error("decompress: {0}")]
    Decompress(#[from] lz4_flex::block::DecompressError),
    #[error("compressed value of {0} bytes exceeds the client limit of {MAX_FRAME}")]
    DecompressedTooLarge(usize),
    #[error("server answered {got} items for a batch of {expected}")]
    Count { expected: usize, got: usize },
    #[error("{0} items in one batch exceeds the limit of {limit}", limit = wire::MAX_ITEMS)]
    TooManyItems(usize),
    /// A server was refused for who it says it is: it gives no name and zone
    /// (its version is older than this client), or another one goes by the
    /// same name.
    #[error("{0}")]
    Identity(String),
    /// Refused before sending: a take is one step on one server, and only a
    /// [`route`](TakeTokens::route) keeps its buckets together.
    #[error("taking from {0} buckets at once in a zone of several servers needs a route")]
    NoRoute(usize),
    /// Fewer zones than [`Builder::confirm`] asks for have confirmed a write or
    /// delete. It was made in those that did, and can be asked for again.
    #[error("not confirmed by {}", .0.join(", "))]
    Unconfirmed(
        /// The zones that did not confirm it, by name, and the address of any
        /// server that never said which zone it is in.
        Vec<String>,
    ),
    #[error("reading {}: {source}", path.display())]
    Pem {
        path: std::path::PathBuf,
        source: rustls_pki_types::pem::Error,
    },
    #[error("tls: {0}")]
    Tls(#[from] rustls::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// How long each step of a connect may take: looking the host up, reaching
/// an address, the TLS handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a connection that calls wait on may bring nothing, unless
/// [`Tcp::silence`] says otherwise.
const SILENCE: Duration = Duration::from_secs(5);

/// The slowest link a request is given the time for, in bytes a second.
const SLOWEST: usize = 128 << 10;

/// `step` of a connect, held to [`CONNECT_TIMEOUT`].
async fn in_time<T>(step: impl Future<Output = std::io::Result<T>>) -> std::io::Result<T> {
    tokio::time::timeout(CONNECT_TIMEOUT, step)
        .await
        .unwrap_or_else(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("connecting took longer than {CONNECT_TIMEOUT:?}"),
            ))
        })
}

/// Wait before the second reconnect attempt in a row; the first is immediate.
const BACKOFF_MIN: Duration = Duration::from_millis(100);
/// Every failed attempt doubles the wait, up to this.
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// What a caller waits for: the response as the reader hands it over (`Ok`
/// and `NotFound` with their body, any other status already turned into the
/// error it means), or the body of a request the writer gave up on unsent.
enum Answered {
    Reply(Result<(Status, Bytes)>),
    Unsent(Body),
}
type Answer = oneshot::Sender<Answered>;

/// A request the connection lost before writing it, with its body if it
/// came back (it does unless the writer died outright).
struct Unsent(Option<Body>);
type Request = (Op, Body, Answer);
/// What the writer tells the reader it wrote: whom to answer, and how long
/// the body was.
type Written = (Answer, usize);

thread_local! {
    /// Where [`Cluster::set`] serialises a body before copying it out.
    static SCRATCH: std::cell::RefCell<BytesMut> = std::cell::RefCell::new(BytesMut::new());
}

/// The most of [`SCRATCH`] a thread keeps between bodies.
const SCRATCH_KEPT: usize = 64 << 10;

/// Bodies up to this long ride inline in the request: a key, mostly. A
/// request is then 64 bytes in the writer's queue.
const INLINE: usize = 46;

/// A request body on its way to the writer: a short one (a GET's or a DEL's
/// key) inline, so sending it allocates nothing and keeping a copy for a
/// retry is a copy of the request; anything longer shared.
#[derive(Clone)]
enum Body {
    Inline { len: u8, buf: [u8; INLINE] },
    Shared(Bytes),
}

impl Body {
    fn copy(b: &[u8]) -> Self {
        if b.len() <= INLINE {
            let mut buf = [0; INLINE];
            buf[..b.len()].copy_from_slice(b);
            Self::Inline {
                len: b.len() as u8,
                buf,
            }
        } else {
            Self::Shared(Bytes::copy_from_slice(b))
        }
    }
}

impl std::ops::Deref for Body {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => &buf[..*len as usize],
            Self::Shared(b) => b,
        }
    }
}

impl From<Bytes> for Body {
    fn from(b: Bytes) -> Self {
        Self::Shared(b)
    }
}

/// How to connect to one server of a cluster: what a [`Cluster::builder`] is
/// given for each. The TypeScript client's `tcp` options.
#[derive(Clone, Debug)]
pub struct Tcp {
    token: Token,
    tls: Option<Tls>,
    keepalive: Duration,
    silence: Duration,
}

/// The shared secret, kept out of debug output.
#[derive(Clone)]
struct Token(Bytes);

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("..")
    }
}

impl Tcp {
    /// A plain connection, authenticated with `token`.
    pub fn new(token: impl AsRef<[u8]>) -> Self {
        Self {
            token: Token(Bytes::copy_from_slice(token.as_ref())),
            tls: None,
            keepalive: wire::KEEPALIVE,
            silence: SILENCE,
        }
    }

    /// Speak TLS, for a server started with `OXICACHE_TLS_CERT`. Every
    /// reconnect repeats the handshake.
    #[must_use]
    pub fn tls(mut self, tls: Tls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Ping after this long without a write (100 s by default), so that the
    /// server's idle timeout does not close the connection.
    ///
    /// Panics if `interval` is zero, which would ping non-stop.
    #[must_use]
    pub fn keepalive(mut self, interval: Duration) -> Self {
        assert!(!interval.is_zero(), "a zero keepalive would ping non-stop");
        // A year: one that no clock can add would be a panic.
        self.keepalive = interval.min(Duration::from_secs(365 * 24 * 60 * 60));
        self
    }

    /// Take the connection for lost when calls wait on it and it brings
    /// nothing for this long (5 s by default), so that the calls to a server
    /// that is gone without a word fail and go elsewhere. A large request is
    /// given a second more for each 128 KiB, to get there on a slow link.
    ///
    /// This is not a timeout for calls: one that is answered late because
    /// others are answered before it is not cut short.
    ///
    /// Panics if `limit` is zero, which would give no server the time to
    /// answer.
    #[must_use]
    pub fn silence(mut self, limit: Duration) -> Self {
        assert!(!limit.is_zero(), "no server answers in zero time");
        self.silence = limit;
        self
    }
}

/// How to speak TLS to a server: what its certificate must chain to
/// and the name (DNS or IP) it must be issued for, which is the host
/// connected to unless [`server_name`](Self::server_name) gives another. Build one with
/// [`Tls::trusting`] for a private CA, or fill the fields with any
/// [`rustls::ClientConfig`] (system roots, client certificates, …).
#[derive(Clone)]
pub struct Tls {
    /// `None` for the host connected to.
    pub server_name: Option<ServerName<'static>>,
    pub config: Arc<rustls::ClientConfig>,
}

impl Tls {
    /// Trust the CA certificates in the PEM file `ca`, one at least. TLS 1.3
    /// only, like the server.
    pub fn trusting(ca: &Path) -> Result<Self> {
        use rustls_pki_types::CertificateDer;
        use rustls_pki_types::pem::PemObject;
        let read = |source| Error::Pem {
            path: ca.to_path_buf(),
            source,
        };
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(ca).map_err(read)? {
            roots.add(cert.map_err(read)?)?;
        }
        // Not left for the handshake, which would blame the server's certificate.
        if roots.is_empty() {
            return Err(read(rustls_pki_types::pem::Error::NoItemsFound));
        }
        // rustls 0.23.48 deprecates ring for lacking post-quantum key exchange;
        // kept until ring is replaced on purpose.
        #[allow(deprecated)]
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self {
            server_name: None,
            config: Arc::new(config),
        })
    }

    /// Require the certificate to be issued for `name` rather than for the
    /// host connected to.
    #[must_use]
    pub fn server_name(mut self, name: ServerName<'static>) -> Self {
        self.server_name = Some(name);
        self
    }
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

/// Where a client connects. A [`Cluster`] server may be at a host name, as
/// `host:port`: that one is looked up again on every (re)connect, so a name
/// whose address changes is followed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Addr {
    Ip(SocketAddr),
    Name(Box<str>),
    /// The path of a Unix socket.
    #[cfg(unix)]
    Unix(Box<str>),
}

/// A connected socket.
enum Socket {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl Addr {
    /// Read `host:port`, or the absolute path of a Unix socket; `None` if it
    /// is neither. An IPv6 address without brackets is not: its last group
    /// could be the port.
    pub(crate) fn parse(s: &str) -> Option<Self> {
        if s.starts_with('/') {
            #[cfg(unix)]
            return Some(Self::Unix(s.into()));
            #[cfg(not(unix))]
            return None;
        }
        if let Ok(addr) = s.parse() {
            return Some(Self::Ip(addr));
        }
        let (host, port) = s.rsplit_once(':')?;
        port.parse::<u16>().ok()?;
        (!host.is_empty() && !host.contains([':', '[', ']'])).then(|| Self::Name(s.into()))
    }

    /// The host, an IPv6 address without its brackets, and the port; of a
    /// Unix socket its path and 0.
    pub(crate) fn host_port(&self) -> (String, u16) {
        match self {
            Self::Ip(addr) => (addr.ip().to_string(), addr.port()),
            Self::Name(name) => {
                let (host, port) = name.rsplit_once(':').expect("parsed as host:port");
                (host.into(), port.parse().expect("parsed as host:port"))
            }
            #[cfg(unix)]
            Self::Unix(path) => (path.to_string(), 0),
        }
    }

    /// Open a connection, trying every address a name resolves to in turn,
    /// as [`TcpStream::connect`] does, but none for too long.
    async fn connect(&self) -> std::io::Result<Socket> {
        #[cfg(unix)]
        if let Self::Unix(path) = self {
            return in_time(tokio::net::UnixStream::connect(&**path))
                .await
                .map(Socket::Unix);
        }
        let stream = self.connect_tcp().await?;
        stream.set_nodelay(true)?;
        Ok(Socket::Tcp(stream))
    }

    async fn connect_tcp(&self) -> std::io::Result<TcpStream> {
        let name = match self {
            Self::Ip(addr) => return in_time(TcpStream::connect(addr)).await,
            Self::Name(name) => &**name,
            #[cfg(unix)]
            Self::Unix(_) => unreachable!("not over TCP"),
        };
        let mut last = None;
        for addr in in_time(tokio::net::lookup_host(name)).await? {
            match in_time(TcpStream::connect(addr)).await {
                Ok(stream) => return Ok(stream),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| std::io::Error::other(format!("{name}: no address"))))
    }
}

impl std::fmt::Display for Addr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ip(addr) => addr.fmt(f),
            Self::Name(name) => f.write_str(name),
            #[cfg(unix)]
            Self::Unix(path) => f.write_str(path),
        }
    }
}

/// A connection to one server, kept alive across losses: cheap to clone,
/// shared by any number of tasks. See the crate docs for what is retried.
#[derive(Clone)]
pub(crate) struct Client {
    inner: Arc<Inner>,
}

/// Why a connection ended or a connect + AUTH failed, in a form every call
/// it fails can be handed (an [`Error`] is not `Clone`).
#[derive(Clone)]
enum Failure {
    Io(std::io::ErrorKind, String),
    /// EOF, reset, or a hang-up before AUTH was answered.
    Closed,
    /// A refused token is fatal; any other status to AUTH is not our
    /// server's doing, but no proof of a different protocol either.
    Status(Status, String),
    ResponseTooLarge(usize),
    /// The server sent a status byte the protocol does not have.
    InvalidStatus(u8),
    /// The server sent a frame nobody asked for: matching can't be trusted.
    Desync,
    /// The server takes the token but does not say who it is. It may be
    /// replaced by one that does.
    Identity(String),
}

impl Failure {
    /// Every error AUTH can produce; the others are of other requests, and
    /// read as a hang-up.
    fn of(err: Error) -> Self {
        match err {
            Error::Io(e) => Self::Io(e.kind(), e.to_string()),
            Error::Status { status, message } => Self::Status(status, message),
            Error::ResponseTooLarge(n) => Self::ResponseTooLarge(n),
            Error::InvalidStatus(b) => Self::InvalidStatus(b),
            _ => Self::Closed,
        }
    }

    fn error(&self) -> Error {
        match self {
            Self::Io(kind, message) => Error::Io(std::io::Error::new(*kind, message.clone())),
            Self::Closed | Self::Desync => Error::Closed,
            Self::Status(status, message) => Error::Status {
                status: *status,
                message: message.clone(),
            },
            Self::ResponseTooLarge(n) => Error::ResponseTooLarge(*n),
            Self::InvalidStatus(b) => Error::InvalidStatus(*b),
            Self::Identity(why) => Error::Identity(why.clone()),
        }
    }

    /// Whether nothing listens at the address.
    fn is_refused(&self) -> bool {
        matches!(self, Self::Io(std::io::ErrorKind::ConnectionRefused, _))
    }

    fn is_timeout(&self) -> bool {
        matches!(self, Self::Io(std::io::ErrorKind::TimedOut, _))
    }

    /// Whether no reconnect can fix it: once seen, the client is dead and
    /// every call fails with it.
    fn is_fatal(&self) -> bool {
        matches!(
            self,
            Self::Status(Status::Unauthorized, _) | Self::InvalidStatus(_) | Self::Desync
        )
    }
}

/// Where a connection's I/O tasks record why it ended: the reason, set
/// once, and the client's count of such endings, bumped by the task whose
/// reason sticks, so one lost connection counts once however many calls
/// it fails.
#[derive(Clone)]
struct Loss {
    why: Arc<OnceLock<Failure>>,
    setbacks: Arc<AtomicU64>,
}

impl Loss {
    /// Record why the connection ended, unless the other task already did.
    /// Done before any caller it fails is woken, so that caller reads the
    /// count with this loss in it.
    fn record(&self, why: Failure) {
        if self.why.set(why).is_ok() {
            self.setbacks.fetch_add(1, Ordering::Release);
        }
    }
}

/// One live socket: the channel to its writer task and the tasks
/// themselves, aborted when the connection is replaced or the client
/// dropped.
struct Conn {
    /// Unbounded, so that queueing a request never waits and requests go out
    /// in the order they were made. Whoever makes one keeps its body in
    /// memory until it is answered anyway.
    tx: mpsc::UnboundedSender<Request>,
    /// Which of the client's [`Who`]s answered AUTH.
    who: AtomicU64,
    lost: Arc<OnceLock<Failure>>,
    writer: tokio::task::JoinHandle<()>,
    reader: tokio::task::JoinHandle<()>,
}

impl Conn {
    /// Authenticate, and learn who the server is.
    async fn auth(&self, addr: &Addr, token: &Token) -> std::result::Result<Identity, Failure> {
        match self.send(Op::Auth, token.0.clone().into()).await {
            Ok((_, body)) => Identity::decode(&body).map_err(|e| {
                Failure::Identity(format!(
                    "the server at {addr} was refused: {e}; is it older than this client?"
                ))
            }),
            // Hung up during AUTH: the reader knows whether the server
            // was speaking another protocol, which is as final as a refused
            // token.
            Err(Error::Closed) => Err(self.lost().unwrap_or(Failure::Closed)),
            Err(e) => Err(Failure::of(e)),
        }
    }

    /// Connect; the tasks are running when this returns. A failed handshake
    /// (refused certificate included) is an I/O error like a refused
    /// connection: worth another try later, since the server may be
    /// restarted with a certificate this client trusts.
    async fn connect(addr: &Addr, tcp: &Tcp, setbacks: &Arc<AtomicU64>) -> Result<Arc<Self>> {
        let stream = match addr.connect().await? {
            Socket::Tcp(s) => s,
            // Not without the TLS that was asked for, though it would work.
            #[cfg(unix)]
            Socket::Unix(_) if tcp.tls.is_some() => {
                let why = "a unix socket is served without TLS";
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, why).into());
            }
            #[cfg(unix)]
            Socket::Unix(s) => {
                let (r, w) = s.into_split();
                return Ok(Self::spawn(r, w, None, tcp, setbacks.clone()));
            }
        };
        let stream = stream.into_std()?;
        // For `forget_unsent`, which is worth less than the connection.
        let handle = stream.try_clone().ok();
        let stream = TcpStream::from_std(stream)?;

        if let Some(tls) = &tcp.tls {
            let name = match &tls.server_name {
                Some(name) => name.clone(),
                None => ServerName::try_from(addr.host_port().0)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?,
            };
            let tls = TlsConnector::from(tls.config.clone());
            let stream = in_time(tls.connect(name, stream)).await?;
            let (r, w) = tokio::io::split(stream);
            Ok(Self::spawn(r, w, handle, tcp, setbacks.clone()))
        } else {
            let (r, w) = stream.into_split();
            Ok(Self::spawn(r, w, handle, tcp, setbacks.clone()))
        }
    }

    /// Start the I/O tasks on a connected stream, that of the socket `handle`.
    fn spawn<R, W>(
        r: R,
        w: W,
        handle: Option<std::net::TcpStream>,
        tcp: &Tcp,
        setbacks: Arc<AtomicU64>,
    ) -> Arc<Self>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (tx, rx) = mpsc::unbounded_channel::<Request>();
        let (pending_tx, pending_rx) = mpsc::unbounded_channel::<Written>();
        let (stop_tx, stop_rx) = oneshot::channel();
        let (gone_tx, gone_rx) = oneshot::channel();
        let lost = Arc::new(OnceLock::new());
        let loss = Loss {
            why: lost.clone(),
            setbacks,
        };
        let writer = tokio::spawn(write_loop(
            w,
            rx,
            pending_tx,
            tcp.keepalive,
            stop_rx,
            gone_tx,
            loss.clone(),
        ));
        let reader = tokio::spawn(read_loop(
            r,
            handle,
            pending_rx,
            tcp.silence,
            stop_tx,
            gone_rx,
            loss,
        ));
        Arc::new(Self {
            tx,
            who: AtomicU64::new(0),
            lost,
            writer,
            reader,
        })
    }

    /// Queue one request and wait for its reply. `Closed` means this
    /// connection is gone, nothing else does.
    async fn send(&self, op: Op, body: Body) -> Result<(Status, Bytes)> {
        match self.queue(op, body) {
            Ok(reply) => answered(reply).await.unwrap_or(Err(Error::Closed)),
            Err(_) => Err(Error::Closed),
        }
    }

    /// Queue one request, behind all that were queued before. Its body comes
    /// back if the connection is gone.
    fn queue(&self, op: Op, body: Body) -> std::result::Result<oneshot::Receiver<Answered>, Body> {
        let (reply, rx) = oneshot::channel();
        match self.tx.send((op, body, reply)) {
            Ok(()) => Ok(rx),
            Err(e) => Err(e.0.1),
        }
    }

    /// Why this connection ended, if it has; `None` while it is live.
    fn lost(&self) -> Option<Failure> {
        self.lost.get().cloned()
    }
}

/// Wait for the reply to a queued request, telling one that never reached the
/// socket (`Unsent`, so re-issuing it cannot apply it twice) from one that
/// may have (`Closed`).
async fn answered(
    reply: oneshot::Receiver<Answered>,
) -> std::result::Result<Result<(Status, Bytes)>, Unsent> {
    // The reader answers every request handed to the socket, `Closed` if the
    // connection went first; the writer hands back the ones it still held
    // when it stopped, and a reply dropped unanswered was still queued in a
    // writer that died.
    match reply.await {
        Ok(Answered::Reply(res)) => Ok(res),
        Ok(Answered::Unsent(body)) => Err(Unsent(Some(body))),
        Err(_) => Err(Unsent(None)),
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.writer.abort();
        self.reader.abort();
    }
}

/// What a call finds when it starts.
enum Link {
    Up(Arc<Conn>),
    /// Lost; the next call reconnects.
    Down,
    Dead(Failure),
}

/// When the next reconnect may start, and how long the one after it waits
/// if this one fails too.
struct Backoff {
    delay: Duration,
    not_before: Instant,
}

impl Backoff {
    /// Ready now: the attempt after a loss is immediate, only repeated
    /// failures wait.
    fn fresh() -> Self {
        Self {
            delay: BACKOFF_MIN,
            not_before: Instant::now(),
        }
    }

    fn failed(&mut self) {
        self.not_before = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(BACKOFF_MAX);
    }
}

/// Who the server at an address last said it is, numbered: a new number each
/// time it is another name or zone, so that what was meant for one server is
/// not sent to the next one at its address.
#[derive(Clone)]
pub(crate) struct Who {
    pub(crate) number: u64,
    pub(crate) identity: Arc<Identity>,
}

/// A request on a connection: that, where its answer comes, and a copy of the
/// body of a read, to be repeated with.
type Queued = (Arc<Conn>, oneshot::Receiver<Answered>, Option<Body>);

/// What becomes of a request that waited for a connection.
type Placed = std::result::Result<Result<Queued>, Moved>;

/// A request that waits for a connection.
struct Waiter {
    who: Option<u64>,
    op: Op,
    body: Body,
    /// Closed if the caller gave up.
    placed: oneshot::Sender<Placed>,
}

/// The requests waiting for a connection, in the order they were made. A task
/// ([`reconnect`]) sees to them: a caller may stop being polled at any time
/// without giving up, and must not hold up those behind it.
#[derive(Default)]
struct Line {
    /// Whether there is such a task. While there is, whoever comes joins the
    /// line. Changed under `waiting` only.
    busy: AtomicBool,
    waiting: Mutex<Vec<Waiter>>,
}

impl Line {
    fn waiting(&self) -> MutexGuard<'_, Vec<Waiter>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// See to every request that still has a caller, and let the next one start
    /// a task.
    fn end(&self, place: impl Fn(Waiter)) {
        let mut waiting = self.waiting();
        for waiter in waiting.drain(..).filter(|w| !w.placed.is_closed()) {
            place(waiter);
        }
        // Last: until then nobody may go ahead of these.
        self.busy.store(false, Ordering::Release);
    }
}

/// The task's hold on the line. Dropped before it [`end`](Self::end)s, with the
/// client or with the runtime, it fails who is there.
struct Turn {
    line: Arc<Line>,
    over: bool,
}

impl Turn {
    /// Queue every request on the connection there is now, or fail it.
    fn end(mut self, settled: &std::result::Result<Arc<Conn>, Failure>) {
        self.over = true;
        self.line.end(|w| match settled {
            Ok(conn) => w.queue(conn),
            Err(failure) => _ = w.placed.send(Ok(Err(failure.error()))),
        });
    }

    /// End it if nobody waits any more.
    fn is_given_up(&mut self) -> bool {
        let mut waiting = self.line.waiting();
        waiting.retain(|w| !w.placed.is_closed());
        if waiting.is_empty() {
            self.line.busy.store(false, Ordering::Release);
            self.over = true;
        }
        self.over
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        if !self.over {
            self.line.end(drop);
        }
    }
}

/// A request [`Client::start`] took on.
pub(crate) enum Started {
    /// Queued on a connection; a read with a copy of its body, to be
    /// repeated with.
    Queued {
        conn: Arc<Conn>,
        reply: oneshot::Receiver<Answered>,
        read: Option<Body>,
    },
    /// Waiting for a connection.
    Waiting(oneshot::Receiver<Placed>),
    /// Not sent, as [`Moved`] says.
    Moved(Body),
    Failed(Error),
}

/// A request that was not sent, since the server at the address is not the
/// one it was meant for any more, or since its connection was lost and it was
/// to be tried [once](Client::finish): its body.
pub(crate) struct Moved(pub(crate) Body);

/// The connection supervisor. `link` is all the hot path touches (one read
/// lock, one `Arc` clone); callers that find the link down wait in `line` for
/// the one attempt in progress.
struct Inner {
    addr: Addr,
    tcp: Tcp,
    link: RwLock<Link>,
    backoff: Mutex<Backoff>,
    line: Arc<Line>,
    /// The task last started for the line, which ends with the client if not
    /// before.
    attempt: Mutex<Option<AbortHandle>>,
    /// Connections opened, the first included.
    connects: AtomicU64,
    /// Connections lost plus connect attempts failed: what a
    /// [`Cluster`] counts failures by, so that the calls one lost
    /// connection fails are one failure, not one each.
    setbacks: Arc<AtomicU64>,
    /// `setbacks` as of the last connect attempt that failed, if another
    /// may do better; and when that was, and whether the connection was refused
    /// (written first).
    failed: AtomicU64,
    failed_at: Mutex<(Instant, bool)>,
    /// Who answered AUTH last; `None` before anyone did.
    who: RwLock<Option<Who>>,
    /// Told when that is someone new.
    news: Arc<Notify>,
    /// The shortest an AUTH or a ping took, in microseconds; `u64::MAX` if
    /// none was answered yet.
    fastest: AtomicU64,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let attempt = self
            .attempt
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(attempt) = attempt {
            attempt.abort();
        }
    }
}

impl Inner {
    /// The connection to use, `None` if a reconnect is needed first.
    fn current(&self) -> Result<Option<Arc<Conn>>> {
        match &*self.link.read().unwrap_or_else(PoisonError::into_inner) {
            // A connection whose end is already known is not worth a call
            // that would only come back `Closed`.
            Link::Up(c) if c.lost().is_none() => Ok(Some(c.clone())),
            Link::Up(_) | Link::Down => Ok(None),
            Link::Dead(f) => Err(f.error()),
        }
    }

    fn set_link(&self, link: Link) {
        *self.link.write().unwrap_or_else(PoisonError::into_inner) = link;
    }

    /// Have the next call reconnect, if that was on `conn`: it has ended, for a
    /// reason that may be final.
    fn forsake(&self, conn: &Arc<Conn>) {
        let mut link = self.link.write().unwrap_or_else(PoisonError::into_inner);
        if matches!(&*link, Link::Up(c) if Arc::ptr_eq(c, conn)) {
            *link = match conn.lost() {
                Some(f) if f.is_fatal() => Link::Dead(f),
                _ => Link::Down,
            };
        }
    }

    /// The connection there is, or why there never will be one; `None` if it
    /// takes a reconnect.
    fn settled(&self) -> Option<std::result::Result<Arc<Conn>, Failure>> {
        let mut link = self.link.write().unwrap_or_else(PoisonError::into_inner);
        if let Link::Up(conn) = &*link
            && let Some(why) = conn.lost()
        {
            *link = if why.is_fatal() {
                Link::Dead(why)
            } else {
                Link::Down
            };
        }
        match &*link {
            Link::Up(conn) => Some(Ok(conn.clone())),
            Link::Down => None,
            Link::Dead(why) => Some(Err(why.clone())),
        }
    }

    /// Put a request in line for the next connection.
    fn wait(self: &Arc<Self>, who: Option<u64>, op: Op, body: Body) -> oneshot::Receiver<Placed> {
        let (placed, rx) = oneshot::channel();
        let first = {
            let mut waiting = self.line.waiting();
            waiting.push(Waiter {
                who,
                op,
                body,
                placed,
            });
            !self.line.busy.swap(true, Ordering::AcqRel)
        };
        if first {
            // With the line unlocked: a runtime that is shutting down drops the
            // task at once, and that ends its turn.
            let turn = Turn {
                line: self.line.clone(),
                over: false,
            };
            let mut attempt = self.attempt.lock().unwrap_or_else(PoisonError::into_inner);
            let task = tokio::spawn(reconnect(Arc::downgrade(self), turn));
            *attempt = Some(task.abort_handle());
        }
        rx
    }

    /// Record how an attempt ended.
    fn settle(
        &self,
        outcome: std::result::Result<(Arc<Conn>, (Identity, Duration)), Failure>,
    ) -> std::result::Result<Arc<Conn>, Failure> {
        let mut backoff = self.backoff.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(failure) = &outcome {
            let setbacks = self.setbacks.fetch_add(1, Ordering::Release) + 1;
            if !failure.is_fatal() {
                *self
                    .failed_at
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) =
                    (Instant::now(), failure.is_refused());
                self.failed.store(setbacks, Ordering::Release);
            }
        }
        match outcome {
            Ok((conn, (identity, took))) => {
                self.answered_in(took);
                #[cfg(feature = "tracing")]
                let (name, zone) = (identity.name.clone(), identity.zone.clone());
                conn.who.store(self.identified(identity), Ordering::Relaxed);
                self.set_link(Link::Up(conn.clone()));
                *backoff = Backoff::fresh();
                let _before = self.connects.fetch_add(1, Ordering::Relaxed);
                #[cfg(feature = "tracing")]
                if _before == 0 {
                    tracing::debug!(addr = %self.addr, name, zone, "connected");
                } else {
                    tracing::info!(addr = %self.addr, name, zone, "reconnected");
                }
                Ok(conn)
            }
            Err(failure) => {
                if failure.is_fatal() {
                    #[cfg(feature = "tracing")]
                    tracing::error!(addr = %self.addr, error = %failure.error(), "client dead");
                    self.set_link(Link::Dead(failure.clone()));
                } else {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        addr = %self.addr,
                        error = %failure.error(),
                        retry_in = ?backoff.delay,
                        "connect failed"
                    );
                    backoff.failed();
                }
                Err(failure)
            }
        }
    }
}

/// Reconnect for those in line, and queue their requests, or fail them all with
/// what the attempt failed with.
async fn reconnect(inner: Weak<Inner>, mut turn: Turn) {
    let not_before = {
        let Some(inner) = inner.upgrade() else { return };
        // Another task may have brought it back since, or found it dead.
        if let Some(settled) = inner.settled() {
            return turn.end(&settled);
        }
        let backoff = inner.backoff.lock();
        backoff.unwrap_or_else(PoisonError::into_inner).not_before
    };
    tokio::time::sleep_until(not_before).await;
    if turn.is_given_up() {
        return;
    }
    // Without the client, which may be dropped meanwhile.
    let (addr, tcp, setbacks) = {
        let Some(inner) = inner.upgrade() else { return };
        (
            inner.addr.clone(),
            inner.tcp.clone(),
            inner.setbacks.clone(),
        )
    };
    let opened = async {
        let conn = Conn::connect(&addr, &tcp, &setbacks)
            .await
            .map_err(Failure::of)?;
        let start = Instant::now();
        let identity = conn.auth(&addr, &tcp.token).await?;
        Ok((conn, (identity, start.elapsed())))
    };
    let opened = opened.await;
    let Some(inner) = inner.upgrade() else { return };
    turn.end(&inner.settle(opened));
}

impl Waiter {
    /// Queue it on `conn`, if that is to whom it was meant for.
    fn queue(self, conn: &Arc<Conn>) {
        let Self {
            who,
            op,
            body,
            placed,
        } = self;
        let result = if who.is_some_and(|w| w != conn.who.load(Ordering::Relaxed)) {
            Err(Moved(body))
        } else {
            let read = is_read(op).then(|| body.clone());
            Ok(match conn.queue(op, body) {
                Ok(reply) => Ok((conn.clone(), reply, read)),
                // Lost as soon as it was there.
                Err(_) => Err(Error::Closed),
            })
        };
        let _ = placed.send(result);
    }
}

impl Inner {
    /// Take in who the server says it is, and return its number.
    fn identified(&self, identity: Identity) -> u64 {
        let mut who = self.who.write().unwrap_or_else(PoisonError::into_inner);
        let number = match &*who {
            Some(w) if w.identity.name == identity.name && w.identity.zone == identity.zone => {
                w.number
            }
            other => {
                self.news.notify_one();
                other.as_ref().map_or(1, |w| w.number + 1)
            }
        };
        *who = Some(Who {
            number,
            identity: Arc::new(identity),
        });
        number
    }

    fn answered_in(&self, took: Duration) {
        let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.fastest.fetch_min(micros, Ordering::Relaxed);
    }
}

impl Client {
    /// A client that has not connected yet: the first call opens the
    /// connection and authenticates, exactly as a reconnect does, so a
    /// server that is down when the cluster starts is one to retry. `news`
    /// is told when another server than before answers at `addr`; `who` is the
    /// one before, if a client of it was there.
    pub(crate) fn new(addr: Addr, tcp: Tcp, news: Arc<Notify>, who: Option<Who>) -> Self {
        Self {
            inner: Arc::new(Inner {
                addr,
                tcp,
                link: RwLock::new(Link::Down),
                backoff: Mutex::new(Backoff::fresh()),
                line: Arc::default(),
                attempt: Mutex::new(None),
                connects: AtomicU64::new(0),
                setbacks: Arc::new(AtomicU64::new(0)),
                failed: AtomicU64::new(0),
                failed_at: Mutex::new((Instant::now(), false)),
                who: RwLock::new(who),
                news,
                fastest: AtomicU64::new(u64::MAX),
            }),
        }
    }

    /// Who the server last said it is; `None` if it never did.
    pub(crate) fn who(&self) -> Option<Who> {
        self.inner
            .who
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Have the server say who it is without connecting to it.
    #[cfg(test)]
    pub(crate) fn identify(&self, name: &str, zone: &str, instance: u64) {
        self.inner.identified(Identity {
            name: name.into(),
            zone: zone.into(),
            instance,
            version: "".into(),
        });
    }

    /// Have it answered in that time.
    #[cfg(test)]
    pub(crate) fn took(&self, took: Duration) {
        self.inner.answered_in(took);
    }

    /// The shortest an AUTH or a ping took, in microseconds; `u64::MAX` if
    /// none was answered.
    pub(crate) fn fastest(&self) -> u64 {
        self.inner.fastest.load(Ordering::Relaxed)
    }

    /// How many times the connection has been re-established.
    pub(crate) fn reconnects(&self) -> u64 {
        self.inner
            .connects
            .load(Ordering::Relaxed)
            .saturating_sub(1)
    }

    /// Connections lost plus connect attempts failed so far. A call that
    /// failed for want of a connection reads it after it returns: every
    /// call one lost connection (or one failed attempt) fails reads the
    /// same count, which is how a [`Cluster`] tells one failure from many.
    pub(crate) fn setbacks(&self) -> u64 {
        self.inner.setbacks.load(Ordering::Acquire)
    }

    /// [`setbacks`](Self::setbacks) as of the last connect attempt that
    /// failed, whether or not a call was still waiting for it; 0 for none.
    pub(crate) fn failed(&self) -> u64 {
        self.inner.failed.load(Ordering::Acquire)
    }

    /// When that was, and whether the connection was refused.
    pub(crate) fn failed_at(&self) -> (Instant, bool) {
        *self
            .inner
            .failed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the client is dead: every call fails with the same error
    /// and no new setback is ever recorded.
    pub(crate) fn is_dead(&self) -> bool {
        matches!(
            &*self
                .inner
                .link
                .read()
                .unwrap_or_else(PoisonError::into_inner),
            Link::Dead(_)
        )
    }

    /// Take on one request for the server numbered `who`, or for whichever
    /// is there. With a connection up it is queued before this returns, and
    /// without one it is in line for the next, so requests reach the server in
    /// the order they were started. [`finish`](Self::finish) sees it through.
    pub(crate) fn start(&self, who: Option<u64>, op: Op, body: Body) -> Started {
        if body.len() > MAX_FRAME {
            return Started::Failed(Error::RequestTooLarge(body.len()));
        }
        let inner = &self.inner;
        // One that this caller started before may still be in line.
        let conn = if !inner.line.busy.load(Ordering::Acquire) {
            match inner.current() {
                Ok(conn) => conn,
                Err(e) => return Started::Failed(e),
            }
        } else {
            None
        };
        let body = match conn {
            Some(conn) if who.is_some_and(|w| w != conn.who.load(Ordering::Relaxed)) => {
                return Started::Moved(body);
            }
            Some(conn) => {
                let read = is_read(op).then(|| body.clone());
                match conn.queue(op, body) {
                    Ok(reply) => return Started::Queued { conn, reply, read },
                    Err(body) => {
                        inner.forsake(&conn);
                        body
                    }
                }
            }
            None => body,
        };
        Started::Waiting(inner.wait(who, op, body))
    }

    /// See a request that [`start`](Self::start) took on through.
    ///
    /// It is re-issued once if its connection is lost and it was never
    /// written or is a read. With `once` an unsent one is handed back instead,
    /// for the caller to see whether a later request may overtake it, and a
    /// read is not repeated if the connection fell silent. A write or delete
    /// that may have reached the server is not repeated, so its answer is never
    /// one its own first copy caused. Only a read keeps a copy of its body for
    /// that (a key, inline); an unsent request's body comes back from the
    /// connection.
    pub(crate) async fn finish(
        &self,
        started: Started,
        who: Option<u64>,
        op: Op,
        once: bool,
    ) -> std::result::Result<Result<(Status, Bytes)>, Moved> {
        let (conn, reply, read) = match started {
            Started::Queued { conn, reply, read } => (conn, reply, read),
            Started::Moved(body) => return Err(Moved(body)),
            Started::Failed(e) => return Ok(Err(e)),
            // Dropped unanswered with the task, and that with the client.
            Started::Waiting(placed) => match placed.await.unwrap_or(Ok(Err(Error::Closed)))? {
                Ok(queued) => queued,
                Err(e) => return Ok(Err(e)),
            },
        };
        let again = match answered(reply).await {
            // One that said nothing for so long is not waited for twice if
            // there may be others to ask.
            Ok(Err(Error::Closed)) if once && conn.lost().is_some_and(|f| f.is_timeout()) => None,
            Ok(Err(Error::Closed)) => read,
            Ok(res) => return Ok(res),
            Err(Unsent(Some(body))) if once => return Err(Moved(body)),
            Err(Unsent(again)) => again,
        };
        let Some(body) = again else {
            return Ok(Err(Error::Closed));
        };
        self.inner.forsake(&conn);
        // Held until it answers, whatever becomes of the link.
        let (_conn, reply) = match self.start(who, op, body) {
            Started::Queued { conn, reply, .. } => (conn, reply),
            Started::Waiting(placed) => match placed.await.unwrap_or(Ok(Err(Error::Closed)))? {
                Ok((conn, reply, _)) => (conn, reply),
                Err(e) => return Ok(Err(e)),
            },
            Started::Moved(body) => return Err(Moved(body)),
            Started::Failed(e) => return Ok(Err(e)),
        };
        // The last attempt: one that was not sent is `Closed` too.
        Ok(answered(reply).await.unwrap_or(Err(Error::Closed)))
    }

    /// Round-trip an empty request; resolves once the server has answered.
    pub(crate) async fn ping(&self) -> Result<()> {
        let started = self.start(None, Op::Ping, Body::copy(&[]));
        let start = Instant::now();
        let connects = self.inner.connects.load(Ordering::Relaxed);
        match self.finish(started, None, Op::Ping, false).await {
            Ok(answer) => answer?,
            Err(Moved(_)) => unreachable!("meant for whoever is there"),
        };
        // One that had to connect first says nothing about the way there.
        if self.inner.connects.load(Ordering::Relaxed) == connects {
            self.inner.answered_in(start.elapsed());
        }
        Ok(())
    }
}

/// Whether a request changes nothing, so that repeating it is safe.
fn is_read(op: Op) -> bool {
    matches!(op, Op::Get | Op::Ttl | Op::Ping)
}

/// Items for one [`Cluster::batch`] call, in the order they are added.
/// Each method hands back the [`Slot`] that reads its answer from the
/// [`Outcome`].
#[derive(Default)]
pub struct Batch {
    enc: wire::BatchEncoder,
}

impl Batch {
    pub fn new() -> Self {
        Self::default()
    }

    /// With room for `bytes` of encoded items (headers included) before the
    /// buffer grows; worth using when the batch's size is roughly known.
    pub fn with_capacity(bytes: usize) -> Self {
        Self {
            enc: wire::BatchEncoder::with_capacity(bytes),
        }
    }

    /// Items so far.
    pub fn len(&self) -> usize {
        self.enc.len()
    }

    pub fn is_empty(&self) -> bool {
        self.enc.is_empty()
    }

    /// The BATCH body, with the values longer than `above` compressed: only
    /// now, since a batch is built without the client that sends it.
    fn finish(self, above: usize) -> Result<Bytes> {
        let body = self.enc.finish();
        // Nor can a value be longer than the body it is in.
        if body.len() <= above {
            return Ok(body);
        }
        let items = wire::frames(&body)?;
        let long = |op, item| stored_value(op, item).filter(|v| v.len() > above);
        if !items.clone().any(|(op, item)| long(op, item).is_some()) {
            return Ok(body);
        }
        let mut enc = wire::BatchEncoder::with_capacity(body.len());
        for (op, item) in items {
            // The value is the end of its item.
            let packed =
                long(op, item).and_then(|v| lz4::compress(&item[..item.len() - v.len()], v, above));
            enc.push(op, packed.as_deref().unwrap_or(item));
        }
        Ok(enc.finish())
    }

    fn slot<T>(&self) -> Slot<T> {
        Slot {
            index: self.enc.len() - 1,
            _reply: std::marker::PhantomData,
        }
    }

    /// Fetch `key`, decoding it as `V` when the outcome is read.
    pub fn get<V: DeserializeOwned>(&mut self, key: impl AsRef<[u8]>) -> Slot<Option<V>> {
        self.enc.get(key.as_ref());
        self.slot()
    }

    /// Store `value` under `key`; encoding happens now, straight into the
    /// batch buffer, so a value that cannot be serialised is refused here
    /// rather than at send time.
    pub fn set<V: Serialize>(&mut self, key: impl AsRef<[u8]>, value: V) -> Result<Slot<()>> {
        self.set_xf(key.as_ref(), value, None)
    }

    /// Store `value` under `key` for `ttl`, as [`Set::ex`] does;
    /// encoding happens now, as for [`set`](Self::set).
    pub fn set_ex<V: Serialize>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: V,
        ttl: Duration,
    ) -> Result<Slot<()>> {
        self.set_xf(key.as_ref(), value, Some((ttl_ms(ttl), 0)))
    }

    /// Store `value` under `key` for `ttl` with early refresh over `early`,
    /// as [`Set::early`] does; encoding happens now, as for
    /// [`set`](Self::set).
    pub fn set_ex_early<V: Serialize>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: V,
        ttl: Duration,
        early: Duration,
    ) -> Result<Slot<()>> {
        self.set_xf(key.as_ref(), value, Some((ttl_ms(ttl), millis_u32(early))))
    }

    fn set_xf<V: Serialize>(
        &mut self,
        key: &[u8],
        value: V,
        ttl: Option<(u64, u32)>,
    ) -> Result<Slot<()>> {
        self.enc.set_xf_with(key, ttl, |out| {
            rmp_serde::encode::write_named(&mut out.writer(), &value)
        })?;
        Ok(self.slot())
    }

    /// Store `value` under `key` only if `key` is not cached, as
    /// [`Set::if_absent`] does: the slot answers whether it stored. Encoding
    /// happens now, as for [`set`](Self::set).
    pub fn add<V: Serialize>(&mut self, key: impl AsRef<[u8]>, value: V) -> Result<Slot<bool>> {
        self.add_xf(key.as_ref(), value, 0, 0)
    }

    /// [`add`](Self::add) with a TTL, as [`Set::ex`] gives one.
    pub fn add_ex<V: Serialize>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: V,
        ttl: Duration,
    ) -> Result<Slot<bool>> {
        self.add_xf(key.as_ref(), value, ttl_ms(ttl), 0)
    }

    /// [`add_ex`](Self::add_ex) with early refresh over `early`, as
    /// [`Set::early`] gives it.
    pub fn add_ex_early<V: Serialize>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: V,
        ttl: Duration,
        early: Duration,
    ) -> Result<Slot<bool>> {
        self.add_xf(key.as_ref(), value, ttl_ms(ttl), millis_u32(early))
    }

    fn add_xf<V: Serialize>(
        &mut self,
        key: &[u8],
        value: V,
        ttl: u64,
        early: u32,
    ) -> Result<Slot<bool>> {
        self.enc.add_with(key, ttl, early, |out| {
            rmp_serde::encode::write_named(&mut out.writer(), &value)
        })?;
        Ok(self.slot())
    }

    /// Remove `key`.
    pub fn del(&mut self, key: impl AsRef<[u8]>) -> Slot<bool> {
        self.enc.del(key.as_ref());
        self.slot()
    }

    /// Remove `key` and answer with the value it held, decoded as `V` when
    /// the outcome is read, as [`Cluster::getdel`] does.
    pub fn getdel<V: DeserializeOwned>(&mut self, key: impl AsRef<[u8]>) -> Slot<Option<V>> {
        self.enc.getdel(key.as_ref());
        self.slot()
    }

    /// Give `key` a TTL of `ttl`, as [`Cluster::expire`] does.
    pub fn expire(&mut self, key: impl AsRef<[u8]>, ttl: Duration) -> Slot<bool> {
        self.enc.expire(key.as_ref(), ttl_ms(ttl));
        self.slot()
    }

    /// Take the TTL off `key`, as [`Cluster::persist`] does.
    pub fn persist(&mut self, key: impl AsRef<[u8]>) -> Slot<bool> {
        self.enc.persist(key.as_ref());
        self.slot()
    }

    /// When `key` expires, as [`Cluster::ttl`] answers.
    pub fn ttl(&mut self, key: impl AsRef<[u8]>) -> Slot<Option<Expiry>> {
        self.enc.ttl(key.as_ref());
        self.slot()
    }

    /// Add `delta` to the integer under `key`, as [`Cluster::incr`] does: the
    /// slot answers the sum.
    pub fn incr(&mut self, key: impl AsRef<[u8]>, delta: i64) -> Slot<i64> {
        self.enc.incr(key.as_ref(), delta, 0);
        self.slot()
    }

    /// [`incr`](Self::incr) with a TTL for a counter it makes, as
    /// [`Incr::ex`] gives one.
    pub fn incr_ex(&mut self, key: impl AsRef<[u8]>, delta: i64, ttl: Duration) -> Slot<i64> {
        self.enc.incr(key.as_ref(), delta, ttl_ms(ttl));
        self.slot()
    }

    /// Subtract `delta` from the integer under `key`, as [`Cluster::decr`]
    /// does: the slot answers the difference.
    pub fn decr(&mut self, key: impl AsRef<[u8]>, delta: i64) -> Slot<i64> {
        self.enc.decr(key.as_ref(), delta, 0);
        self.slot()
    }

    /// [`decr`](Self::decr) with a TTL for a counter it makes, as
    /// [`Incr::ex`] gives one.
    pub fn decr_ex(&mut self, key: impl AsRef<[u8]>, delta: i64, ttl: Duration) -> Slot<i64> {
        self.enc.decr(key.as_ref(), delta, ttl_ms(ttl));
        self.slot()
    }
}

/// When a cached key expires, as [`Cluster::ttl`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Expiry {
    /// It has no TTL.
    Never,
    /// In this long, as of the server's answer (whole milliseconds, at
    /// least one).
    In(Duration),
}

/// The value a batch item stores, if it stores one.
fn stored_value(op: u8, item: &[u8]) -> Option<&[u8]> {
    if wire::is_set(op) {
        wire::any_set_body(op, item).ok().map(|(_, v, ..)| v)
    } else if op == Op::Add as u8 {
        wire::set_xf_body(item).ok().map(|(.., v)| v)
    } else {
        None
    }
}

/// `value` serialised behind the prefix `prefix` writes (which names the
/// op), into a buffer the thread reuses; the body is then one copy of
/// exactly its size, or the value compressed if it is longer than `above`.
fn encode_value<V: Serialize>(
    value: V,
    above: usize,
    prefix: impl FnOnce(&mut BytesMut) -> Op,
) -> Result<(Op, Bytes)> {
    SCRATCH.with_borrow_mut(|buf| -> Result<_> {
        buf.clear();
        let op = prefix(buf);
        let at = buf.len();
        let encoded = rmp_serde::encode::write_named(&mut (&mut *buf).writer(), &value);
        let (prefix, value) = buf.split_at(at);
        let body =
            lz4::compress(prefix, value, above).unwrap_or_else(|| Bytes::copy_from_slice(buf));
        if buf.capacity() > SCRATCH_KEPT {
            *buf = BytesMut::new();
        }
        encoded?;
        Ok((op, body))
    })
}

/// What [`Get::lease`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lease<V> {
    /// The value, as a get would have answered it.
    Hit(V),
    /// A miss, and the lease: compute the value and store it with
    /// [`Set::lease`] and this token.
    Won(LeaseToken),
    /// A miss while another caller holds the lease: ask again after this
    /// long, by when its value may be in.
    Wait(Duration),
    /// A miss with no lease to be had (the server's lease table is full,
    /// or another key with the same hash holds one): compute the value and
    /// store it with a plain set, as after a get's miss.
    Miss,
}

/// The token of a lease [`Get::lease`] won, which
/// [`Set::lease`] hands back to store the refill. It knows the zone that gave
/// the lease, which is the one that can take it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseToken {
    token: u64,
    /// The hash of the zone's name, as the ring takes it.
    zone: u32,
}

impl LeaseToken {
    /// The token as a number: what the wire carries in the low 64 bits, and
    /// the zone above them. The TypeScript client's is the same.
    pub fn get(self) -> u128 {
        u128::from(self.token) | u128::from(self.zone) << 64
    }

    /// A token from its number, as [`get`](Self::get) gave it.
    pub fn new(token: u128) -> Self {
        Self {
            token: token as u64,
            zone: (token >> 64) as u32,
        }
    }
}

impl<V: DeserializeOwned> Lease<V> {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(Self::Hit(lz4::decode(&body)?)),
            // `route` put the zone behind the token the server gave.
            Status::Lease => {
                let (token, zone) = body.split_at(body.len().saturating_sub(size_of::<u32>()));
                let zone = zone.try_into().map_or(0, u32::from_le_bytes);
                let token = wire::lease_token(token)?;
                Ok(Self::Won(LeaseToken { token, zone }))
            }
            Status::Retry => Ok(Self::Wait(Duration::from_millis(u64::from(
                wire::retry_ms(&body)?,
            )))),
            Status::NotFound => Ok(Self::Miss),
            other => Err(refused(other, body)),
        }
    }
}

/// A lease's length or an early refresh window as the wire carries it: whole
/// milliseconds, rounded up, at most `u32::MAX` (the server keeps less);
/// a window of zero is none.
fn millis_u32(d: Duration) -> u32 {
    u32::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u32::MAX)
}

/// A TTL as the wire carries it: whole milliseconds, rounded up, at least
/// one — zero on the wire means no expiry, which a TTL never asks for.
fn ttl_ms(ttl: Duration) -> u64 {
    u64::try_from(ttl.as_nanos().div_ceil(1_000_000))
        .unwrap_or(u64::MAX)
        .max(1)
}

/// One item's place in a [`Batch`], typed by what it answers with.
pub struct Slot<T> {
    index: usize,
    _reply: std::marker::PhantomData<fn() -> T>,
}

impl<T> Clone for Slot<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Slot<T> {}

impl<T> std::fmt::Debug for Slot<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Slot").field(&self.index).finish()
    }
}

/// The server's answers to a [`Batch`], one per item.
#[derive(Debug)]
pub struct Outcome {
    body: Bytes,
    /// Per item: status, and where its body lies in `body`.
    index: Box<[(u8, u32, u32)]>,
}

impl Outcome {
    /// Index the `n` replies in the body a BATCH was answered with.
    fn of(body: Bytes, n: usize) -> Result<Self> {
        let frames = wire::frames(&body)?;
        if frames.len() != n {
            return Err(Error::Count {
                expected: n,
                got: frames.len(),
            });
        }
        // Offsets into the one response buffer: no allocation or refcount
        // per item, only for the slots that are read.
        let base = body.as_ptr() as usize;
        let index = frames
            .map(|(status, b)| (status, (b.as_ptr() as usize - base) as u32, b.len() as u32))
            .collect();
        Ok(Self { body, index })
    }

    /// Answers, which is the batch's item count.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// The raw status of item `index`; `None` past the end or for a status
    /// byte this client does not know.
    pub fn status(&self, index: usize) -> Option<Status> {
        self.index
            .get(index)
            .and_then(|(s, _, _)| Status::from_u8(*s))
    }

    /// The answer in `slot`: the item's value, or the error the server
    /// refused it with.
    ///
    /// `slot` must come from the batch this answers: another batch's reads
    /// whatever item is at its place, or panics if there is none.
    pub fn get<T: Reply>(&self, slot: Slot<T>) -> Result<T> {
        // The count was checked when the answers arrived.
        let (status, start, len) = self.index[slot.index];
        let status = Status::from_u8(status).ok_or(Error::InvalidStatus(status))?;
        let (start, len) = (start as usize, len as usize);
        T::reply(status, self.body.slice(start..start + len))
    }
}

mod sealed {
    pub trait Sealed {}
}

/// What a [`Slot`] answers with: `Option<V>` for a get or a getdel, `()`
/// for a set, `bool` for a del, an add, an expire or a persist,
/// `Option<Expiry>` for a ttl, `i64` for an incr or a decr. Implemented here for
/// exactly those.
pub trait Reply: sealed::Sealed + Sized {
    #[doc(hidden)]
    fn reply(status: Status, body: Bytes) -> Result<Self>;
}

/// The error a status other than the ones an op answers with means.
fn refused(status: Status, body: Bytes) -> Error {
    Error::Status {
        status,
        message: String::from_utf8_lossy(&body).into_owned(),
    }
}

impl<V: DeserializeOwned> sealed::Sealed for Option<V> {}
impl<V: DeserializeOwned> Reply for Option<V> {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(Some(lz4::decode(&body)?)),
            Status::NotFound => Ok(None),
            other => Err(refused(other, body)),
        }
    }
}

impl sealed::Sealed for Option<Expiry> {}
impl Reply for Option<Expiry> {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(Some(match wire::ttl_ms(&body)? {
                0 => Expiry::Never,
                ms => Expiry::In(Duration::from_millis(ms)),
            })),
            Status::NotFound => Ok(None),
            other => Err(refused(other, body)),
        }
    }
}

impl sealed::Sealed for i64 {}
impl Reply for i64 {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(wire::incr_value(&body)?),
            other => Err(refused(other, body)),
        }
    }
}

impl sealed::Sealed for () {}
impl Reply for () {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(()),
            other => Err(refused(other, body)),
        }
    }
}

impl sealed::Sealed for bool {}
impl Reply for bool {
    /// `false` for a del, an expire or a persist that found nothing, a
    /// lease set whose lease is gone, and an add of a key that is cached.
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(true),
            Status::NotFound | Status::Exists => Ok(false),
            other => Err(refused(other, body)),
        }
    }
}

/// A flush this small waits one scheduler turn for more requests to
/// coalesce (see `write_requests`); a larger one goes out at once.
const YIELD_BELOW: usize = BUF / 4;

/// Writes requests as they come, handing each one's reply to the reader in
/// the same order. When it stops, the requests still queued go back to
/// their callers unsent, bodies and all, so a caller can re-issue one
/// without keeping a copy, and `gone` is dropped, which stops the reader.
async fn write_loop<W: AsyncWrite + Unpin>(
    w: W,
    mut rx: mpsc::UnboundedReceiver<Request>,
    pending: mpsc::UnboundedSender<Written>,
    keepalive: Duration,
    stop: oneshot::Receiver<()>,
    gone: oneshot::Sender<()>,
    lost: Loss,
) {
    // Dropped on return, which is what stops the reader: a connection that
    // can no longer write can no longer be asked anything, and the replies
    // it still owes may never come.
    let _gone = gone;
    write_requests(w, &mut rx, pending, keepalive, stop, lost).await;
    rx.close();
    // Not `try_recv`, which finds nothing while a request is being put there:
    // left behind, it would be neither sent nor dropped, as its caller keeps the
    // channel.
    while let Some((_, body, reply)) = rx.recv().await {
        let _ = reply.send(Answered::Unsent(body));
    }
}

async fn write_requests<W: AsyncWrite + Unpin>(
    mut w: W,
    rx: &mut mpsc::UnboundedReceiver<Request>,
    pending: mpsc::UnboundedSender<Written>,
    keepalive: Duration,
    mut stop: oneshot::Receiver<()>,
    lost: Loss,
) {
    // Small request bodies were just encoded and are hot, so copying them
    // into the coalescing buffer is cheap; from 4 KiB up, riding as a
    // `writev` iovec entry beats the copy (measured in round 13).
    let mut out = FrameWriter::with_inline_limit(4 << 10);
    let idle = tokio::time::sleep(keepalive);
    tokio::pin!(idle);
    loop {
        let msg = tokio::select! {
            msg = rx.recv() => match msg {
                Some(msg) => Some(msg),
                None => return,
            },
            () = idle.as_mut() => None,
            _ = &mut stop => return,
        };
        match msg {
            Some(mut msg) => {
                let (mut yielded, mut queued) = (false, 0);
                loop {
                    let (op, body, reply) = msg;
                    if let Err(e) = pending.send((reply, body.len())) {
                        let _ = e.0.0.send(Answered::Unsent(body));
                        return;
                    }
                    queued += body.len();
                    match body {
                        Body::Inline { len, buf } => {
                            out.header(op as u8, len as usize);
                            out.put_slice(&buf[..len as usize]);
                        }
                        Body::Shared(body) => out.frame(op as u8, body),
                    }
                    match rx.try_recv() {
                        Ok(next) => msg = next,
                        // Callers woken by the last reply batch are about
                        // to queue their next request; one scheduler turn
                        // lets this flush carry those too. Only while the
                        // flush is small: large bodies fill a packet each,
                        // and holding them back only delays the server.
                        Err(_) if !yielded && queued < YIELD_BELOW => {
                            yielded = true;
                            tokio::task::yield_now().await;
                            match rx.try_recv() {
                                Ok(next) => msg = next,
                                Err(_) => break,
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
            None => {
                #[cfg(feature = "tracing")]
                tracing::trace!("keepalive ping");
                // The reply goes through the same in-order queue as every
                // request, so the reader matches it; nobody waits on the
                // receiver, and a send to it fails silently.
                let (reply, _discard) = oneshot::channel();
                if pending.send((reply, 0)).is_err() {
                    return;
                }
                out.frame(Op::Ping as u8, Bytes::new());
            }
        }
        // A reader that stopped has given up on what is being written, and a
        // peer that does not read would hold it up for good.
        let flushed = tokio::select! {
            flushed = out.flush(&mut w) => flushed,
            _ = &mut stop => return,
        };
        if let Err(_e) = flushed {
            #[cfg(feature = "tracing")]
            tracing::debug!(error = %_e, "write failed");
            // The reader is told directly (by `gone`, dropped when the
            // writer returns) and fails the callers still queued. Waiting
            // for EOF instead would depend on the peer: dropping a TLS
            // stream's write half (`tokio::io::split`) sends nothing, so a
            // peer that keeps the connection open would leave them hanging.
            lost.record(Failure::Closed);
            return;
        }
        idle.as_mut().reset(Instant::now() + keepalive);
    }
}

/// Have the system drop what it has yet to deliver when the socket is closed.
/// It would go on trying for minutes otherwise, and once the network is back
/// the server would get writes that failed long ago, over the later ones it was
/// sent on another connection.
fn forget_unsent(handle: Option<std::net::TcpStream>) {
    if let Some(Ok(socket)) = handle.map(TcpStream::from_std) {
        let _ = socket.set_zero_linger();
    }
}

/// Reads responses and hands each to the oldest pending caller, until the
/// stream ends, brings nothing for `silence` while someone waits, or the
/// writer stops (`writer_gone` resolves). Records why
/// it stopped before it returns, because returning drops `pending` and
/// that is what wakes the callers who then ask.
async fn read_loop<R: AsyncRead + Unpin>(
    mut r: R,
    handle: Option<std::net::TcpStream>,
    mut pending: mpsc::UnboundedReceiver<Written>,
    silence: Duration,
    stop: oneshot::Sender<()>,
    mut writer_gone: oneshot::Receiver<()>,
    lost: Loss,
) {
    // Dropped on return, which is what stops the writer.
    let _stop = stop;
    let mut reader = FrameReader::new(MAX_FRAME);
    // The caller whose response ended the connection, answered with why
    // only once the loss is recorded, like every other caller it fails.
    let mut last: Option<(Answer, Error)> = None;
    // The clock is looked at a few times in `silence` rather than set again
    // for every answer. `quiet` counts the looks in a row that found someone
    // waiting and nothing read.
    let look = (silence / 4).max(Duration::from_millis(1));
    let clock = tokio::time::sleep(look);
    tokio::pin!(clock);
    let (mut heard, mut quiet) = (false, 0);
    // The oldest caller, once it was taken off `pending` to see how much it
    // sent.
    let mut oldest: Option<Written> = None;
    let why = loop {
        let stop = loop {
            match reader.next_buffered_owned() {
                Ok(Some((status, body))) => {
                    // The writer queues a reply before it sends the request,
                    // so a response with no reply waiting is unsolicited: the
                    // stream is desynchronised and matching can't be trusted.
                    let Some((reply, _)) = oldest.take().or_else(|| pending.try_recv().ok()) else {
                        break Some(Failure::Desync);
                    };
                    let res = match Status::from_u8(status) {
                        Some(status) if status.is_answer() => Ok((status, body)),
                        Some(status) => Err(refused(status, body)),
                        None => {
                            last = Some((reply, Error::InvalidStatus(status)));
                            break Some(Failure::InvalidStatus(status));
                        }
                    };
                    let _ = reply.send(Answered::Reply(res));
                }
                Ok(None) => break None,
                Err(wire::io::FrameTooLarge(n)) => {
                    // Tell the caller why instead of a bare `Closed`; the
                    // stream is desynchronised past this point, so stop. The
                    // fault is the client's limit, not the protocol, so the
                    // next call may reconnect.
                    last = oldest
                        .take()
                        .or_else(|| pending.try_recv().ok())
                        .map(|(reply, _)| (reply, Error::ResponseTooLarge(n)));
                    break Some(Failure::Closed);
                }
            }
        };
        if let Some(why) = stop {
            break why;
        }
        let filled = tokio::select! {
            biased;
            filled = reader.fill(&mut r) => filled,
            // A writer that stopped (a failed write) has already said why.
            _ = &mut writer_gone => break Failure::Closed,
            () = clock.as_mut() => {
                clock.as_mut().reset(Instant::now() + look);
                oldest = oldest.or_else(|| pending.try_recv().ok());
                match &oldest {
                    Some((_, sent)) if !heard => {
                        quiet += 1;
                        let limit = silence + Duration::from_secs((sent / SLOWEST) as u64);
                        // It may have been sent right before the first look.
                        if look * (quiet - 1) >= limit {
                            forget_unsent(handle);
                            break Failure::Io(
                                std::io::ErrorKind::TimedOut,
                                format!("the server said nothing for {limit:?}"),
                            );
                        }
                    }
                    _ => (heard, quiet) = (false, 0),
                }
                continue;
            }
        };
        heard = true;
        match filled {
            Ok(true) => {}
            _ => break Failure::Closed,
        }
    };
    #[cfg(feature = "tracing")]
    if why.is_fatal() {
        tracing::error!(error = %why.error(), "connection dead");
    } else {
        tracing::debug!("connection lost");
    }
    lost.record(why);
    if let Some((reply, e)) = last {
        let _ = reply.send(Answered::Reply(Err(e)));
    }
    // Answer every request the writer handed to the socket, so its caller
    // knows it may have been applied. Closing first means the writer queues
    // nothing more: what it still holds is dropped unwritten.
    pending.close();
    if let Some((reply, _)) = oldest {
        let _ = reply.send(Answered::Reply(Err(Error::Closed)));
    }
    while let Some((reply, _)) = pending.recv().await {
        let _ = reply.send(Answered::Reply(Err(Error::Closed)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A writer that stops hands every request it has not written back to
    /// its caller with the body, which is what lets a write that never
    /// reached the socket be re-issued without keeping a copy.
    #[tokio::test]
    async fn a_stopped_writer_hands_back_its_requests() {
        let (tx, rx) = mpsc::unbounded_channel::<Request>();
        // The reader is gone: the writer stops at the first request.
        let (pending, _) = mpsc::unbounded_channel::<Written>();
        let (_stop_tx, stop) = oneshot::channel();
        let (gone, _gone_rx) = oneshot::channel();
        let mut replies = Vec::new();
        for body in [Body::copy(b"key"), Body::from(Bytes::from(vec![7; 100]))] {
            let (reply, rx) = oneshot::channel();
            tx.send((Op::Set, body, reply)).unwrap();
            replies.push(rx);
        }
        let lost = Loss {
            why: Arc::new(OnceLock::new()),
            setbacks: Arc::new(AtomicU64::new(0)),
        };
        write_loop(
            tokio::io::sink(),
            rx,
            pending,
            Duration::from_secs(60),
            stop,
            gone,
            lost,
        )
        .await;
        let mut back = Vec::new();
        for r in replies {
            match r.await.unwrap() {
                Answered::Unsent(body) => back.push(body.to_vec()),
                Answered::Reply(_) => panic!("answered without being written"),
            }
        }
        assert_eq!(back, [b"key".to_vec(), vec![7; 100]]);
        // And a request sent after it stopped comes back from the channel.
        let (reply, _rx) = oneshot::channel();
        assert!(tx.send((Op::Set, Body::copy(b"late"), reply)).is_err());
    }

    /// And so does one that is being queued at that very moment. Its caller
    /// keeps the channel, so one left in there would never be answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_request_queued_as_the_writer_stops_is_answered() {
        for _ in 0..3000 {
            let (tx, rx) = mpsc::unbounded_channel::<Request>();
            let (pending, _) = mpsc::unbounded_channel::<Written>();
            let (_stop_tx, stop) = oneshot::channel();
            let (gone, _gone_rx) = oneshot::channel();
            let callers: Vec<_> = (0..6)
                .map(|_| {
                    let tx = tx.clone();
                    std::thread::spawn(move || {
                        let mut replies = Vec::new();
                        loop {
                            let (reply, rx) = oneshot::channel();
                            if tx.send((Op::Ping, Body::copy(b""), reply)).is_err() {
                                return replies;
                            }
                            replies.push(rx);
                        }
                    })
                })
                .collect();
            let lost = Loss {
                why: Arc::new(OnceLock::new()),
                setbacks: Arc::new(AtomicU64::new(0)),
            };
            let minute = Duration::from_secs(60);
            write_loop(tokio::io::sink(), rx, pending, minute, stop, gone, lost).await;
            for caller in callers {
                for mut reply in caller.join().unwrap() {
                    let answer = reply.try_recv();
                    assert!(matches!(answer, Ok(Answered::Unsent(_))), "forgotten");
                }
            }
        }
    }

    /// A sink that refuses every write, as a socket the network dropped.
    struct Broken;

    impl AsyncWrite for Broken {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// A failed write ends the connection even when the read side stays
    /// open, as it does over TLS, where dropping the write half of a split
    /// stream sends the peer nothing: the call fails rather than waiting
    /// for a reply that will never come.
    #[tokio::test]
    async fn a_failed_write_fails_the_call_though_the_peer_stays() {
        let (r, _peer) = tokio::io::duplex(64);
        let conn = Conn::spawn(r, Broken, None, &Tcp::new("t"), Arc::new(AtomicU64::new(0)));
        let sent =
            tokio::time::timeout(Duration::from_secs(5), conn.send(Op::Ping, Body::copy(b"")))
                .await
                .expect("the call waited on a connection that cannot write");
        assert!(matches!(sent, Err(Error::Closed)), "{sent:?}");
        assert!(matches!(conn.lost(), Some(Failure::Closed)));
    }
}
