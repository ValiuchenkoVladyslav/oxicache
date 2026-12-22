//! TCP client for oxicache. A [`Client`] owns one connection, is cheap to
//! clone, and pipelines calls from any number of tasks onto it, matching
//! responses in order. It authenticates with a token on connect. Keys are
//! bytes; values are any serde type stored as MessagePack (`rmp-serde`,
//! structs as maps, the same encoding as the TypeScript client, so each can
//! read the other's values). `get` decodes into the type the caller names;
//! there is no byte-level value API.
//!
//! ```ignore
//! let c = Client::connect(addr, "s3cret").await?;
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
//! a getdel, `Option<Expiry>` for a ttl) or with that item's
//! own error, so one refused
//! item does not hide the others.
//!
//! [`Client::compress_above`] has values longer than a threshold stored
//! LZ4-compressed. Compressed values are recognised and read by every
//! client, whatever its own threshold, or none.
//!
//! The server closes a connection silent for its idle timeout (300 s by
//! default), so a client that has sent nothing for
//! [`KEEPALIVE`](oxicache_wire::KEEPALIVE) (100 s) pings on its own.
//!
//! A lost connection (server idle timeout or restart, or the network) is
//! reconnected lazily by the next call, which re-authenticates and re-issues
//! the in-flight calls once: every call not yet written, and the reads (get,
//! ttl, ping) that were. A set, add, del, getdel, expire, persist, lease get or
//! set, or batch that may have
//! reached the server fails with [`Error::Closed`] instead, since repeating it could change its
//! answer (a del that removed the key would report it absent) or undo a
//! newer write. Failed attempts back off from 100 ms to 5 s. A refused token
//! or a server that does not speak the protocol is permanent: the client is
//! dead and every call fails with that error. Status, encoding and decoding
//! errors are the call's alone; the connection stays.
//!
//! A [`Cluster`] spreads the keyspace over several servers: the same calls,
//! with each key's server picked by consistent hashing, and a server that
//! cannot be reached dropped from the ring until it is back. Its servers are
//! a list, or what a DNS name answers ([`Cluster::discover`]): SRV records
//! ([`Dns`], `srv` with the `dns` feature) or addresses.
//!
//! A server started with `OXICACHE_TLS_CERT` speaks TLS; connect with
//! [`Client::connect_tls`] and a [`Tls`] naming what to trust and who the
//! server must be.
//!
//! The `tracing` feature (off by default) emits connection-lifecycle events
//! under the `oxicache_client` target: connects at DEBUG, reconnects at INFO,
//! failed attempts and their backoff at WARN, fatal errors at ERROR,
//! keepalive pings at TRACE. A cluster's DNS lookups that fail are WARN, and
//! the servers they add or remove INFO. Requests are never traced.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use oxicache_wire::io::{BUF, FrameReader, FrameWriter};
use oxicache_wire::{self as wire, Op, Status};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time::Instant;
use tokio_rustls::TlsConnector;

mod cluster;
pub mod cmd;
mod dns;
mod lz4;
mod ring;

pub use cluster::{Cluster, Failover};
use cmd::Via;
pub use cmd::{Get, Set};
pub use dns::Dns;
pub use rustls;
pub use rustls_pki_types::ServerName;

#[derive(Debug, thiserror::Error)]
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
    #[error("reading {}: {source}", path.display())]
    Pem {
        path: std::path::PathBuf,
        source: rustls_pki_types::pem::Error,
    },
    #[error("tls: {0}")]
    Tls(#[from] rustls::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Largest response body accepted from the server.
const MAX_FRAME: usize = wire::MAX_FRAME;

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

thread_local! {
    /// Where [`Client::set`] serialises a body before copying it out.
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

/// How to speak TLS to the server: what its certificate must chain to
/// and the name (DNS or IP) it must be issued for. Build one with
/// [`Tls::trusting`] for a private CA, or fill the fields with any
/// [`rustls::ClientConfig`] (system roots, client certificates, …).
#[derive(Clone)]
pub struct Tls {
    pub server_name: ServerName<'static>,
    pub config: Arc<rustls::ClientConfig>,
}

impl Tls {
    /// Trust the CA certificates in the PEM file `ca` and require the
    /// server's certificate to be issued for `server_name`. TLS 1.3 only,
    /// like the server.
    pub fn trusting(ca: &Path, server_name: ServerName<'static>) -> Result<Self> {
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
            server_name,
            config: Arc::new(config),
        })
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
}

impl Addr {
    /// Read `host:port`; `None` if it is not that. An IPv6 address without
    /// brackets is not: its last group could be the port.
    pub(crate) fn parse(s: &str) -> Option<Self> {
        if let Ok(addr) = s.parse() {
            return Some(Self::Ip(addr));
        }
        let (host, port) = s.rsplit_once(':')?;
        port.parse::<u16>().ok()?;
        (!host.is_empty() && !host.contains([':', '[', ']'])).then(|| Self::Name(s.into()))
    }

    /// Open a TCP connection, trying every address a name resolves to in
    /// turn, as [`TcpStream::connect`] does.
    async fn connect(&self) -> std::io::Result<TcpStream> {
        match self {
            Self::Ip(addr) => TcpStream::connect(addr).await,
            Self::Name(name) => TcpStream::connect(&**name).await,
        }
    }
}

impl std::fmt::Display for Addr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ip(addr) => addr.fmt(f),
            Self::Name(name) => f.write_str(name),
        }
    }
}

/// A connection to one server, kept alive across losses: cheap to clone,
/// shared by any number of tasks. See the crate docs for what is retried.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
    /// The longest encoded value stored as it is; [`lz4::OFF`] for any.
    compress_above: usize,
}

/// An error no reconnect can fix: once seen, the client is dead and every
/// call fails with it.
#[derive(Clone)]
enum Fatal {
    /// The token was refused on (re)connect: rotated or wrong, and no
    /// amount of reconnecting will change the server's mind.
    Unauthorized(String),
    /// The server sent a status byte the protocol does not have.
    InvalidStatus(u8),
    /// The server sent a frame nobody asked for: matching can't be trusted.
    Desync,
}

impl Fatal {
    fn error(&self) -> Error {
        match self {
            Self::Unauthorized(message) => Error::Status {
                status: Status::Unauthorized,
                message: message.clone(),
            },
            Self::InvalidStatus(b) => Error::InvalidStatus(*b),
            Self::Desync => Error::Closed,
        }
    }

    /// Whether a failed connect + AUTH is worth trying again.
    fn of(err: &Error) -> Option<Self> {
        match err {
            Error::Status {
                status: Status::Unauthorized,
                message,
            } => Some(Self::Unauthorized(message.clone())),
            Error::InvalidStatus(b) => Some(Self::InvalidStatus(*b)),
            _ => None,
        }
    }
}

/// Why a connection ended, recorded by the I/O task that ended it before
/// the callers waiting on it are woken, so they know whether to reconnect.
#[derive(Clone)]
enum Lost {
    /// EOF, reset, I/O error, oversized response: the next call reconnects.
    Transient,
    Fatal(Fatal),
}

/// Where a connection's I/O tasks record why it ended: the reason, set
/// once, and the client's count of such endings, bumped by the task whose
/// reason sticks, so one lost connection counts once however many calls
/// it fails.
#[derive(Clone)]
struct Loss {
    why: Arc<OnceLock<Lost>>,
    setbacks: Arc<AtomicU64>,
}

impl Loss {
    /// Record why the connection ended, unless the other task already did.
    /// Done before any caller it fails is woken, so that caller reads the
    /// count with this loss in it.
    fn record(&self, why: Lost) {
        if self.why.set(why).is_ok() {
            self.setbacks.fetch_add(1, Ordering::Release);
        }
    }
}

/// A transient reason a connect + AUTH failed, kept in a form every caller
/// waiting on that attempt can be handed (an [`Error`] is not `Clone`).
#[derive(Clone)]
enum Setback {
    Io(std::io::ErrorKind, String),
    /// The server hung up before answering AUTH.
    Closed,
    /// A status other than `Unauthorized` to AUTH; not our server's doing,
    /// but not proof of a different protocol either.
    Status(Status, String),
    ResponseTooLarge(usize),
}

impl Setback {
    fn error(&self) -> Error {
        match self {
            Self::Io(kind, message) => Error::Io(std::io::Error::new(*kind, message.clone())),
            Self::Closed => Error::Closed,
            Self::Status(status, message) => Error::Status {
                status: *status,
                message: message.clone(),
            },
            Self::ResponseTooLarge(n) => Error::ResponseTooLarge(*n),
        }
    }
}

/// Why a connect + AUTH failed: for good, or for now.
enum Failed {
    Fatal(Fatal),
    Setback(Setback),
}

impl Failed {
    /// Every error AUTH can produce; decoding and counting never happen
    /// on an empty reply, so those variants read as a hang-up.
    fn of(err: Error) -> Self {
        if let Some(fatal) = Fatal::of(&err) {
            return Self::Fatal(fatal);
        }
        Self::Setback(match err {
            Error::Io(e) => Setback::Io(e.kind(), e.to_string()),
            Error::Status { status, message } => Setback::Status(status, message),
            Error::ResponseTooLarge(n) => Setback::ResponseTooLarge(n),
            _ => Setback::Closed,
        })
    }

    fn error(&self) -> Error {
        match self {
            Self::Fatal(f) => f.error(),
            Self::Setback(s) => s.error(),
        }
    }
}

/// One live socket: the channel to its writer task and the tasks
/// themselves, aborted when the connection is replaced or the client
/// dropped.
struct Conn {
    tx: mpsc::Sender<Request>,
    lost: Arc<OnceLock<Lost>>,
    writer: tokio::task::JoinHandle<()>,
    reader: tokio::task::JoinHandle<()>,
}

impl Conn {
    /// Connect and authenticate; the tasks are running when this returns.
    async fn open(
        addr: &Addr,
        tls: Option<&Tls>,
        token: &Bytes,
        keepalive: Duration,
        setbacks: &Arc<AtomicU64>,
    ) -> std::result::Result<Arc<Self>, Failed> {
        let conn = Self::connect(addr, tls, keepalive, setbacks)
            .await
            .map_err(Failed::of)?;
        match conn.send(Op::Auth, token.clone().into()).await {
            Ok(_) => Ok(conn),
            // Hung up during AUTH: the reader knows whether the server
            // was speaking another protocol, which is as final as a refused
            // token.
            Err(Error::Closed) => Err(match conn.verdict() {
                Lost::Fatal(f) => Failed::Fatal(f),
                Lost::Transient => Failed::Setback(Setback::Closed),
            }),
            Err(e) => Err(Failed::of(e)),
        }
    }

    /// A failed handshake (refused certificate included) is an I/O error
    /// like a refused connection: worth another try later, since the server
    /// may be restarted with a certificate this client trusts.
    async fn connect(
        addr: &Addr,
        tls: Option<&Tls>,
        keepalive: Duration,
        setbacks: &Arc<AtomicU64>,
    ) -> Result<Arc<Self>> {
        let stream = addr.connect().await?;
        stream.set_nodelay(true)?;

        if let Some(tls) = tls {
            let stream = TlsConnector::from(tls.config.clone())
                .connect(tls.server_name.clone(), stream)
                .await?;
            let (r, w) = tokio::io::split(stream);
            Ok(Self::spawn(r, w, keepalive, setbacks.clone()))
        } else {
            let (r, w) = stream.into_split();
            Ok(Self::spawn(r, w, keepalive, setbacks.clone()))
        }
    }

    /// Start the I/O tasks on a connected stream.
    fn spawn<R, W>(r: R, w: W, keepalive: Duration, setbacks: Arc<AtomicU64>) -> Arc<Self>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (tx, rx) = mpsc::channel::<Request>(1024);
        let (pending_tx, pending_rx) = mpsc::unbounded_channel::<Answer>();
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
            keepalive,
            stop_rx,
            gone_tx,
            loss.clone(),
        ));
        let reader = tokio::spawn(read_loop(r, pending_rx, stop_tx, gone_rx, loss));
        Arc::new(Self {
            tx,
            lost,
            writer,
            reader,
        })
    }

    /// Queue one request and wait for its reply. `Closed` means this
    /// connection is gone, nothing else does.
    async fn send(&self, op: Op, body: Body) -> Result<(Status, Bytes)> {
        self.try_send(op, body).await.unwrap_or(Err(Error::Closed))
    }

    /// [`send`](Self::send), telling a request that never reached the
    /// socket (`Unsent`, so re-issuing it cannot apply it twice) from one
    /// that may have (`Closed`).
    async fn try_send(
        &self,
        op: Op,
        body: Body,
    ) -> std::result::Result<Result<(Status, Bytes)>, Unsent> {
        let (reply, rx) = oneshot::channel();
        if let Err(e) = self.tx.send((op, body, reply)).await {
            return Err(Unsent(Some(e.0.1)));
        }
        // The reader answers every request handed to the socket, `Closed`
        // if the connection went first; the writer hands back the ones it
        // still held when it stopped, and a reply dropped unanswered was
        // still queued in a writer that died.
        match rx.await {
            Ok(Answered::Reply(res)) => Ok(res),
            Ok(Answered::Unsent(body)) => Err(Unsent(Some(body))),
            Err(_) => Err(Unsent(None)),
        }
    }

    /// Why this connection ended, if it has; `None` while it is live.
    fn lost(&self) -> Option<Lost> {
        self.lost.get().cloned()
    }

    /// A connection whose caller saw `Closed` is gone even if neither task
    /// has said why yet.
    fn verdict(&self) -> Lost {
        self.lost().unwrap_or(Lost::Transient)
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
    Dead(Fatal),
}

/// When the next reconnect may start, and how long the one after it waits
/// if this one fails too.
struct Backoff {
    delay: Duration,
    not_before: Instant,
    /// What the last attempt failed with, for callers that were waiting on
    /// it; `None` after a success.
    last: Option<Setback>,
}

impl Backoff {
    /// Ready now: the attempt after a loss is immediate, only repeated
    /// failures wait.
    fn fresh() -> Self {
        Self {
            delay: BACKOFF_MIN,
            not_before: Instant::now(),
            last: None,
        }
    }

    fn failed(&mut self, setback: Setback) {
        self.not_before = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(BACKOFF_MAX);
        self.last = Some(setback);
    }
}

/// The connection supervisor. `link` is all the hot path touches (one read
/// lock, one `Arc` clone); `slow` is taken only to reconnect, so concurrent
/// callers that find the link down wait for the one attempt in progress.
struct Inner {
    addr: Addr,
    tls: Option<Tls>,
    token: Bytes,
    keepalive: Duration,
    link: RwLock<Link>,
    slow: Mutex<Backoff>,
    /// Bumped when an attempt ends, so a caller that queued on `slow`
    /// meanwhile shares its outcome instead of making its own.
    attempts: AtomicU64,
    reconnects: AtomicU64,
    /// Connections lost plus connect attempts failed: what a
    /// [`Cluster`] counts failures by, so that the calls one lost
    /// connection fails are one failure, not one each.
    setbacks: Arc<AtomicU64>,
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

    /// Get a live connection after `failed` (the one the caller was on, or
    /// `None` if it found the link down) stopped answering: the one another
    /// caller already opened, or a new one. Errors are the attempt's, and
    /// a fatal one is remembered for every later call.
    async fn recover(&self, failed: Option<&Arc<Conn>>) -> Result<Arc<Conn>> {
        let seen = self.attempts.load(Ordering::Acquire);
        let mut backoff = self.slow.lock().await;
        // Under `slow` the link is settled: the caller that got here first
        // has already replaced or condemned it, or failed trying.
        let settled = match &*self.link.read().unwrap_or_else(PoisonError::into_inner) {
            Link::Up(c) => match (c.lost(), failed) {
                (Some(Lost::Fatal(f)), _) => Some(Err(f)),
                (Some(Lost::Transient), _) => None,
                // The writer saw the loss and nobody has recorded why yet.
                (None, Some(f)) if Arc::ptr_eq(c, f) => None,
                (None, _) => Some(Ok(c.clone())),
            },
            Link::Down => None,
            Link::Dead(f) => Some(Err(f.clone())),
        };
        match settled {
            Some(Ok(conn)) => return Ok(conn),
            Some(Err(fatal)) => {
                self.set_link(Link::Dead(fatal.clone()));
                return Err(fatal.error());
            }
            None => self.set_link(Link::Down),
        }
        // An attempt ended while this caller was queued: its failure is
        // this caller's too, rather than the start of a second one.
        if self.attempts.load(Ordering::Acquire) != seen
            && let Some(last) = &backoff.last
        {
            return Err(last.error());
        }
        tokio::time::sleep_until(backoff.not_before).await;
        let outcome = Conn::open(
            &self.addr,
            self.tls.as_ref(),
            &self.token,
            self.keepalive,
            &self.setbacks,
        )
        .await;
        if outcome.is_err() {
            // Before `attempts`, so a caller that shares this outcome
            // reads the count with it in.
            self.setbacks.fetch_add(1, Ordering::Release);
        }
        self.attempts.fetch_add(1, Ordering::Release);
        match outcome {
            Ok(conn) => {
                #[cfg(feature = "tracing")]
                tracing::info!(addr = %self.addr, "reconnected");
                self.set_link(Link::Up(conn.clone()));
                *backoff = Backoff::fresh();
                self.reconnects.fetch_add(1, Ordering::Relaxed);
                Ok(conn)
            }
            Err(failed) => {
                match &failed {
                    Failed::Fatal(fatal) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(addr = %self.addr, error = %fatal.error(), "client dead");
                        self.set_link(Link::Dead(fatal.clone()));
                    }
                    Failed::Setback(setback) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            addr = %self.addr,
                            error = %setback.error(),
                            retry_in = ?backoff.delay,
                            "reconnect failed"
                        );
                        backoff.failed(setback.clone());
                    }
                }
                Err(failed.error())
            }
        }
    }
}

impl Client {
    /// Connect and authenticate with `token` before returning; a wrong
    /// token is an [`Error::Status`] with `Unauthorized`.
    pub async fn connect(addr: SocketAddr, token: impl AsRef<[u8]>) -> Result<Self> {
        Self::connect_with(addr, None, token, wire::KEEPALIVE).await
    }

    /// [`connect`](Self::connect) over TLS: the handshake happens first,
    /// checking the server against `tls`, and every reconnect repeats it.
    /// A failed handshake is an [`Error::Io`].
    pub async fn connect_tls(addr: SocketAddr, tls: Tls, token: impl AsRef<[u8]>) -> Result<Self> {
        Self::connect_with(addr, Some(tls), token, wire::KEEPALIVE).await
    }

    /// A client that has not connected yet: the first call opens the
    /// connection and authenticates, exactly as a reconnect does. A
    /// [`Cluster`] builds its servers this way, so one that is down when
    /// the cluster starts is a server to retry rather than a missing
    /// client.
    pub(crate) fn lazy(addr: Addr, tls: Option<Tls>, token: Bytes, keepalive: Duration) -> Self {
        assert!(!keepalive.is_zero(), "a zero keepalive would ping non-stop");
        Self {
            inner: Self::inner(
                addr,
                tls,
                token,
                keepalive,
                Link::Down,
                Arc::new(AtomicU64::new(0)),
            ),
            compress_above: lz4::OFF,
        }
    }

    fn inner(
        addr: Addr,
        tls: Option<Tls>,
        token: Bytes,
        keepalive: Duration,
        link: Link,
        setbacks: Arc<AtomicU64>,
    ) -> Arc<Inner> {
        Arc::new(Inner {
            addr,
            tls,
            token,
            keepalive,
            link: RwLock::new(link),
            slow: Mutex::new(Backoff::fresh()),
            attempts: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            setbacks,
        })
    }

    /// [`connect`](Self::connect) or [`connect_tls`](Self::connect_tls) with
    /// a heartbeat interval other than [`KEEPALIVE`](wire::KEEPALIVE): after
    /// `keepalive` without a write the client pings so the server's idle
    /// timeout does not close it. Only tests against a server with a short
    /// idle timeout need this.
    #[doc(hidden)]
    pub async fn connect_with(
        addr: SocketAddr,
        tls: Option<Tls>,
        token: impl AsRef<[u8]>,
        keepalive: Duration,
    ) -> Result<Self> {
        assert!(!keepalive.is_zero(), "a zero keepalive would ping non-stop");
        let token = Bytes::copy_from_slice(token.as_ref());
        let setbacks = Arc::new(AtomicU64::new(0));
        let addr = Addr::Ip(addr);
        let conn = Conn::open(&addr, tls.as_ref(), &token, keepalive, &setbacks)
            .await
            .map_err(|f| f.error())?;
        #[cfg(feature = "tracing")]
        tracing::debug!(%addr, "connected");
        Ok(Self {
            inner: Self::inner(addr, tls, token, keepalive, Link::Up(conn), setbacks),
            compress_above: lz4::OFF,
        })
    }

    /// Store values whose MessagePack is longer than `bytes` LZ4-compressed,
    /// if that makes them smaller; without this, none are. It applies to
    /// what this handle and clones made of it later store, by `set` and in
    /// batches. Reading needs no setting: every client decompresses what
    /// it finds compressed, so clients may differ in their thresholds. The
    /// exception is the TypeScript client over HTTP, which cannot: it logs
    /// an error and takes the value for a miss.
    ///
    /// ```ignore
    /// let c = Client::connect(addr, "s3cret").await?.compress_above(4096);
    /// ```
    #[must_use = "this returns the client that compresses"]
    pub fn compress_above(mut self, bytes: usize) -> Self {
        self.compress_above = bytes;
        self
    }

    /// How many times the connection has been re-established.
    #[doc(hidden)]
    pub fn reconnects(&self) -> u64 {
        self.inner.reconnects.load(Ordering::Relaxed)
    }

    /// Connections lost plus connect attempts failed so far. A call that
    /// failed for want of a connection reads it after it returns: every
    /// call one lost connection (or one failed attempt) fails reads the
    /// same count, which is how a [`Cluster`] tells one failure from many.
    pub(crate) fn setbacks(&self) -> u64 {
        self.inner.setbacks.load(Ordering::Acquire)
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

    /// One request, re-issued once if its connection is lost and it was
    /// never written or is a read. A write or delete that may have reached
    /// the server is not repeated, so its answer is never one its own first
    /// copy caused. Only a read keeps a copy of its body for that (a key,
    /// inline); an unsent request's body comes back from the connection.
    async fn call(&self, op: Op, body: impl Into<Body>) -> Result<(Status, Bytes)> {
        let body = body.into();
        if body.len() > MAX_FRAME {
            return Err(Error::RequestTooLarge(body.len()));
        }
        let inner = &self.inner;
        // Reconnecting is boxed: it is rare, and its state (a connect, a
        // TLS handshake) inline would make every call's future several
        // times larger, too large for the allocator's per-thread cache
        // once awaiting a request boxes it.
        let conn = match inner.current()? {
            Some(conn) => conn,
            None => Box::pin(inner.recover(None)).await?,
        };
        let read = matches!(op, Op::Get | Op::Ttl | Op::Ping).then(|| body.clone());
        let again = match conn.try_send(op, body).await {
            Ok(Err(Error::Closed)) => read,
            Ok(res) => return res,
            Err(Unsent(again)) => again,
        };
        let Some(body) = again else {
            return Err(Error::Closed);
        };
        // The last attempt: `send` answers an unsent request with `Closed`.
        Box::pin(inner.recover(Some(&conn)))
            .await?
            .send(op, body)
            .await
    }

    /// Round-trip an empty request; resolves once the server has answered.
    pub async fn ping(&self) -> Result<()> {
        self.call(Op::Ping, Body::copy(&[])).await?;
        Ok(())
    }

    /// A GET of `key`, decoded as `V`: awaited, the value under `key`,
    /// `None` if there is none. [`Get::lease`] asks for a lease on a miss.
    pub fn get<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Get<'_, V> {
        Get::new(Via::Client(self), key.as_ref())
    }

    /// A SET of `value` under `key`: awaited, it replaces what was there,
    /// with no expiry unless [`Set::ex`] gives it one (and [`Set::early`]
    /// an early refresh window); with [`Set::lease`] it stores only while
    /// that lease holds.
    ///
    /// ```ignore
    /// c.set("session:9", &token).ex(Duration::from_secs(1800)).await?;
    /// ```
    pub fn set<K: AsRef<[u8]>, V: Serialize>(&self, key: K, value: V) -> Set<'_, K, V> {
        Set::new(Via::Client(self), key, value)
    }

    /// Remove `key`; whether there was anything to remove.
    pub async fn del(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        let (status, body) = self.call(Op::Del, Body::copy(key.as_ref())).await?;
        bool::reply(status, body)
    }

    /// Remove `key` and return the value it held, decoded as `V`; `None` if
    /// there was none. Read and removal are one step on the server, so of
    /// several callers racing for a key exactly one gets its value. The key
    /// is gone even if the value does not decode as `V`.
    pub async fn getdel<V: DeserializeOwned>(&self, key: impl AsRef<[u8]>) -> Result<Option<V>> {
        let (status, body) = self.call(Op::GetDel, Body::copy(key.as_ref())).await?;
        Option::<V>::reply(status, body)
    }

    /// Give `key` a TTL of `ttl` from now, keeping its value: whether `key`
    /// is cached. memcached's `touch`: only the expiry changes, not the
    /// value, an early refresh window it was set with, or a lease on it.
    /// An expired key is not cached, and stays expired.
    pub async fn expire(&self, key: impl AsRef<[u8]>, ttl: Duration) -> Result<bool> {
        let body = wire::encode_expire(key.as_ref(), ttl_ms(ttl));
        let (status, body) = self.call(Op::Expire, body).await?;
        bool::reply(status, body)
    }

    /// Take the TTL off `key`, keeping its value: whether `key` is cached.
    pub async fn persist(&self, key: impl AsRef<[u8]>) -> Result<bool> {
        let (status, body) = self.call(Op::Persist, Body::copy(key.as_ref())).await?;
        bool::reply(status, body)
    }

    /// When `key` expires: `None` if it is not cached.
    pub async fn ttl(&self, key: impl AsRef<[u8]>) -> Result<Option<Expiry>> {
        let (status, body) = self.call(Op::Ttl, Body::copy(key.as_ref())).await?;
        Option::<Expiry>::reply(status, body)
    }

    /// Send every item of `batch` in one request and answer each in order.
    /// An empty batch is a round trip that answers nothing.
    pub async fn batch(&self, batch: Batch) -> Result<Outcome> {
        let n = batch.enc.len();
        if n > wire::MAX_ITEMS {
            return Err(Error::TooManyItems(n));
        }
        self.batch_body(batch.finish(self.compress_above)?, n).await
    }

    /// Send an encoded BATCH body of `n` items and index the replies. A
    /// [`Cluster`] splits a batch into one body per server and lands here
    /// for the server that gets all of it.
    pub(crate) async fn batch_body(&self, body: Bytes, n: usize) -> Result<Outcome> {
        let (_, body) = self.call(Op::Batch, body).await?;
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
        Ok(Outcome { body, index })
    }
}

/// Items for one [`Client::batch`] call, in the order they are added.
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
        self.enc.set_with(key.as_ref(), |out| {
            rmp_serde::encode::write_named(&mut out.writer(), &value)
        })?;
        Ok(self.slot())
    }

    /// Store `value` under `key` for `ttl`, as [`Set::ex`] does;
    /// encoding happens now, as for [`set`](Self::set).
    pub fn set_ex<V: Serialize>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: V,
        ttl: Duration,
    ) -> Result<Slot<()>> {
        self.enc
            .set_ex_with(key.as_ref(), Some(ttl_ms(ttl)), |out| {
                rmp_serde::encode::write_named(&mut out.writer(), &value)
            })?;
        Ok(self.slot())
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
        let ttl = (ttl_ms(ttl), early_ms(early));
        self.enc.set_xf_with(key.as_ref(), Some(ttl), |out| {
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
        self.add_xf(key.as_ref(), value, ttl_ms(ttl), early_ms(early))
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
    /// the outcome is read, as [`Client::getdel`] does.
    pub fn getdel<V: DeserializeOwned>(&mut self, key: impl AsRef<[u8]>) -> Slot<Option<V>> {
        self.enc.getdel(key.as_ref());
        self.slot()
    }

    /// Give `key` a TTL of `ttl`, as [`Client::expire`] does.
    pub fn expire(&mut self, key: impl AsRef<[u8]>, ttl: Duration) -> Slot<bool> {
        self.enc.expire(key.as_ref(), ttl_ms(ttl));
        self.slot()
    }

    /// Take the TTL off `key`, as [`Client::persist`] does.
    pub fn persist(&mut self, key: impl AsRef<[u8]>) -> Slot<bool> {
        self.enc.persist(key.as_ref());
        self.slot()
    }

    /// When `key` expires, as [`Client::ttl`] answers.
    pub fn ttl(&mut self, key: impl AsRef<[u8]>) -> Slot<Option<Expiry>> {
        self.enc.ttl(key.as_ref());
        self.slot()
    }
}

/// When a cached key expires, as [`Client::ttl`] answers.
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
/// [`Set::lease`] hands back to store the refill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LeaseToken(u64);

impl LeaseToken {
    /// The token as the wire carries it.
    pub fn get(self) -> u64 {
        self.0
    }

    /// A token from its wire form, as [`get`](Self::get) gave it.
    pub fn new(token: u64) -> Self {
        Self(token)
    }
}

impl<V: DeserializeOwned> Lease<V> {
    fn reply(status: Status, body: Bytes) -> Result<Self> {
        match status {
            Status::Ok => Ok(Self::Hit(lz4::decode(&body)?)),
            Status::Lease => Ok(Self::Won(LeaseToken(wire::lease_token(&body)?))),
            Status::Retry => Ok(Self::Wait(Duration::from_millis(u64::from(
                wire::retry_ms(&body)?,
            )))),
            Status::NotFound => Ok(Self::Miss),
            other => Err(refused(other, body)),
        }
    }
}

/// A lease's length as the wire carries it: whole milliseconds, rounded
/// up, at most `u32::MAX` (the server keeps at most an hour).
fn lease_ms(lease: Duration) -> u32 {
    u32::try_from(lease.as_nanos().div_ceil(1_000_000)).unwrap_or(u32::MAX)
}

/// A TTL as the wire carries it: whole milliseconds, rounded up, at least
/// one — zero on the wire means no expiry, which a TTL never asks for.
fn ttl_ms(ttl: Duration) -> u64 {
    u64::try_from(ttl.as_nanos().div_ceil(1_000_000))
        .unwrap_or(u64::MAX)
        .max(1)
}

/// An early refresh window as the wire carries it: whole milliseconds,
/// rounded up, at most `u32::MAX` (the server keeps less than that); zero
/// is none.
fn early_ms(early: Duration) -> u32 {
    u32::try_from(early.as_nanos().div_ceil(1_000_000)).unwrap_or(u32::MAX)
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
    pub fn get<T: Reply>(&self, slot: Slot<T>) -> Result<T> {
        // A slot only comes from the batch this outcome answers, and the
        // count was checked when it arrived.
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
/// `Option<Expiry>` for a ttl. Implemented here for exactly those.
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
    mut rx: mpsc::Receiver<Request>,
    pending: mpsc::UnboundedSender<Answer>,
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
    while let Ok((_, body, reply)) = rx.try_recv() {
        let _ = reply.send(Answered::Unsent(body));
    }
}

async fn write_requests<W: AsyncWrite + Unpin>(
    mut w: W,
    rx: &mut mpsc::Receiver<Request>,
    pending: mpsc::UnboundedSender<Answer>,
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
                    if let Err(e) = pending.send(reply) {
                        let _ = e.0.send(Answered::Unsent(body));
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
                if pending.send(reply).is_err() {
                    return;
                }
                out.frame(Op::Ping as u8, Bytes::new());
            }
        }
        if let Err(_e) = out.flush(&mut w).await {
            #[cfg(feature = "tracing")]
            tracing::debug!(error = %_e, "write failed");
            // The reader is told directly (by `gone`, dropped when the
            // writer returns) and fails the callers still queued. Waiting
            // for EOF instead would depend on the peer: dropping a TLS
            // stream's write half (`tokio::io::split`) sends nothing, so a
            // peer that keeps the connection open would leave them hanging.
            lost.record(Lost::Transient);
            return;
        }
        idle.as_mut().reset(Instant::now() + keepalive);
    }
}

/// Reads responses and hands each to the oldest pending caller, until the
/// stream ends or the writer stops (`writer_gone` resolves). Records why
/// it stopped before it returns, because returning drops `pending` and
/// that is what wakes the callers who then ask.
async fn read_loop<R: AsyncRead + Unpin>(
    mut r: R,
    mut pending: mpsc::UnboundedReceiver<Answer>,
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
    let why = loop {
        let stop = loop {
            match reader.next_buffered_owned() {
                Ok(Some((status, body))) => {
                    // The writer queues a reply before it sends the request,
                    // so a response with no reply waiting is unsolicited: the
                    // stream is desynchronised and matching can't be trusted.
                    let Ok(reply) = pending.try_recv() else {
                        break Some(Lost::Fatal(Fatal::Desync));
                    };
                    let res = match Status::from_u8(status) {
                        Some(status) if status.is_answer() => Ok((status, body)),
                        Some(status) => Err(refused(status, body)),
                        None => {
                            last = Some((reply, Error::InvalidStatus(status)));
                            break Some(Lost::Fatal(Fatal::InvalidStatus(status)));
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
                    last = pending
                        .try_recv()
                        .ok()
                        .map(|reply| (reply, Error::ResponseTooLarge(n)));
                    break Some(Lost::Transient);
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
            _ = &mut writer_gone => break Lost::Transient,
        };
        match filled {
            Ok(true) => {}
            _ => break Lost::Transient,
        }
    };
    #[cfg(feature = "tracing")]
    match &why {
        Lost::Transient => tracing::debug!("connection lost"),
        Lost::Fatal(f) => tracing::error!(error = %f.error(), "connection dead"),
    }
    lost.record(why);
    if let Some((reply, e)) = last {
        let _ = reply.send(Answered::Reply(Err(e)));
    }
    // Answer every request the writer handed to the socket, so its caller
    // knows it may have been applied. Closing first means the writer queues
    // nothing more: what it still holds is dropped unwritten.
    pending.close();
    while let Ok(reply) = pending.try_recv() {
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
        let (tx, rx) = mpsc::channel::<Request>(8);
        // The reader is gone: the writer stops at the first request.
        let (pending, _) = mpsc::unbounded_channel::<Answer>();
        let (_stop_tx, stop) = oneshot::channel();
        let (gone, _gone_rx) = oneshot::channel();
        let mut replies = Vec::new();
        for body in [Body::copy(b"key"), Body::from(Bytes::from(vec![7; 100]))] {
            let (reply, rx) = oneshot::channel();
            tx.send((Op::Set, body, reply)).await.unwrap();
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
        assert!(
            tx.send((Op::Set, Body::copy(b"late"), reply))
                .await
                .is_err()
        );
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
        let conn = Conn::spawn(
            r,
            Broken,
            Duration::from_secs(60),
            Arc::new(AtomicU64::new(0)),
        );
        let sent =
            tokio::time::timeout(Duration::from_secs(5), conn.send(Op::Ping, Body::copy(b"")))
                .await
                .expect("the call waited on a connection that cannot write");
        assert!(matches!(sent, Err(Error::Closed)), "{sent:?}");
        assert!(matches!(conn.lost(), Some(Lost::Transient)));
    }
}
