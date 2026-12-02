//! TCP front end: the protocol side. Configuration ([`Options`]), the
//! connection budget, and what a connection does with the bytes it has read —
//! authenticate, then route every complete frame to the cache and append the
//! replies — independent of how the bytes move. The I/O itself is
//! [`crate::uring`]: one io_uring per worker thread.
//!
//! Requests are answered in order. Request bodies are zero-copy slices of the
//! read buffer; replies are sent once the buffered input has been drained, so
//! pipelined requests share one send each way.
//!
//! A connection must authenticate with one `Auth` frame before anything
//! else; the check is a single well-predicted branch per frame afterwards.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use crossbeam_epoch as epoch;
use oxicache_wire::io::{FrameReader, FrameWriter};
use oxicache_wire::{self as wire, Op, Status};
use tracing::warn;

use crate::cache::{Cache, Entry};
use crate::error::{Error, Result};
use crate::metrics::Metrics;
use crate::uring::Running;

/// Largest request body accepted from an authenticated peer.
pub const MAX_FRAME: usize = wire::MAX_FRAME;
/// Largest frame accepted before authentication: room for a token, nothing
/// more, so an unauthenticated peer cannot make the server buffer much.
pub const MAX_AUTH_FRAME: usize = 4 << 10;
/// Largest response body produced. A `GET` may name the same large key many
/// times, so the total is bounded here rather than by the request size; it
/// matches what the client accepts.
pub const MAX_RESPONSE: usize = wire::MAX_FRAME;
/// Hard cap from accept to a successful AUTH (a TLS handshake included). It
/// is not configurable: an unauthenticated peer gets no say in how long it
/// may sit on a connection slot, and the idle timeout (which it could keep
/// resetting with partial input) does not apply until it has authenticated.
pub const AUTH_TIMEOUT: Duration = Duration::from_secs(30);

/// Settings for [`Server::bind`]. Build with [`Options::new`] and the
/// setters; a clone shares the connection budget and the counters with the
/// original.
#[derive(Clone)]
pub struct Options {
    /// Shared secret every connection must present in an `Auth` frame before
    /// its first request. Must not be empty: there is no unauthenticated
    /// mode.
    pub token: Box<[u8]>,
    /// Close a connection that sends nothing (or does not read its replies)
    /// for this long. `None` never closes.
    pub idle_timeout: Option<Duration>,
    /// Cap on open connections across every server bound with this
    /// `Options`; `None` is unlimited.
    pub limit: Option<Arc<ConnLimit>>,
    /// Serve TLS with this configuration (see
    /// [`tls::server_config`](crate::tls::server_config)); `None` is plain
    /// TCP. The handshake counts against the [`AUTH_TIMEOUT`].
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Operation counters, rendered by [`Running::metrics`]. A clone shares
    /// them, like the connection budget.
    pub metrics: Arc<Metrics>,
    /// I/O worker threads, each with its own io_uring (default: one per CPU).
    pub threads: NonZeroUsize,
    /// Longest a latency-bound worker spins for the next request before it
    /// sleeps (default [`DEFAULT_SPIN`]); zero never spins. At most one
    /// worker spins at a time.
    pub spin: Duration,
    /// [`AUTH_TIMEOUT`], shortened only by this crate's own tests.
    auth_timeout: Duration,
}

/// Idle timeout every `Options` starts with: three client heartbeats
/// ([`wire::KEEPALIVE`], 100 s), so a client on the default interval stays
/// connected even if two pings in a row are lost or late.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(3 * wire::KEEPALIVE.as_secs());
/// Spin window every `Options` starts with.
pub const DEFAULT_SPIN: Duration = Duration::from_micros(50);
/// Connection cap every `Options` starts with.
pub const DEFAULT_MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

impl Options {
    /// [`DEFAULT_IDLE_TIMEOUT`] and [`DEFAULT_MAX_CONNECTIONS`]; both are
    /// protective, so an embedder has to opt out of them with `None` rather
    /// than remember to opt in.
    pub fn new(token: impl Into<Vec<u8>>) -> Self {
        Self {
            token: token.into().into_boxed_slice(),
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            limit: Some(Arc::new(ConnLimit::new(DEFAULT_MAX_CONNECTIONS))),
            tls: None,
            metrics: Arc::new(Metrics::new()),
            threads: std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
            spin: DEFAULT_SPIN,
            auth_timeout: AUTH_TIMEOUT,
        }
    }

    pub fn idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Allow at most `max` open connections in total; `None` lifts the cap.
    pub fn max_connections(mut self, max: Option<NonZeroUsize>) -> Self {
        self.limit = max.map(|n| Arc::new(ConnLimit::new(n)));
        self
    }

    pub fn tls(mut self, config: Option<Arc<rustls::ServerConfig>>) -> Self {
        self.tls = config;
        self
    }

    /// Serve with `n` I/O worker threads.
    pub fn threads(mut self, n: NonZeroUsize) -> Self {
        self.threads = n;
        self
    }

    /// Spin for at most `d` before sleeping; zero never spins.
    pub fn spin(mut self, d: Duration) -> Self {
        self.spin = d;
        self
    }

    #[cfg(test)]
    pub(crate) fn auth_timeout(mut self, d: Duration) -> Self {
        self.auth_timeout = d;
        self
    }
}

/// The token is a secret; a `{:?}` in a log must not print it.
impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("token", &"<redacted>")
            .field("idle_timeout", &self.idle_timeout)
            .field("limit", &self.limit)
            .field("tls", &self.tls.is_some())
            .field("threads", &self.threads)
            .field("spin", &self.spin)
            .finish()
    }
}

/// A budget of open connections. A worker reserves a slot *before* it arms
/// `accept`, so a full server stops accepting (peers wait in the backlog)
/// rather than accepting and dropping.
#[derive(Debug)]
pub struct ConnLimit {
    max: NonZeroUsize,
    /// Slots taken: open connections plus `accept`s armed on their behalf.
    reserved: AtomicUsize,
    /// Accepted connections still being served. Distinct from `reserved`: a
    /// worker waiting in `accept` also holds a slot, and that is not an open
    /// connection.
    open: AtomicUsize,
    /// Accepts that could not be armed for want of a slot, for
    /// rate-limiting the warning.
    hits: AtomicU64,
}

/// One warning per this many blocked accepts, so a saturated server does
/// not flood the log.
const LIMIT_WARN_EVERY: u64 = 1000;

impl ConnLimit {
    pub fn new(max: NonZeroUsize) -> Self {
        Self {
            max,
            reserved: AtomicUsize::new(0),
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

    /// Take a slot if one is free; give it back with
    /// [`unreserve`](Self::unreserve), or turn it into an open connection
    /// with [`opened`](Self::opened).
    pub(crate) fn try_reserve(&self) -> bool {
        let taken = self
            .reserved
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |n| {
                (n < self.max.get()).then_some(n + 1)
            })
            .is_ok();
        // Another worker waiting in `accept` may hold the last slot while
        // one is still free; that is not the limit being hit.
        if !taken
            && self.open() >= self.max.get()
            && self
                .hits
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(LIMIT_WARN_EVERY)
        {
            warn!(max = self.max, "connection limit reached, not accepting");
        }
        taken
    }

    pub(crate) fn unreserve(&self) {
        self.reserved.fetch_sub(1, Ordering::AcqRel);
    }

    /// A reserved slot now holds an accepted connection.
    pub(crate) fn opened(&self) {
        self.open.fetch_add(1, Ordering::Relaxed);
    }

    /// An accepted connection is gone: its slot is free again.
    pub(crate) fn closed(&self) {
        self.open.fetch_sub(1, Ordering::Relaxed);
        self.unreserve();
    }
}

/// What the server serves with, resolved from its `Options` once at bind
/// and shared by every worker.
pub(crate) struct Shared {
    pub(crate) cache: Arc<Cache>,
    pub(crate) token: Box<[u8]>,
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) auth_timeout: Duration,
    pub(crate) threads: NonZeroUsize,
    pub(crate) spin: Duration,
    pub(crate) limit: Option<Arc<ConnLimit>>,
    pub(crate) tls_config: Option<Arc<rustls::ServerConfig>>,
    pub(crate) metrics: Arc<Metrics>,
}

impl Shared {
    fn new(cache: Arc<Cache>, opts: Options) -> Result<Arc<Self>> {
        if opts.token.is_empty() {
            return Err(Error::EmptyToken);
        }
        Ok(Arc::new(Self {
            cache,
            token: opts.token,
            idle_timeout: opts.idle_timeout,
            auth_timeout: opts.auth_timeout,
            threads: opts.threads,
            spin: opts.spin,
            limit: opts.limit,
            tls_config: opts.tls,
            metrics: opts.metrics,
        }))
    }

    /// Connections open under the limit, if there is one.
    pub(crate) fn open_connections(&self) -> Option<usize> {
        self.limit.as_ref().map(|l| l.open())
    }
}

/// A bound listener, not yet serving; [`start`](Self::start) it.
pub struct Server {
    listener: std::net::TcpListener,
    shared: Arc<Shared>,
}

impl Server {
    /// Bind `addr` serving `cache`; every connection must authenticate with
    /// `opts.token`.
    pub fn bind(addr: SocketAddr, cache: Arc<Cache>, opts: Options) -> Result<Self> {
        let shared = Shared::new(cache, opts)?;
        let listener = listener(addr).map_err(|source| Error::Bind { addr, source })?;
        Ok(Self { listener, shared })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr().expect("bound listener")
    }

    /// Whether connections are served over TLS.
    pub fn is_tls(&self) -> bool {
        self.shared.tls_config.is_some()
    }

    /// Start serving on [`Options::threads`] io_uring workers. The server
    /// runs until the returned handle is stopped or dropped. Fails where
    /// io_uring is unavailable: kernels before 5.19, `kernel.io_uring_disabled`
    /// set, or a seccomp profile (most container runtimes' default) that
    /// blocks `io_uring_setup`.
    pub fn start(self) -> Result<Running> {
        let threads = self.shared.threads;
        crate::uring::start(self.listener, self.shared, threads).map_err(Error::Uring)
    }
}

/// A listening socket with `SO_REUSEADDR`.
fn listener(addr: SocketAddr) -> std::io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    Ok(socket.into())
}

/// Serve every complete frame already buffered in `reader`, appending the
/// replies to `out`. One epoch pin (`guard`) covers the whole burst: the pins
/// the cache takes per request become re-entrant counter bumps instead of
/// full fences, and a single-key GET borrows its entry under this pin
/// without touching the refcount. Returns `true` when the connection must
/// close once `out` is sent (a refused AUTH, an oversized frame). `served`
/// counts the authenticated requests answered.
pub(crate) fn serve_buffered(
    reader: &mut FrameReader,
    out: &mut FrameWriter,
    authed: &mut bool,
    shared: &Shared,
    guard: &epoch::Guard,
    served: &mut u64,
) -> bool {
    let Shared {
        cache,
        token,
        metrics,
        ..
    } = shared;
    loop {
        match reader.next_buffered() {
            Ok(Some((op, body))) if *authed => {
                *served += 1;
                dispatch(op, body, cache, metrics, out, guard)
            }
            Ok(Some((op, body))) => {
                if op == Op::Auth as u8 && ct_eq(token, body) {
                    *authed = true;
                    reader.set_max_frame(MAX_FRAME);
                    out.header(Status::Ok as u8, 0);
                } else {
                    metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                    out.frame(
                        Status::Unauthorized as u8,
                        Bytes::from_static(b"auth required"),
                    );
                    return true;
                }
            }
            Ok(None) => return false,
            Err(e) => {
                out.frame(Status::TooLarge as u8, Bytes::from(e.to_string()));
                return true;
            }
        }
    }
}

/// Constant-time byte comparison, so a wrong token's reply time does not
/// reveal how many leading bytes matched. The length check short-circuits
/// on purpose: it reveals only the token's length, which is not secret.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Route a request to the cache and append the response frame to `out`.
/// `guard` is the caller's epoch pin; a GET's entry is borrowed under it
/// (and cloned only when the value is written by reference).
pub fn dispatch(
    op: u8,
    body: &[u8],
    cache: &Cache,
    metrics: &Metrics,
    out: &mut FrameWriter,
    guard: &epoch::Guard,
) {
    match Op::from_u8(op) {
        Some(Op::Get) => match cache.get_in(body, guard) {
            Some(e) if e.value().len() > MAX_RESPONSE => out.frame(
                Status::TooLarge as u8,
                Bytes::from(format!(
                    "response of {} bytes exceeds the limit",
                    e.value().len()
                )),
            ),
            Some(e) => value(&e, out),
            None => out.header(Status::NotFound as u8, 0),
        },
        Some(Op::Set) => match wire::set_body(body) {
            // The cache copies key and value into its own allocation, so the
            // request body is released as soon as this returns.
            Ok((k, v)) => match cache.set(k, v) {
                Ok(()) => out.header(Status::Ok as u8, 0),
                Err(e) => {
                    metrics.set_too_large.fetch_add(1, Ordering::Relaxed);
                    out.frame(Status::TooLarge as u8, Bytes::from(e.to_string()))
                }
            },
            Err(e) => out.frame(Status::BadRequest as u8, Bytes::from(e.to_string())),
        },
        Some(Op::Del) => out.header(
            if cache.del(body) {
                Status::Ok
            } else {
                Status::NotFound
            } as u8,
            0,
        ),
        Some(Op::Batch) => batch(body, cache, metrics, out),
        // AUTH here means already authenticated: a no-op. PING is the
        // client's heartbeat; its body is ignored rather than validated, so
        // a future client can attach something without being refused.
        Some(Op::Auth | Op::Ping) => out.header(Status::Ok as u8, 0),
        None => out.frame(
            Status::UnknownOp as u8,
            Bytes::from(format!("unknown op {op}")),
        ),
    }
}

/// An `Ok` frame carrying `e`'s value: copied while small, referenced from
/// the cache entry (and read in place by `writev`) once it is not.
#[inline]
fn value(e: &Entry, out: &mut FrameWriter) {
    let v = e.value();
    out.header(Status::Ok as u8, v.len());
    if v.len() < wire::io::INLINE_BODY {
        out.put_slice(v);
    } else {
        out.put_bytes(Bytes::from_owner(Entry::clone(e)));
    }
}

/// Serve a BATCH body: every item answered as its op would be on its own,
/// in order, written as it is produced under a header patched at the end.
/// Runs of the same op go to the cache together (one epoch pin, prefetched
/// lookups), which is what makes a batch of GETs cheaper than the same GETs
/// pipelined.
fn batch(body: &[u8], cache: &Cache, metrics: &Metrics, out: &mut FrameWriter) {
    let items = match wire::frames(body) {
        Ok(items) => items,
        Err(e) => return out.frame(Status::BadRequest as u8, Bytes::from(e.to_string())),
    };
    let mark = out.begin(Status::Ok as u8);
    out.put_slice(&(items.len() as u32).to_le_bytes());
    // Scratch for the runs below. Collecting a run before the cache call
    // gives it an exact length; the unknown-length iterators used before
    // made the cache's own scratch grow from a size hint of 1.
    let mut keys: Vec<&[u8]> = Vec::new();
    let mut entries: Vec<(&[u8], &[u8])> = Vec::new();
    let mut items = items.peekable();
    while let Some((op, b)) = items.next() {
        match Op::from_u8(op) {
            Some(Op::Get) => {
                keys.clear();
                keys.reserve(items.len() + 1);
                keys.push(b);
                while let Some((_, k)) = items.next_if(|(o, _)| *o == op) {
                    keys.push(k);
                }
                cache.get_many(keys.iter().copied(), |found| {
                    for e in found {
                        match e {
                            Some(e) => value(e, out),
                            None => out.header(Status::NotFound as u8, 0),
                        }
                    }
                });
            }
            Some(Op::Set) => {
                // A run ends at the first item that does not parse; that
                // one is refused on its own and the next run starts after it.
                entries.clear();
                entries.reserve(items.len() + 1);
                let mut bad = None;
                match wire::set_body(b) {
                    Ok(kv) => entries.push(kv),
                    Err(e) => bad = Some(e),
                }
                while bad.is_none() {
                    let Some((_, b)) = items.next_if(|(o, _)| *o == op) else {
                        break;
                    };
                    match wire::set_body(b) {
                        Ok(kv) => entries.push(kv),
                        Err(e) => bad = Some(e),
                    }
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
                        for (k, v) in &entries {
                            match cache.set(k, v) {
                                Ok(()) => out.header(Status::Ok as u8, 0),
                                Err(e) => {
                                    metrics.set_too_large.fetch_add(1, Ordering::Relaxed);
                                    out.frame(Status::TooLarge as u8, Bytes::from(e.to_string()))
                                }
                            }
                        }
                    }
                }
                if let Some(e) = bad {
                    out.frame(Status::BadRequest as u8, Bytes::from(e.to_string()));
                }
            }
            Some(Op::Del) => {
                keys.clear();
                keys.reserve(items.len() + 1);
                keys.push(b);
                while let Some((_, k)) = items.next_if(|(o, _)| *o == op) {
                    keys.push(k);
                }
                cache.del_many(keys.iter().copied(), |found| {
                    out.header(if found { Status::Ok } else { Status::NotFound } as u8, 0)
                });
            }
            _ => out.frame(
                Status::UnknownOp as u8,
                Bytes::from(format!("op {op} is not allowed in a batch")),
            ),
        }
    }
    let total = out.since(mark);
    if total > MAX_RESPONSE {
        out.abort(mark);
        return out.frame(
            Status::TooLarge as u8,
            Bytes::from(format!("response of {total} bytes exceeds the limit")),
        );
    }
    out.end(mark);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(cache: &Cache, op: u8, body: Bytes) -> (Status, Bytes) {
        let mut out = FrameWriter::new();
        dispatch(op, &body, cache, &Metrics::new(), &mut out, &epoch::pin());
        let raw = out.take();
        let (status, len) = wire::decode_header(raw[..wire::HEADER_LEN].try_into().unwrap());
        assert_eq!(raw.len(), wire::HEADER_LEN + len);
        (
            Status::from_u8(status).unwrap(),
            Bytes::copy_from_slice(&raw[wire::HEADER_LEN..]),
        )
    }

    #[test]
    fn dispatch_roundtrip() {
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(2).unwrap(),
        );
        let big = vec![9u8; wire::io::INLINE_BODY * 2];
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
        // An empty key is a key.
        assert_eq!(set(b"", b""), (Status::Ok, Bytes::new()));
        assert_eq!(get(b""), (Status::Ok, Bytes::new()));
    }

    /// One nested frame per item, in order, each answered as the op would
    /// be on its own; a later item sees an earlier one's write.
    #[test]
    fn batch_answers_every_item_in_order() {
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
        let big = vec![9u8; wire::io::INLINE_BODY * 2];
        let mut b = wire::BatchEncoder::new();
        b.get(b"k");
        b.set(b"k", b"v");
        b.set(b"big", &big);
        b.get(b"k");
        b.get(b"big");
        b.del(b"k");
        b.del(b"k");
        b.get(b"k");
        let (st, body) = call(&cache, Op::Batch as u8, b.finish());
        assert_eq!(st, Status::Ok);
        let replies = wire::decode_replies(body).unwrap();
        let expect: [(Status, &[u8]); 8] = [
            (Status::NotFound, b""),
            (Status::Ok, b""),
            (Status::Ok, b""),
            (Status::Ok, b"v"),
            (Status::Ok, &big),
            (Status::Ok, b""),
            (Status::NotFound, b""),
            (Status::NotFound, b""),
        ];
        assert_eq!(replies.len(), expect.len());
        for (i, ((st, body), (est, eb))) in replies.iter().zip(expect).enumerate() {
            assert_eq!(
                (Status::from_u8(*st).unwrap(), &body[..]),
                (est, eb),
                "item {i}"
            );
        }
        let (st, body) = call(&cache, Op::Batch as u8, wire::BatchEncoder::new().finish());
        assert_eq!(st, Status::Ok);
        assert!(wire::decode_replies(body).unwrap().is_empty());
    }

    /// A refused item does not take its neighbours down with it: the SET
    /// that fits is stored, the one that does not answers TooLarge, a
    /// malformed item is BadRequest, an op that is not GET/SET/DEL is
    /// UnknownOp.
    #[test]
    fn batch_items_fail_individually() {
        use bytes::BufMut;
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
        let big = vec![0u8; 1 << 20];
        let mut raw = bytes::BytesMut::new();
        raw.put_u32_le(5);
        for (op, body) in [
            (Op::Set as u8, wire::encode_set(b"small", b"v")),
            (Op::Set as u8, wire::encode_set(b"big", &big)),
            (Op::Set as u8, wire::encode_set(b"after", b"w")),
            (Op::Set as u8, Bytes::from_static(&[9, 0, 0, 0, 1])),
            (Op::Ping as u8, Bytes::new()),
        ] {
            raw.put_slice(&wire::encode_header(op, body.len()));
            raw.put_slice(&body);
        }
        let (st, body) = call(&cache, Op::Batch as u8, raw.freeze());
        assert_eq!(st, Status::Ok);
        let replies = wire::decode_replies(body).unwrap();
        let statuses: Vec<_> = replies
            .iter()
            .map(|(s, _)| Status::from_u8(*s).unwrap())
            .collect();
        assert_eq!(
            statuses,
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
        assert!(cache.get(b"big").is_none());
        assert!(cache.get(b"after").is_some());
    }

    #[test]
    fn dispatch_ping_is_ok_and_ignores_its_body() {
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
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
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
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
        let cache = Cache::new(
            NonZeroUsize::new(1 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
        let big = vec![0u8; 1 << 20];
        let (st, _) = call(&cache, Op::Set as u8, wire::encode_set(b"big", &big));
        assert_eq!(st, Status::TooLarge);
        assert!(cache.get(b"big").is_none());
    }

    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use crate::Running;

    fn opts() -> Options {
        Options::new(b"t".to_vec()).threads(NonZeroUsize::new(2).unwrap())
    }

    fn cache() -> Arc<Cache> {
        Arc::new(Cache::new(
            NonZeroUsize::new(64 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ))
    }

    fn start(opts: Options) -> Running {
        Server::bind("127.0.0.1:0".parse().unwrap(), cache(), opts)
            .unwrap()
            .start()
            .unwrap()
    }

    #[test]
    fn bind_failure_is_reported() {
        let first = start(opts());
        let err = Server::bind(first.local_addr(), cache(), opts())
            .err()
            .expect("port in use");
        assert!(matches!(err, Error::Bind { addr, .. } if addr == first.local_addr()));
        let err = Server::bind("127.0.0.1:0".parse().unwrap(), cache(), Options::new(""))
            .err()
            .expect("empty token");
        assert!(matches!(err, Error::EmptyToken), "{err}");
    }

    /// Authenticate `c` with the test token, as every client must.
    async fn auth(c: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin)) {
        c.write_all(&wire::encode_header(Op::Auth as u8, 1))
            .await
            .unwrap();
        c.write_all(b"t").await.unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::Ok as u8);
    }

    /// Send one frame and read its reply.
    async fn roundtrip(
        c: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin),
        op: Op,
        body: &[u8],
    ) -> (u8, Vec<u8>) {
        c.write_all(&wire::encode_header(op as u8, body.len()))
            .await
            .unwrap();
        c.write_all(body).await.unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        let (st, len) = wire::decode_header(&hdr);
        let mut body = vec![0; len];
        c.read_exact(&mut body).await.unwrap();
        (st, body)
    }

    /// A refused token is counted; the counter is shared through `Options`.
    #[tokio::test]
    async fn wrong_token_counts_an_auth_failure() {
        let s = start(opts());
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        c.write_all(&wire::encode_header(Op::Auth as u8, 5))
            .await
            .unwrap();
        c.write_all(b"wrong").await.unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::Unauthorized as u8);
        assert!(
            s.metrics().contains("oxicache_auth_failures_total 1\n"),
            "{}",
            s.metrics()
        );
    }

    /// PING is an op like any other: before AUTH it is refused and the
    /// connection closed, so it cannot be used to probe without a token.
    #[tokio::test]
    async fn ping_before_auth_is_unauthorized() {
        let s = start(opts());
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        c.write_all(&wire::encode_header(Op::Ping as u8, 0))
            .await
            .unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::Unauthorized as u8);
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"auth required");
    }

    /// Many connections over several workers, each pipelining: every reply
    /// comes back in order on its own connection, whichever worker accepted
    /// it and wherever it was moved to since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_pipelined_connections_across_workers() {
        let s = start(opts().threads(NonZeroUsize::new(4).unwrap()));
        let addr = s.local_addr();
        let mut tasks = Vec::new();
        for c in 0..16u32 {
            tasks.push(tokio::spawn(async move {
                let mut sock = TcpStream::connect(addr).await.unwrap();
                auth(&mut sock).await;
                // Long enough to span several rebalancing windows.
                let until = Instant::now() + Duration::from_millis(600);
                let mut round = 0u32;
                while Instant::now() < until {
                    let mut out = Vec::new();
                    for i in 0..8u32 {
                        let key = format!("k{c}:{i}");
                        let val = format!("v{round}:{i}");
                        let set = wire::encode_set(key.as_bytes(), val.as_bytes());
                        out.extend_from_slice(&wire::encode_header(Op::Set as u8, set.len()));
                        out.extend_from_slice(&set);
                        out.extend_from_slice(&wire::encode_header(Op::Get as u8, key.len()));
                        out.extend_from_slice(key.as_bytes());
                    }
                    sock.write_all(&out).await.unwrap();
                    for i in 0..8u32 {
                        let mut hdr = [0u8; wire::HEADER_LEN];
                        sock.read_exact(&mut hdr).await.unwrap();
                        assert_eq!(wire::decode_header(&hdr), (Status::Ok as u8, 0));
                        sock.read_exact(&mut hdr).await.unwrap();
                        let (st, len) = wire::decode_header(&hdr);
                        assert_eq!(st, Status::Ok as u8);
                        let mut v = vec![0; len];
                        sock.read_exact(&mut v).await.unwrap();
                        assert_eq!(v, format!("v{round}:{i}").as_bytes());
                    }
                    round += 1;
                    // Light load: the workers gather the connections onto
                    // fewer of them while they are in use.
                    tokio::time::sleep(Duration::from_millis(20 + c as u64 % 7)).await;
                }
                round
            }));
        }
        for t in tasks {
            assert!(t.await.unwrap() > 0);
        }
    }

    /// A peer that sends a batch and then never reads its reply is closed
    /// by the idle timeout too, so it cannot pin a connection slot.
    #[tokio::test]
    async fn stalled_reader_is_closed_after_the_timeout() {
        let s = start(opts().idle_timeout(Some(Duration::from_millis(200))));
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut c).await;
        // Store a value too big for the socket buffers to absorb unread.
        let big = vec![7u8; 4 << 20];
        let (st, _) = roundtrip(&mut c, Op::Set, &wire::encode_set(b"k", &big)).await;
        assert_eq!(st, Status::Ok as u8);
        // 15 × 4 MiB stays under the response cap but far above what the
        // socket buffers can absorb unread.
        let mut get = wire::BatchEncoder::new();
        for _ in 0..15 {
            get.get(b"k");
        }
        let get = get.finish();
        c.write_all(&wire::encode_header(Op::Batch as u8, get.len()))
            .await
            .unwrap();
        c.write_all(&get).await.unwrap();
        // Do not read for a while: the server's send blocks on our full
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

    /// Stopping waits for open connections, up to the drain timeout.
    #[tokio::test]
    async fn stop_drains_open_connections() {
        let s = start(opts());
        let mut conn = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut conn).await;
        let stop = tokio::task::spawn_blocking(move || s.stop());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!stop.is_finished(), "an open connection is drained first");
        // Still served while draining.
        assert_eq!(
            roundtrip(&mut conn, Op::Ping, b"").await.0,
            Status::Ok as u8
        );
        drop(conn);
        tokio::time::timeout(Duration::from_secs(5), stop)
            .await
            .expect("stop ends once the connection closes")
            .unwrap();
    }

    /// A connection that never closes is cut after the drain timeout.
    #[tokio::test]
    async fn stop_cuts_connections_after_the_drain_timeout() {
        let s = start(opts());
        let mut conn = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut conn).await;
        let started = Instant::now();
        tokio::task::spawn_blocking(move || s.stop()).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty());
    }

    #[tokio::test]
    async fn oversized_frame_is_refused() {
        let s = start(opts());
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut c).await;
        c.write_all(&wire::encode_header(Op::Get as u8, MAX_FRAME + 1))
            .await
            .unwrap();
        let mut hdr = [0u8; wire::HEADER_LEN];
        c.read_exact(&mut hdr).await.unwrap();
        assert_eq!(wire::decode_header(&hdr).0, Status::TooLarge as u8);
        let mut rest = Vec::new();
        c.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest.len(), wire::decode_header(&hdr).1, "then disconnected");
    }

    #[tokio::test]
    async fn reset_connection_is_reported_not_fatal() {
        let s = start(opts());
        let addr = s.local_addr();
        let c = TcpStream::connect(addr).await.unwrap();
        socket2::SockRef::from(&c)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(c); // RST rather than FIN
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The server is still accepting.
        let mut c = TcpStream::connect(addr).await.unwrap();
        auth(&mut c).await;
        assert_eq!(
            roundtrip(&mut c, Op::Set, b"").await.0,
            Status::BadRequest as u8
        );
    }

    /// The cap is fixed from accept; trickling bytes does not extend it,
    /// and no idle timeout (here: none at all) softens it.
    #[tokio::test]
    async fn unauthenticated_connection_is_cut_at_the_hard_cap() {
        let cap = Duration::from_millis(300);
        let s = start(opts().idle_timeout(None).auth_timeout(cap));
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        let start = Instant::now();
        // Half an AUTH header, then a byte now and then: never a frame.
        c.write_all(&[Op::Auth as u8]).await.unwrap();
        for _ in 0..2 {
            tokio::time::sleep(cap / 3).await;
            let _ = c.write_all(&[1]).await;
        }
        let mut rest = Vec::new();
        tokio::time::timeout(cap * 10, c.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        assert!(rest.is_empty(), "no reply to an incomplete frame");
        assert!(start.elapsed() >= cap, "cut early");
    }

    #[tokio::test]
    async fn idle_connection_is_closed_after_the_timeout() {
        let s = start(opts().idle_timeout(Some(Duration::from_millis(200))));
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        auth(&mut c).await;
        let start = Instant::now();
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), c.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        assert!(rest.is_empty());
        assert!(start.elapsed() >= Duration::from_millis(200), "not before");
    }

    #[tokio::test]
    async fn connections_over_the_limit_wait_for_a_slot() {
        let s = start(opts().max_connections(NonZeroUsize::new(1)));
        let addr = s.local_addr();
        let mut first = TcpStream::connect(addr).await.unwrap();
        auth(&mut first).await;
        assert_eq!(s.open_connections(), Some(1));
        // The second lands in the backlog: connected, but nobody answers.
        let mut second = TcpStream::connect(addr).await.unwrap();
        second
            .write_all(&wire::encode_header(Op::Auth as u8, 1))
            .await
            .unwrap();
        second.write_all(b"t").await.unwrap();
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
        assert_eq!(s.open_connections(), Some(1));
    }

    #[tokio::test]
    async fn tls_connection_authenticates_and_serves() {
        let s = start(opts().tls(Some(crate::tls::testing::server())));
        assert!(s.is_tls());
        let addr = s.local_addr();
        let (connector, name) = crate::tls::testing::client();
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut c = connector.connect(name, tcp).await.unwrap();
        auth(&mut c).await;
        assert_eq!(
            roundtrip(&mut c, Op::Del, b"k").await,
            (Status::NotFound as u8, vec![])
        );
        // A reply far above one encryption round (and one TLS record) is
        // streamed and arrives whole.
        let big: Vec<u8> = (0..3 << 20).map(|i| i as u8).collect();
        assert_eq!(
            roundtrip(&mut c, Op::Set, &wire::encode_set(b"big", &big))
                .await
                .0,
            Status::Ok as u8
        );
        assert_eq!(
            roundtrip(&mut c, Op::Get, b"big").await,
            (Status::Ok as u8, big)
        );
        // A plain-text peer is not a TLS client: closed without a reply.
        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain
            .write_all(&wire::encode_header(Op::Auth as u8, 1))
            .await
            .unwrap();
        plain.write_all(b"t").await.unwrap();
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), plain.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        // At most a TLS alert record (content type 21), never a frame.
        assert!(rest.is_empty() || rest[0] == 0x15, "{rest:?}");
    }

    /// The handshake is under the AUTH cap: a peer that opens a socket to
    /// a TLS listener and never sends a ClientHello is cut at the deadline.
    #[tokio::test]
    async fn unfinished_tls_handshake_is_cut_at_the_hard_cap() {
        let cap = Duration::from_millis(300);
        let s = start(
            opts()
                .idle_timeout(None)
                .auth_timeout(cap)
                .tls(Some(crate::tls::testing::server())),
        );
        let mut c = TcpStream::connect(s.local_addr()).await.unwrap();
        let start = Instant::now();
        let mut rest = Vec::new();
        tokio::time::timeout(cap * 10, c.read_to_end(&mut rest))
            .await
            .expect("closed by the server")
            .unwrap();
        assert!(rest.is_empty());
        assert!(start.elapsed() >= cap, "cut early");
    }

    #[test]
    fn oversized_response_is_refused() {
        let cache = Cache::new(
            NonZeroUsize::new(256 << 20).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        );
        let v = vec![0u8; MAX_RESPONSE / 2];
        cache.set(b"a", &v).unwrap();
        cache.set(b"b", &v).unwrap();
        let mut b = wire::BatchEncoder::new();
        b.get(b"a");
        b.get(b"b");
        let (st, _) = call(&cache, Op::Batch as u8, b.finish());
        assert_eq!(st, Status::TooLarge);
    }
}
