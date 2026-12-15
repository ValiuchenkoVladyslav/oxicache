//! The threads connections are served on: one per CPU, each with an
//! io_uring of its own and an event loop over it. A connection is handed to
//! one worker when it is accepted and stays there, so serving a request
//! never wakes a second thread or moves the connection's state between
//! cores. Listeners are served on the workers too, each on one of them,
//! which accepts its connections and deals them out to all the workers in
//! turn: there is no accept thread.
//!
//! What a worker does for every connection, whatever the protocol:
//! - Input comes from one multishot receive per connection, into buffers
//!   from a ring the worker shares between all its connections
//!   ([`BufRing`]). A connection waiting for input holds no read buffer.
//!   Complete requests are served straight from the ring's buffer; only a
//!   request that a buffer ends in the middle of is copied, into a buffer of
//!   the connection's own that is freed once it is empty again. The rest
//!   of a large request is received straight into that buffer instead,
//!   and the rest of a large SET's value straight into the entry the
//!   cache will keep it in ([`Session::vacant`]): it is never held whole
//!   anywhere else, nor copied.
//! - A poll on each socket watches for the peer's reset, which a multishot
//!   receive can miss (see [`Worker::on_watch`]).
//! - Every receive in one batch of completions is served before one send
//!   of all the answers, and the next input is served only once that send
//!   is done: pipelined requests cost one send each way.
//! - Every submission made while handling one batch of completions goes to
//!   the kernel with the one `io_uring_enter` that waits for the next batch.
//! - Deadlines are kept per connection and checked against one timer heap
//!   per worker, which holds at most one entry per connection: a request
//!   that moves a deadline later costs a store, not a timer.
//! - TLS is a rustls `ServerConnection` fed by hand: every record of a
//!   receive is decrypted and its requests served before the answers are
//!   encrypted and sent together.
//!
//! The protocol itself is a [`Session`]: the framed protocol
//! ([`crate::tcp`]) or HTTP/1.1 ([`crate::h1`]).

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io::{self, BufRead, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use io_uring::{cqueue, opcode, squeue, types};
use oxicache_core::Vacant;
use oxicache_core::epoch::{self, Guard};
use oxicache_wire::io::{FrameWriter, MAX_IOV};
use tracing::{debug, warn};

use crate::tcp::{Acceptor, Permit};
use crate::uring::{BufRing, InputBuf, Ring};

/// Provided buffers per worker, and their size: a receive takes one buffer
/// and fills it with as much as the socket holds, up to its size. Only
/// [`RECV_QUEUED`] are handed to the kernel at first, more once a receive
/// finds none left; a buffer costs memory only once data lands in it.
const RECV_BUFS: u16 = 128;
const RECV_BUF: usize = 32 << 10;
const RECV_QUEUED: u16 = 16;
/// How often idle provided buffers are given back (see [`BufRing::trim`]).
const TRIM_EVERY: Duration = Duration::from_secs(1);
/// Input kept while answers are being written is capped here: past it the
/// receive is cancelled until the answers are out, so a peer that sends
/// without reading is held back by TCP, not by our memory.
const MAX_HELD_INPUT: usize = 256 << 10;
/// A request with at least this much still to come is received straight
/// into the connection's input buffer, or a SET into its entry, rather
/// than through the ring (plain connections only; over TLS a SET's value
/// still goes from the decrypted records straight into its entry): a large
/// value is not copied on its way in, and does not make every buffer of
/// the ring resident.
const DIRECT_MIN: usize = 64 << 10;
/// After a large request, the connection's next receives go straight into
/// its input buffer too, until this many in a row have brought no large
/// one: a peer that sends large values keeps them out of the ring from
/// their first byte.
const DIRECT_STICKY: u8 = 8;
/// Ciphertext buffers. A TLS send takes one from its worker's pool and
/// gives it back once all of it is out, so a connection between sends holds
/// none. Answers are encrypted at most [`TLS_CHUNK`] at a time, the next
/// part once the last is sent: a large answer (up to `MAX_RESPONSE`) to a
/// peer that reads slowly costs one buffer, not a copy of all of it.
const TLS_BUF: usize = 64 << 10;
/// A part's plaintext: room in [`TLS_BUF`] for the records' overhead (22
/// bytes per record of at most 16 KiB, or per answer slice when smaller).
const TLS_CHUNK: usize = TLS_BUF - (1 << 10);
/// Capacity a worker keeps pooled for the next sends, in bytes: enough for
/// a few large parts, or many small answers, in flight at once.
const TLS_POOL: usize = 256 << 10;
/// Bytes received straight into connections' input buffers or values,
/// for the tests.
#[cfg(test)]
pub(crate) static DIRECT_RECEIVED: AtomicUsize = AtomicUsize::new(0);
/// Requests served from a [`Vacant`] (see [`Session::vacant`]).
#[cfg(test)]
pub(crate) static VALUES_FILLED: AtomicUsize = AtomicUsize::new(0);
/// The largest ciphertext buffer any connection has held, for the tests.
#[cfg(test)]
pub(crate) static TLS_OUT_PEAK: AtomicUsize = AtomicUsize::new(0);
/// Timer heap entries kept past two per live connection before the heap
/// is rebuilt; small in tests, so they rebuild it often.
const TIMER_SLACK: usize = if cfg!(test) { 0 } else { 1024 };
/// Connections a listener accepts in a row before its poll is armed again,
/// so a flood of them does not hold up the worker's other connections.
const ACCEPT_BATCH: usize = 64;
/// Pause after a failed `accept`, so fd exhaustion does not spin the loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
/// Lingering close (HTTP): after the last response, input is read and
/// dropped for up to this long, and until a read waits longer than
/// `LINGER_READ`, so a client still sending a body it was refused gets the
/// response rather than a reset.
pub(crate) const LINGER: Duration = Duration::from_secs(5);
pub(crate) const LINGER_READ: Duration = Duration::from_secs(1);

/// Which listener a connection came from, so a stop or an abort reaches
/// only its connections.
pub(crate) type FrontId = u64;

/// A fresh [`FrontId`].
pub(crate) fn front_id() -> FrontId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// What a session wants once it has served what it could.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Next {
    /// More input: what is left is the start of a request.
    Read,
    /// The queued answers reached their cap: write them, then serve the
    /// rest of the input.
    Full,
    /// Write the queued answers, then close.
    Close,
}

/// A protocol: turns input into queued answers. The worker owns the
/// socket, the buffers and TLS.
pub(crate) trait Session: Send {
    /// Serve the complete requests at the start of `input`, queueing their
    /// answers on `out`; returns how many bytes were consumed. `guard` is
    /// pinned for the whole batch of completions being handled: the pins
    /// the cache takes per request become counter bumps, and a GET borrows
    /// its entry under it.
    fn serve(&mut self, input: &[u8], out: &mut FrameWriter, guard: &Guard) -> (usize, Next);

    /// The total length of the request `input` starts with, if the part
    /// that arrived tells; lets the worker copy only that much of a new
    /// buffer to complete it.
    fn need(&self, _input: &[u8]) -> Option<usize> {
        None
    }

    /// For a large request whose start `input` holds: where the rest of it
    /// goes, received straight there, and how much of `input` precedes
    /// that. `None` to receive it whole into the input buffer.
    fn vacant(&mut self, _input: &[u8]) -> Option<(usize, Vacant)> {
        None
    }

    /// The request [`vacant`](Self::vacant) started is all received:
    /// serve it.
    fn filled(&mut self, _v: Vacant, _out: &mut FrameWriter) {
        unreachable!("only a session that makes a `Vacant` gets one back")
    }

    /// When the wait for input that starts now ends; `None` never.
    fn read_deadline(&mut self, now: Instant) -> Option<Instant>;

    /// When the write of what `serve` queued must be done by; `closing` if
    /// the connection ends after it.
    fn flush_deadline(&self, now: Instant, closing: bool) -> Option<Instant>;

    /// The server is shutting down gracefully.
    fn stop(&mut self) {}

    /// Whether to close now that no request is buffered: after
    /// [`stop`](Self::stop), for a protocol that closes idle connections.
    fn idle_close(&self) -> bool {
        false
    }

    /// Whether a close shuts the write side first and drains input for
    /// [`LINGER`] (HTTP), instead of closing at once.
    fn lingers(&self) -> bool {
        false
    }
}

/// A connection for a worker to serve.
pub(crate) struct NewConn {
    pub fd: OwnedFd,
    pub front: FrontId,
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub session: Box<dyn Session>,
    /// The TLS handshake must be done by then.
    pub first: Instant,
}

enum Cmd {
    Conn(NewConn),
    /// Accept the connections of this listener.
    Listen(Acceptor),
    /// Stop accepting for this front end; the sender hears once its
    /// listener is no longer used.
    Unlisten(FrontId, mpsc::Sender<()>),
    /// A slot under the connection limit, for this front end's listener,
    /// which was waiting for one.
    Admitted(FrontId, Permit),
    Stop(FrontId),
    Abort(FrontId),
    Exit,
    /// Block the worker thread for this long, outside the ring (tests:
    /// what happens to its sockets meanwhile is handled in one go after).
    #[cfg(test)]
    Pause(Duration),
}

/// A worker's queue of commands, and the eventfd that wakes it for them.
struct Mailbox {
    queue: Mutex<Vec<Cmd>>,
    wake: OwnedFd,
}

impl Mailbox {
    fn new() -> io::Result<Self> {
        // SAFETY: plain syscall; the fd is owned below.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            queue: Mutex::new(Vec::new()),
            // SAFETY: a fresh descriptor nothing else owns.
            wake: unsafe { OwnedFd::from_raw_fd(fd) },
        })
    }

    fn send(&self, cmd: Cmd) {
        let mut q = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        let wake = q.is_empty();
        q.push(cmd);
        drop(q);
        // A non-empty queue already has a wake-up on its way.
        if wake {
            let one = 1u64;
            // SAFETY: writes 8 bytes from a live u64 to our eventfd.
            unsafe { libc::write(self.wake.as_raw_fd(), (&raw const one).cast(), 8) };
        }
    }
}

/// Wakes a listener waiting for a slot under the connection limit (see
/// [`ConnLimit`](crate::ConnLimit)) by handing it one.
pub(crate) struct Waker {
    mailbox: Arc<Mailbox>,
    front: FrontId,
}

impl Waker {
    pub fn front(&self) -> FrontId {
        self.front
    }

    pub fn admit(self, permit: Permit) {
        self.mailbox.send(Cmd::Admitted(self.front, permit));
    }
}

impl std::fmt::Debug for Waker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Waker").field("front", &self.front).finish()
    }
}

/// The worker threads, shared by every front end bound from one
/// [`Options`](crate::Options). Dropping the last clone ends the threads.
#[derive(Clone)]
pub(crate) struct Workers(Arc<Pool>);

struct Pool {
    peers: Arc<Peers>,
    /// Why a worker could not start (no io_uring, say), reported by the
    /// first `bind`.
    error: Option<(io::ErrorKind, String)>,
}

/// Every worker's mailbox, for dealing out accepted connections in turn.
struct Peers {
    mailboxes: Box<[Arc<Mailbox>]>,
    next: AtomicUsize,
}

impl Workers {
    /// One thread per CPU. Panics if a thread or an eventfd cannot be
    /// created, as `std::thread::spawn` does; a ring that cannot be set up
    /// is reported by [`check`](Self::check) instead.
    pub fn new() -> Self {
        Self::spawn(RECV_BUF)
    }

    /// Workers whose provided buffers are `size` bytes, for tests that
    /// need many receives for little data.
    #[cfg(test)]
    pub fn with_recv_buf(size: usize) -> Self {
        Self::spawn(size)
    }

    fn spawn(recv_buf: usize) -> Self {
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        let peers = Arc::new(Peers {
            mailboxes: (0..threads)
                .map(|_| Arc::new(Mailbox::new().expect("create an eventfd")))
                .collect(),
            next: AtomicUsize::new(0),
        });
        let (tx, rx) = mpsc::channel();
        for i in 0..threads {
            let (peers, tx) = (peers.clone(), tx.clone());
            std::thread::Builder::new()
                .name(format!("oxicache-io-{i}"))
                .spawn(move || match Worker::new(i, peers, recv_buf) {
                    Ok(mut w) => {
                        let _ = tx.send(Ok(()));
                        drop(tx);
                        w.run();
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e));
                    }
                })
                .expect("spawn a worker thread");
        }
        drop(tx);
        let error = rx
            .iter()
            .find_map(Result::err)
            .map(|e| (e.kind(), format!("setting up io_uring: {e}")));
        Self(Arc::new(Pool { peers, error }))
    }

    /// Whether every worker is running.
    pub fn check(&self) -> io::Result<()> {
        match &self.0.error {
            Some((kind, msg)) => Err(io::Error::new(*kind, msg.clone())),
            None => Ok(()),
        }
    }

    pub fn len(&self) -> usize {
        self.mailboxes().len()
    }

    fn mailboxes(&self) -> &[Arc<Mailbox>] {
        &self.0.peers.mailboxes
    }

    /// Accept `acceptor`'s connections on one of the workers, which deals
    /// them out to all of them in turn; returns which, for
    /// [`unlisten`](Self::unlisten).
    pub fn listen(&self, acceptor: Acceptor) -> usize {
        let i = acceptor.front() as usize % self.len();
        self.mailboxes()[i].send(Cmd::Listen(acceptor));
        i
    }

    /// Stop accepting `front`'s connections on worker `i`; returns once
    /// none will be accepted any more and the listener is not in use.
    pub fn unlisten(&self, i: usize, front: FrontId) {
        let (tx, rx) = mpsc::channel();
        self.mailboxes()[i].send(Cmd::Unlisten(front, tx));
        // An error: the worker is gone, and its listener with it.
        let _ = rx.recv();
    }

    /// Tell `front`'s connections the server is stopping (see
    /// [`Session::stop`]).
    pub fn stop(&self, front: FrontId) {
        for m in self.mailboxes() {
            m.send(Cmd::Stop(front));
        }
    }

    /// Close every connection of `front` now.
    pub fn abort(&self, front: FrontId) {
        for m in self.mailboxes() {
            m.send(Cmd::Abort(front));
        }
    }
}

#[cfg(test)]
impl Workers {
    /// Serve `conn` on the next worker in turn, as if accepted.
    pub fn adopt(&self, conn: NewConn) {
        let peers = &self.0.peers;
        let i = peers.next.fetch_add(1, Ordering::Relaxed);
        peers.mailboxes[i % self.len()].send(Cmd::Conn(conn));
    }

    /// Block every worker thread for `d` (see `Cmd::Pause`).
    pub fn pause(&self, d: Duration) {
        for m in self.mailboxes() {
            m.send(Cmd::Pause(d));
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        for m in &self.peers.mailboxes {
            m.send(Cmd::Exit);
        }
    }
}

/// What a completion is for: the low byte of its user data. The rest holds
/// the connection's slot and generation.
const WAKE: u64 = 0;
const RECV: u64 = 1;
const SEND: u64 = 2;
const CANCEL: u64 = 3;
const WATCH: u64 = 4;
const DIRECT: u64 = 5;
/// A listener's poll; the slot is its index in `Worker::listeners`.
const LISTEN: u64 = 6;
/// The cancel of a listener's poll.
const UNLISTEN: u64 = 7;

fn user_data(kind: u64, idx: u32, generation: u32) -> u64 {
    kind | u64::from(idx) << 8 | u64::from(generation & 0xff_ffff) << 40
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Recv {
    Off,
    /// The multishot receive into the ring's buffers.
    On,
    /// A receive into the spare capacity of `io.acc`, or into `io.value`
    /// (see [`DIRECT_MIN`]).
    Direct,
    /// Cancelled; the last completion has not arrived yet.
    Cancelling,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    /// TLS `close_notify` being written, before the write side is shut.
    Notify,
    /// Write side shut; input is read and dropped until `end`.
    Linger {
        end: Instant,
    },
    /// Closing: waiting for the completions still in flight.
    Dead,
}

/// What a connection's input and answers go through, apart from its
/// socket: the session, the input it has not consumed, the answers queued.
struct Io {
    session: Box<dyn Session>,
    /// Input not consumed yet: the start of a request, or requests held
    /// back while answers are written. Empty, and unallocated, otherwise.
    acc: InputBuf,
    /// The rest of a large request whose start was in `acc`, being
    /// received straight where it stays (see [`Session::vacant`]); `acc`
    /// is empty meanwhile.
    value: Option<Vacant>,
    out: FrameWriter,
    /// Serve nothing until the queued answers are written.
    hold: bool,
    /// A receive is writing into `acc`'s spare capacity, or into `value`:
    /// neither may be touched until it completes.
    filling: bool,
    /// The session answered for the last time; `Some(linger)`.
    closing: Option<bool>,
}

impl Io {
    /// Serve what `data` completes: straight from `data` while nothing is
    /// held back, the rest kept in `acc`.
    fn feed(&mut self, mut data: &[u8], guard: &Guard) {
        loop {
            if data.is_empty() || self.closing.is_some() {
                return;
            }
            if let Some(v) = &mut self.value {
                let (part, rest) = data.split_at(v.remaining().min(data.len()));
                v.extend(part);
                data = rest;
                self.fill_value();
                continue;
            }
            if self.hold {
                return self.keep(data);
            }
            if self.acc.is_empty() {
                let (n, next) = self.session.serve(data, &mut self.out, guard);
                data = &data[n..];
                if self.next(next) {
                    // What is left is the start of a request.
                    self.keep(data);
                    return self.start_value();
                }
                continue;
            }
            // `acc` holds the start of a request: complete it from `data`,
            // copying only as much as it needs if its length is known, and
            // serve the rest of `data` in place.
            let take = match self.session.need(&self.acc) {
                Some(n) if n > self.acc.len() => (n - self.acc.len()).min(data.len()),
                _ => data.len(),
            };
            self.keep(&data[..take]);
            data = &data[take..];
            self.serve_kept(guard);
        }
    }

    /// Serve what `acc` holds.
    fn serve_kept(&mut self, guard: &Guard) {
        debug_assert!(!self.filling);
        if self.acc.is_empty() || self.hold || self.closing.is_some() {
            return;
        }
        let (n, next) = self.session.serve(&self.acc, &mut self.out, guard);
        // Freed once empty, and shrunk once a large request is out of it.
        self.acc.consume(n, RECV_BUF);
        if self.next(next) {
            self.start_value();
        }
    }

    /// If `acc` holds the start of a large request that the session can
    /// take the rest of straight where it goes, start receiving it there:
    /// what `acc` has of it moves over, and `acc` is freed.
    fn start_value(&mut self) {
        debug_assert!(!self.filling);
        if self.value.is_some() || self.hold || self.closing.is_some() {
            return;
        }
        if self.large_rest().is_none() {
            return;
        }
        let Some((n, mut v)) = self.session.vacant(&self.acc) else {
            return;
        };
        // `acc` holds this one request and nothing after it: `serve` took
        // every complete one before it, and none can follow an incomplete
        // one.
        v.extend(&self.acc[n..]);
        self.acc = InputBuf::default();
        self.value = Some(v);
    }

    /// Serve the large request in `value` if all of it is in.
    fn fill_value(&mut self) {
        if self.value.as_ref().is_some_and(|v| v.remaining() == 0) {
            let v = self.value.take().expect("checked above");
            self.session.filled(v, &mut self.out);
            #[cfg(test)]
            VALUES_FILLED.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// No request has started arriving.
    fn idle(&self) -> bool {
        self.acc.is_empty() && self.value.is_none()
    }

    /// Record what `serve` returned; `true` for [`Next::Read`].
    fn next(&mut self, next: Next) -> bool {
        match next {
            Next::Read => return true,
            Next::Full => self.hold = true,
            Next::Close => self.closing = Some(self.session.lingers()),
        }
        false
    }

    /// Encrypt up to [`TLS_CHUNK`] of the queued answers into `buf`, with
    /// whatever else rustls has to send (handshake, alert, `close_notify`).
    fn encrypt(&mut self, tls: &mut rustls::ServerConnection, buf: &mut Vec<u8>) {
        if !self.out.is_empty() {
            // Without a buffer limit rustls takes all of the part, unless the
            // connection failed (a bad record in the input these answer):
            // then it takes nothing more, the answers are dropped, and only
            // its alert goes out before the close.
            let mut w = tls.writer();
            let mut taken = 0;
            for s in self.out.slices() {
                let s = &s[..s.len().min(TLS_CHUNK - taken)];
                if w.write_all(s).is_err() {
                    debug_assert!(self.closing.is_some());
                    taken = self.out.len();
                    break;
                }
                taken += s.len();
                if taken == TLS_CHUNK {
                    break;
                }
            }
            self.out.advance(taken);
        }
        while tls.wants_write() {
            tls.write_tls(buf).expect("writes into a Vec");
        }
        #[cfg(test)]
        TLS_OUT_PEAK.fetch_max(buf.capacity(), Ordering::Relaxed);
    }

    /// How much of the request `acc` holds the start of is still to come,
    /// if that makes it a large one (see [`DIRECT_MIN`]).
    fn large_rest(&self) -> Option<usize> {
        if let Some(v) = &self.value {
            return Some(v.remaining());
        }
        if self.acc.is_empty() {
            return None;
        }
        let rest = self.session.need(&self.acc)?.checked_sub(self.acc.len())?;
        (rest >= DIRECT_MIN).then_some(rest)
    }

    /// How much to receive straight into `acc`, if anything: the rest of a
    /// large request, or after one (`sticky`) whatever comes.
    fn direct_room(&self, sticky: bool) -> Option<usize> {
        if self.closing.is_some() {
            return None;
        }
        match self.large_rest() {
            Some(rest) => Some(rest),
            None => sticky.then_some(RECV_BUF),
        }
    }

    /// Append `data` to `acc`.
    fn keep(&mut self, data: &[u8]) {
        debug_assert!(!self.filling);
        if data.is_empty() {
            return;
        }
        if self.acc.spare() < data.len() {
            // Room for the whole request when its length is known, but no
            // more than twice what has arrived: a length is a claim, not
            // bytes on the wire.
            let have = self.acc.len() + data.len();
            let want = match self.session.need(&self.acc) {
                Some(n) => n.saturating_sub(self.acc.len()).min(have),
                None => 0,
            };
            self.acc
                .reserve(data.len().max(want).max(RECV_BUF.min(have * 2)));
        }
        self.acc.extend_from_slice(data);
    }
}

struct Conn {
    fd: OwnedFd,
    front: FrontId,
    /// Its slot in the worker's [`Slab`], and the slot's generation.
    idx: u32,
    generation: u32,
    tls: Option<Box<rustls::ServerConnection>>,
    io: Io,
    /// Ciphertext being sent, from the worker's pool, and how much of it
    /// has been.
    tls_out: Vec<u8>,
    tls_sent: usize,
    sending: bool,
    /// The slices of a vectored send, and its header: read by the kernel
    /// while the send is in flight, so they live here, behind the `Box`.
    iov: Vec<libc::iovec>,
    msg: libc::msghdr,
    recv: Recv,
    /// Receives left to make straight into `io.acc` before going back to
    /// the ring (see [`DIRECT_STICKY`]).
    sticky: u8,
    /// The poll for the peer's reset (see [`Worker::on_watch`]) is in
    /// flight.
    watch: bool,
    /// That poll saw the peer reset: a receive must not be left waiting
    /// on an empty socket.
    reset: bool,
    /// Requests in flight whose last completion has not been reaped; the
    /// connection is freed only when this is zero.
    ops: u32,
    state: State,
    /// The peer shut its write side (or the connection failed).
    eof: bool,
    /// The TLS handshake's deadline.
    first: Instant,
    deadline: Option<Instant>,
    /// The earliest timer heap entry for this connection, if any.
    timer: Option<Instant>,
    /// Received input; driven once the batch of completions is handled.
    dirty: bool,
}

/// The connections, by slot. A slot is reused only once every request of
/// its last connection has completed; its generation tells timers that
/// outlived the connection apart.
#[derive(Default)]
struct Slab {
    slots: Vec<(u32, Option<Box<Conn>>)>,
    free: Vec<u32>,
    live: usize,
}

impl Slab {
    fn insert(&mut self) -> (u32, u32) {
        self.live += 1;
        match self.free.pop() {
            Some(i) => {
                let s = &mut self.slots[i as usize];
                s.0 = s.0.wrapping_add(1);
                (i, s.0)
            }
            None => {
                self.slots.push((0, None));
                (self.slots.len() as u32 - 1, 0)
            }
        }
    }

    fn take(&mut self, idx: u32) -> Box<Conn> {
        self.slots[idx as usize]
            .1
            .take()
            .expect("a live connection")
    }

    fn put(&mut self, c: Box<Conn>) {
        let idx = c.idx as usize;
        self.slots[idx].1 = Some(c);
    }

    fn remove(&mut self, idx: u32) {
        self.live -= 1;
        self.free.push(idx);
    }

    fn get_mut(&mut self, idx: u32, generation: u32) -> Option<&mut Conn> {
        match self.slots.get_mut(idx as usize)? {
            (g, Some(c)) if *g == generation => Some(c),
            _ => None,
        }
    }
}

/// A listener a worker accepts connections for.
struct Listening {
    acceptor: Acceptor,
    /// Its poll for a connection to accept is in flight.
    polling: bool,
    /// After a failed accept: poll again then.
    retry: Option<Instant>,
    /// Its poll is being cancelled: it is being stopped.
    cancelling: bool,
    /// Being stopped: tell this once its poll is cancelled.
    stopped: Option<mpsc::Sender<()>>,
}

struct Worker {
    ring: Ring,
    bufs: BufRing,
    /// This worker's index among its peers.
    index: usize,
    peers: Arc<Peers>,
    mailbox: Arc<Mailbox>,
    listeners: Vec<Option<Listening>>,
    /// Where the eventfd read lands; read by the kernel, hence boxed.
    wake_buf: Box<u64>,
    conns: Slab,
    timers: BinaryHeap<Reverse<(Instant, u32, u32)>>,
    /// Requests whose last completion has not been reaped.
    inflight: usize,
    now: Instant,
    exiting: bool,
    /// Connections that received input in this batch of completions.
    dirty: Vec<(u32, u32)>,
    /// Ciphertext buffers no send is using (see [`TLS_BUF`]), and their
    /// total capacity.
    tls_pool: Vec<Vec<u8>>,
    tls_pooled: usize,
    /// A receive found the ring empty in this batch of completions.
    starved: bool,
    /// When the buffer ring is next trimmed; `None` while there is
    /// nothing to trim.
    trim_at: Option<Instant>,
}

impl Worker {
    fn new(index: usize, peers: Arc<Peers>, recv_buf: usize) -> io::Result<Self> {
        let ring = Ring::new()?;
        let bufs = BufRing::new(&ring, 0, RECV_BUFS, recv_buf, RECV_QUEUED)?;
        Ok(Self {
            ring,
            bufs,
            index,
            mailbox: peers.mailboxes[index].clone(),
            peers,
            listeners: Vec::new(),
            wake_buf: Box::new(0),
            conns: Slab::default(),
            timers: BinaryHeap::new(),
            inflight: 0,
            now: Instant::now(),
            exiting: false,
            dirty: Vec::new(),
            tls_pool: Vec::new(),
            tls_pooled: 0,
            starved: false,
            trim_at: None,
        })
    }

    fn run(&mut self) {
        self.arm_wake();
        let mut cqes = Vec::with_capacity(256);
        while !(self.exiting && self.inflight == 0) {
            let wait = self
                .timers
                .peek()
                .map(|Reverse((t, ..))| *t)
                .into_iter()
                .chain(self.trim_at)
                .chain(self.listeners.iter().flatten().filter_map(|l| l.retry))
                .min()
                .map(|t| t.saturating_duration_since(self.now));
            self.bufs.refill();
            if let Err(e) = self.ring.submit_and_wait(wait) {
                panic!("io_uring_enter: {e}");
            }
            self.now = Instant::now();
            self.ring.completions(&mut cqes);
            let guard = epoch::pin();
            for c in cqes.drain(..) {
                self.complete(c, &guard);
            }
            // More buffers queued only if the receives that found none were
            // competing with many others for them: one connection sending a
            // lot would take any number, and make them all resident.
            if std::mem::take(&mut self.starved)
                && self.dirty.len() * 2 >= usize::from(self.bufs.target())
            {
                self.bufs.starved();
            }
            self.drive_dirty(&guard);
            drop(guard);
            self.expire();
            self.trim();
            self.retry_accepts();
        }
        if let Err(e) = self.bufs.unregister(&self.ring) {
            debug!(error = %e, "unregistering the buffer ring");
        }
    }

    fn arm_wake(&mut self) {
        let sqe = opcode::Read::new(
            types::Fd(self.mailbox.wake.as_raw_fd()),
            (&raw mut *self.wake_buf).cast(),
            8,
        )
        .build()
        .user_data(WAKE);
        // SAFETY: `wake_buf` is boxed and lives as long as the worker,
        // which does not exit before this read completes; the eventfd is
        // owned by the mailbox, which the worker holds.
        unsafe { self.ring.push(&sqe) };
        self.inflight += 1;
    }

    fn complete(&mut self, c: cqueue::Entry, guard: &Guard) {
        let kind = c.user_data() & 0xff;
        let idx = (c.user_data() >> 8) as u32;
        match kind {
            WAKE => {
                self.inflight -= 1;
                return self.on_wake(guard);
            }
            LISTEN => {
                self.inflight -= 1;
                return self.on_listen(idx as usize, c.result(), guard);
            }
            UNLISTEN => {
                self.inflight -= 1;
                return;
            }
            _ => {}
        }
        let mut conn = self.conns.take(idx);
        debug_assert_eq!(conn.generation & 0xff_ffff, (c.user_data() >> 40) as u32);
        match kind {
            RECV => self.on_recv(&mut conn, &c, guard),
            DIRECT => self.on_direct(&mut conn, c.result(), guard),
            SEND => self.on_send(&mut conn, c.result(), guard),
            WATCH => self.on_watch(&mut conn, c.result()),
            _ => {
                debug_assert_eq!(kind, CANCEL);
                self.done(&mut conn);
            }
        }
        self.settle(conn);
    }

    /// Queue `sqe` for `c`; it counts as in flight, and `c` is not freed,
    /// until [`done`](Self::done) is called for its last completion.
    ///
    /// # Safety
    ///
    /// As for [`Ring::push`].
    unsafe fn push(&mut self, c: &mut Conn, sqe: &squeue::Entry) {
        // SAFETY: forwarded to the caller.
        unsafe { self.ring.push(sqe) };
        c.ops += 1;
        self.inflight += 1;
    }

    /// One of `c`'s requests has posted its last completion.
    fn done(&mut self, c: &mut Conn) {
        c.ops -= 1;
        self.inflight -= 1;
    }

    /// Put `c` back in its slot, or free it if it is closed and nothing of
    /// it is in flight any more.
    fn settle(&mut self, c: Box<Conn>) {
        if c.state == State::Dead && c.ops == 0 {
            // Dropping closes the socket and, with the session, gives back
            // the connection's slot under the limit.
            let idx = c.idx;
            drop(c);
            self.conns.remove(idx);
        } else {
            self.conns.put(c);
        }
    }

    fn on_wake(&mut self, guard: &Guard) {
        let cmds =
            std::mem::take(&mut *self.mailbox.queue.lock().unwrap_or_else(|e| e.into_inner()));
        for cmd in cmds {
            match cmd {
                Cmd::Conn(new) => self.adopt(new, guard),
                Cmd::Listen(acceptor) => {
                    let l = Listening {
                        acceptor,
                        polling: false,
                        retry: None,
                        cancelling: false,
                        stopped: None,
                    };
                    let li = match self.listeners.iter().position(Option::is_none) {
                        Some(li) => {
                            self.listeners[li] = Some(l);
                            li
                        }
                        None => {
                            self.listeners.push(Some(l));
                            self.listeners.len() - 1
                        }
                    };
                    self.poll_listener(li);
                }
                Cmd::Unlisten(front, done) => match self.listener_of(front) {
                    Some(li) => self.unlisten(li, Some(done)),
                    None => drop(done.send(())),
                },
                // A listener that stopped meanwhile drops it: the slot goes
                // to the next in line.
                Cmd::Admitted(front, permit) => {
                    if let Some(li) = self.listener_of(front) {
                        self.listeners[li]
                            .as_mut()
                            .expect("a listener")
                            .acceptor
                            .admitted(permit);
                        self.accept(li, guard);
                    }
                }
                Cmd::Stop(front) => self.each(Some(front), |w, c| {
                    c.io.session.stop();
                    w.drive(c, guard);
                }),
                Cmd::Abort(front) => self.each(Some(front), Self::close),
                Cmd::Exit => {
                    self.exiting = true;
                    for li in 0..self.listeners.len() {
                        if self.listeners[li].is_some() {
                            self.unlisten(li, None);
                        }
                    }
                    self.each(None, Self::close);
                }
                #[cfg(test)]
                Cmd::Pause(d) => std::thread::sleep(d),
            }
        }
        if !self.exiting {
            self.arm_wake();
        }
    }

    /// The listener of `front` that is not being stopped, if any.
    fn listener_of(&self, front: FrontId) -> Option<usize> {
        self.listeners.iter().position(|l| {
            l.as_ref().is_some_and(|l| {
                !l.cancelling && l.stopped.is_none() && l.acceptor.front() == front
            })
        })
    }

    /// Wait for a connection on listener `li`.
    fn poll_listener(&mut self, li: usize) {
        let l = self.listeners[li].as_mut().expect("a listener");
        let sqe = opcode::PollAdd::new(types::Fd(l.acceptor.fd()), libc::POLLIN as u32)
            .build()
            .user_data(user_data(LISTEN, li as u32, 0));
        // SAFETY: names no buffer; the listener's fd is closed only once
        // this poll has completed (see `unlisten`).
        unsafe { self.ring.push(&sqe) };
        self.inflight += 1;
        l.polling = true;
    }

    fn on_listen(&mut self, li: usize, res: i32, guard: &Guard) {
        let l = self.listeners[li].as_mut().expect("a listener");
        l.polling = false;
        if l.cancelling || l.stopped.is_some() || self.exiting {
            return self.unlisten(li, None);
        }
        if res < 0 {
            warn!(error = %io::Error::from_raw_os_error(-res), "waiting for connections failed");
            l.retry = Some(self.now + ACCEPT_BACKOFF);
            return;
        }
        self.accept(li, guard);
    }

    /// Accept what is waiting on listener `li`, each connection under a
    /// slot of the connection limit taken first, and deal them out to the
    /// workers in turn; then poll for more. At the limit the listener waits
    /// for a slot (`Cmd::Admitted`), and peers wait in its backlog.
    fn accept(&mut self, li: usize, guard: &Guard) {
        for n in 0..ACCEPT_BATCH {
            let l = self.listeners[li].as_mut().expect("a listener");
            // Only a waiting connection queues the listener for a slot.
            if n > 0 && !l.acceptor.waiting() {
                break;
            }
            let front = l.acceptor.front();
            let mailbox = &self.mailbox;
            if !l.acceptor.admit(|| Waker {
                mailbox: mailbox.clone(),
                front,
            }) {
                return;
            }
            match l.acceptor.accept() {
                Ok(Some(new)) => self.deal(new, guard),
                Ok(None) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    warn!(error = %e, "accept failed");
                    l.retry = Some(self.now + ACCEPT_BACKOFF);
                    return;
                }
            }
        }
        self.poll_listener(li);
    }

    /// Serve `new` on the next worker in turn.
    fn deal(&mut self, new: NewConn, guard: &Guard) {
        let i = self.peers.next.fetch_add(1, Ordering::Relaxed) % self.peers.mailboxes.len();
        if i == self.index {
            self.adopt(new, guard);
        } else {
            self.peers.mailboxes[i].send(Cmd::Conn(new));
        }
    }

    /// Poll again the listeners whose accept failed a while ago.
    fn retry_accepts(&mut self) {
        for li in 0..self.listeners.len() {
            if let Some(l) = &mut self.listeners[li]
                && l.retry.is_some_and(|t| t <= self.now)
            {
                l.retry = None;
                self.poll_listener(li);
            }
        }
    }

    /// Stop accepting on listener `li`: out of the queue for a slot, its
    /// poll cancelled, and once that has completed, its fd closed and
    /// `done` told.
    fn unlisten(&mut self, li: usize, done: Option<mpsc::Sender<()>>) {
        let l = self.listeners[li].as_mut().expect("a listener");
        l.acceptor.stop();
        if done.is_some() {
            l.stopped = done;
        }
        if l.polling {
            if !l.cancelling {
                l.cancelling = true;
                let sqe = opcode::AsyncCancel::new(user_data(LISTEN, li as u32, 0))
                    .build()
                    .user_data(user_data(UNLISTEN, li as u32, 0));
                // SAFETY: names no buffer.
                unsafe { self.ring.push(&sqe) };
                self.inflight += 1;
            }
            // `on_listen` comes back here once the poll has completed.
            return;
        }
        let l = self.listeners[li].take().expect("a listener");
        // Dropped first: the fd is closed before the caller hears.
        drop(l.acceptor);
        if let Some(done) = l.stopped {
            let _ = done.send(());
        }
    }

    /// Run `f` on every connection of `front` (`None`: of every front).
    fn each(&mut self, front: Option<FrontId>, mut f: impl FnMut(&mut Self, &mut Conn)) {
        for idx in 0..self.conns.slots.len() as u32 {
            let Some(c) = &self.conns.slots[idx as usize].1 else {
                continue;
            };
            if front.is_some_and(|f| f != c.front) {
                continue;
            }
            let mut c = self.conns.take(idx);
            f(self, &mut c);
            self.settle(c);
        }
    }

    fn adopt(&mut self, new: NewConn, guard: &Guard) {
        let tls = match new.tls.map(rustls::ServerConnection::new).transpose() {
            Ok(tls) => tls.map(|mut t| {
                // `Io::encrypt` hands it at most `TLS_CHUNK` at a time, and
                // rustls must take each part whole.
                t.set_buffer_limit(None);
                Box::new(t)
            }),
            Err(e) => {
                debug!(error = %e, "tls session not created");
                return;
            }
        };
        if self.exiting {
            return;
        }
        let (idx, generation) = self.conns.insert();
        let mut c = Box::new(Conn {
            fd: new.fd,
            front: new.front,
            idx,
            generation,
            tls,
            io: Io {
                session: new.session,
                acc: InputBuf::default(),
                value: None,
                out: FrameWriter::unallocated(16 << 10, oxicache_wire::io::INLINE_BODY),
                hold: false,
                filling: false,
                closing: None,
            },
            tls_out: Vec::new(),
            tls_sent: 0,
            sending: false,
            iov: Vec::new(),
            // SAFETY: an all-zero msghdr is a valid empty one.
            msg: unsafe { std::mem::zeroed() },
            recv: Recv::Off,
            sticky: 0,
            watch: false,
            reset: false,
            ops: 0,
            state: State::Open,
            eof: false,
            first: new.first,
            deadline: None,
            timer: None,
            dirty: false,
        });
        let sqe = opcode::PollAdd::new(
            types::Fd(c.fd.as_raw_fd()),
            (libc::POLLERR | libc::POLLHUP | libc::POLLRDHUP) as u32,
        )
        .build()
        .user_data(user_data(WATCH, idx, generation));
        // SAFETY: names no buffer; the fd is closed only once `ops` is zero.
        unsafe { self.push(&mut c, &sqe) };
        c.watch = true;
        self.drive(&mut c, guard);
        self.settle(c);
    }

    fn on_recv(&mut self, c: &mut Conn, cqe: &cqueue::Entry, guard: &Guard) {
        if !cqueue::more(cqe.flags()) {
            c.recv = Recv::Off;
            self.done(c);
        }
        match cqe.result() {
            n if n > 0 => {
                let bid = cqueue::buffer_select(cqe.flags())
                    .expect("a receive with data names its buffer");
                // SAFETY: the kernel wrote `n` bytes to buffer `bid` and
                // hands it to us until it is recycled below; nothing here
                // keeps the slice past that.
                let data = unsafe { &*self.bufs.take(bid, n as usize) };
                self.input(c, data, guard);
                self.bufs.recycle(bid);
            }
            0 => c.eof = true,
            e if e == -libc::ENOBUFS => self.starved = true,
            e if e == -libc::ECANCELED => {}
            e => {
                debug!(error = %io::Error::from_raw_os_error(-e), "receive failed");
                return self.close(c);
            }
        }
        // The socket is empty, so the receive waits for a wakeup; after a
        // reset none comes (see `on_watch`): start it over.
        if c.reset && cqueue::more(cqe.flags()) && !cqueue::sock_nonempty(cqe.flags()) {
            self.cancel_recv(c);
        }
        self.mark_dirty(c);
    }

    /// Every receive of the batch is served first, then the answers go out
    /// in one send: one write per drained burst, and nothing held back (and
    /// copied) because a send went out mid-burst.
    fn mark_dirty(&mut self, c: &mut Conn) {
        if !c.dirty {
            c.dirty = true;
            self.dirty.push((c.idx, c.generation));
        }
    }

    /// Receive up to `room` bytes straight into `acc`. A request's length
    /// is a claim, not bytes on the wire, so `acc` grows with what arrives:
    /// doubling, and once half the request is in, by all of the rest in one
    /// step, so the tail is not copied again.
    fn recv_direct(&mut self, c: &mut Conn, room: usize) {
        if let Some(v) = &mut c.io.value {
            let room = room.min(v.remaining());
            let sqe = opcode::Recv::new(types::Fd(c.fd.as_raw_fd()), v.spare_ptr(), room as u32)
                .build()
                .user_data(user_data(DIRECT, c.idx, c.generation));
            // SAFETY: the kernel writes at most `room` bytes, the rest of
            // the value's, which do not move: `filling` keeps everything
            // off `value` until the completion is reaped, and the
            // connection (with `value`) is freed only once `ops` is zero.
            // The fd is closed only then too.
            unsafe { self.push(c, &sqe) };
            c.io.filling = true;
            c.recv = Recv::Direct;
            return;
        }
        let acc = &mut c.io.acc;
        let want = if acc.len() >= room {
            room
        } else {
            room.min(acc.len().max(RECV_BUF))
        };
        acc.reserve(want);
        let room = acc.spare().min(room);
        let sqe = opcode::Recv::new(types::Fd(c.fd.as_raw_fd()), acc.spare_ptr(), room as u32)
            .build()
            .user_data(user_data(DIRECT, c.idx, c.generation));
        // SAFETY: the kernel writes at most `room` bytes into `acc`'s spare
        // capacity, which stays where it is: `filling` keeps everything
        // off `acc` until the completion is reaped, and the connection
        // (with `acc`) is freed only once `ops` is zero. The fd is closed
        // only then too.
        unsafe { self.push(c, &sqe) };
        c.io.filling = true;
        c.recv = Recv::Direct;
    }

    fn on_direct(&mut self, c: &mut Conn, res: i32, guard: &Guard) {
        c.recv = Recv::Off;
        c.io.filling = false;
        self.done(c);
        match res {
            n if n > 0 => {
                // SAFETY: the kernel wrote the next `n` bytes, within the
                // room the receive was given.
                unsafe {
                    match &mut c.io.value {
                        Some(v) => v.added(n as usize),
                        None => c.io.acc.added(n as usize),
                    }
                }
                #[cfg(test)]
                DIRECT_RECEIVED.fetch_add(n as usize, Ordering::Relaxed);
                if c.state == State::Open {
                    c.io.fill_value();
                    c.io.serve_kept(guard);
                }
                c.sticky = match c.io.large_rest() {
                    Some(_) => DIRECT_STICKY,
                    None => c.sticky.saturating_sub(1),
                };
            }
            0 => c.eof = true,
            e if e == -libc::ECANCELED => {}
            e => {
                debug!(error = %io::Error::from_raw_os_error(-e), "receive failed");
                return self.close(c);
            }
        }
        self.mark_dirty(c);
    }

    /// The poll for the peer's reset completed. A multishot receive misses
    /// a reset that arrives while data is still queued (Linux 6.18): the
    /// receive that empties the socket goes back to waiting for a wakeup,
    /// since only a FIN, not a reset, makes the kernel try once more, and
    /// the reset's wakeup has already been spent on that data. Its error
    /// is never posted, and the connection would hold its slot until a
    /// deadline. So a reset restarts the receive (cancel, and `drive` arms
    /// it again), and a new one reads what is left and then the error.
    fn on_watch(&mut self, c: &mut Conn, res: i32) {
        c.watch = false;
        self.done(c);
        // A FIN (`POLLRDHUP` alone) is reported by the receive itself.
        if res > 0 && res & i32::from(libc::POLLERR | libc::POLLHUP) != 0 {
            c.reset = true;
            self.cancel_recv(c);
        }
    }

    /// Cancel `c`'s receive, if one is armed; its last completion turns it
    /// off, and `drive` arms it again if input is still wanted.
    fn cancel_recv(&mut self, c: &mut Conn) {
        let kind = match c.recv {
            Recv::On => RECV,
            Recv::Direct => DIRECT,
            Recv::Off | Recv::Cancelling => return,
        };
        if c.state == State::Dead {
            return;
        }
        let sqe = opcode::AsyncCancel::new(user_data(kind, c.idx, c.generation))
            .build()
            .user_data(user_data(CANCEL, c.idx, c.generation));
        // SAFETY: names no buffer.
        unsafe { self.push(c, &sqe) };
        c.recv = Recv::Cancelling;
    }

    fn drive_dirty(&mut self, guard: &Guard) {
        for (idx, generation) in std::mem::take(&mut self.dirty) {
            if self.conns.get_mut(idx, generation).is_none() {
                continue;
            }
            let mut c = self.conns.take(idx);
            c.dirty = false;
            self.drive(&mut c, guard);
            self.settle(c);
        }
    }

    /// Hand received bytes to the connection.
    fn input(&mut self, c: &mut Conn, data: &[u8], guard: &Guard) {
        match c.state {
            State::Open => {}
            State::Linger { end } => {
                // Dropped; the wait for the next read starts again.
                c.deadline = Some((self.now + LINGER_READ).min(end));
                return;
            }
            State::Notify | State::Dead => return,
        }
        let Some(tls) = &mut c.tls else {
            return c.io.feed(data, guard);
        };
        let mut rest = data;
        // `read_tls` takes at most what its buffer has room for; every
        // record it completes is decrypted and served before the next part.
        while !rest.is_empty() {
            let state = match tls.read_tls(&mut rest) {
                // Past the peer's `close_notify` rustls takes nothing more
                // (and would return 0 forever): the rest is dropped.
                Ok(0) => {
                    c.eof = true;
                    return;
                }
                Ok(_) => tls.process_new_packets().map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            match state {
                Ok(s) if s.peer_has_closed() => c.eof = true,
                Ok(_) => {}
                Err(e) => {
                    debug!(error = %e, "tls error");
                    // The alert rustls queued goes out, then the connection
                    // closes.
                    c.io.closing = Some(false);
                    c.eof = true;
                    return;
                }
            }
            let mut reader = tls.reader();
            loop {
                match reader.fill_buf() {
                    Ok([]) => {
                        // `close_notify`: nothing more will come.
                        c.eof = true;
                        break;
                    }
                    Ok(plain) => {
                        let n = plain.len();
                        c.io.feed(plain, guard);
                        reader.consume(n);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(_) => {
                        c.eof = true;
                        break;
                    }
                }
            }
        }
    }

    fn on_send(&mut self, c: &mut Conn, res: i32, guard: &Guard) {
        c.sending = false;
        self.done(c);
        if c.state == State::Dead {
            return;
        }
        if res < 0 {
            debug!(error = %io::Error::from_raw_os_error(-res), "send failed");
            return self.close(c);
        }
        let n = res as usize;
        if c.tls.is_some() {
            c.tls_sent += n;
            if c.tls_sent < c.tls_out.len() {
                self.send(c);
                return;
            }
            c.tls_out.clear();
            c.tls_sent = 0;
            // The next part of a large answer, in the same buffer.
            if !c.io.out.is_empty() && self.send(c) {
                return;
            }
            self.give_back(std::mem::take(&mut c.tls_out));
        } else {
            c.io.out.advance(n);
            if !c.io.out.is_empty() {
                self.send(c);
                return;
            }
        }
        c.io.out.release();
        self.drive(c, guard);
    }

    /// Move `c` along after anything happened to it: serve what was held
    /// back, write what is queued, close, or wait for input; then arm or
    /// cancel its receive and its timer to match.
    fn drive(&mut self, c: &mut Conn, guard: &Guard) {
        if !c.sending {
            match c.state {
                State::Open => self.drive_open(c, guard),
                State::Notify => self.shut_write(c),
                // The peer is done too: nothing left to drain.
                State::Linger { .. } if c.eof => self.close(c),
                State::Linger { .. } | State::Dead => {}
            }
        }
        if c.state == State::Dead {
            return;
        }
        let want_recv = !c.eof
            && match c.state {
                // Hold back a peer that sends faster than it reads.
                State::Open => !c.io.hold || c.io.acc.len() < MAX_HELD_INPUT,
                State::Notify | State::Linger { .. } => true,
                State::Dead => false,
            };
        // The rest of a large request goes straight into `acc`; a multishot
        // receive is stopped first. Not while answers are being written:
        // `acc` holds what they answer until then, and is served as soon as
        // they are out, which a receive into it would hold up.
        let direct = match (&c.tls, c.state) {
            (None, State::Open) if want_recv => {
                if c.io.large_rest().is_some() {
                    c.sticky = DIRECT_STICKY;
                }
                c.io.direct_room(c.sticky > 0)
            }
            _ => None,
        };
        match (want_recv, c.recv) {
            (true, Recv::Off) if let Some(room) = direct => {
                if !c.io.hold {
                    self.recv_direct(c, room);
                }
            }
            (true, Recv::On) if direct.is_some() => self.cancel_recv(c),
            (true, Recv::Off) => {
                let sqe = opcode::RecvMulti::new(types::Fd(c.fd.as_raw_fd()), self.bufs.group())
                    .build()
                    .user_data(user_data(RECV, c.idx, c.generation));
                // SAFETY: the buffers are the ring's, which outlives every
                // request (`run` unregisters it only when nothing is in
                // flight); the fd is closed only once `ops` is zero.
                unsafe { self.push(c, &sqe) };
                c.recv = Recv::On;
            }
            (false, Recv::On | Recv::Direct) => self.cancel_recv(c),
            _ => {}
        }
        self.arm_timer(c);
    }

    fn drive_open(&mut self, c: &mut Conn, guard: &Guard) {
        debug_assert!(!(c.io.hold && c.io.filling));
        if c.io.hold {
            c.io.hold = false;
            c.io.serve_kept(guard);
        }
        if self.send(c) {
            let closing = c.io.closing.is_some();
            c.deadline = c.io.session.flush_deadline(self.now, closing);
            return;
        }
        if let Some(linger) = c.io.closing {
            return self.end(c, linger);
        }
        if c.eof {
            return self.end(c, c.io.session.lingers());
        }
        if c.io.idle() && c.io.session.idle_close() {
            return self.linger(c);
        }
        c.deadline = match &c.tls {
            Some(t) if t.is_handshaking() => Some(c.first),
            _ => c.io.session.read_deadline(self.now),
        };
    }

    /// Start writing what is queued, if anything; `true` if a send is now
    /// in flight.
    fn send(&mut self, c: &mut Conn) -> bool {
        debug_assert!(!c.sending);
        let fd = types::Fd(c.fd.as_raw_fd());
        let sqe = if let Some(tls) = &mut c.tls {
            if c.tls_out.is_empty() {
                if c.tls_out.capacity() == 0 {
                    c.tls_out = self.tls_pool.pop().unwrap_or_default();
                    self.tls_pooled -= c.tls_out.capacity();
                }
                c.io.encrypt(tls, &mut c.tls_out);
                if c.tls_out.is_empty() {
                    self.give_back(std::mem::take(&mut c.tls_out));
                    return false;
                }
            }
            let rest = &c.tls_out[c.tls_sent..];
            opcode::Send::new(fd, rest.as_ptr(), rest.len() as u32)
                .flags(libc::MSG_NOSIGNAL)
                .build()
        } else {
            if c.io.out.is_empty() {
                return false;
            }
            c.iov.clear();
            c.iov
                .extend(c.io.out.slices().take(MAX_IOV).map(|s| libc::iovec {
                    iov_base: s.as_ptr().cast_mut().cast(),
                    iov_len: s.len(),
                }));
            if let [one] = c.iov[..] {
                opcode::Send::new(fd, one.iov_base.cast(), one.iov_len as u32)
                    .flags(libc::MSG_NOSIGNAL)
                    .build()
            } else {
                c.msg.msg_iov = c.iov.as_mut_ptr();
                c.msg.msg_iovlen = c.iov.len();
                opcode::SendMsg::new(fd, &raw const c.msg)
                    .flags(libc::MSG_NOSIGNAL as u32)
                    .build()
            }
        };
        // SAFETY: the send reads `tls_out`, or `out`'s pieces through
        // `iov` and `msg`, all owned by the boxed connection, which is
        // neither freed nor written to (`sending` holds back everything that
        // would) until the send's completion is reaped.
        unsafe { self.push(c, &sqe.user_data(user_data(SEND, c.idx, c.generation))) };
        c.sending = true;
        // Input that arrives meanwhile is kept, and served once this is out.
        c.io.hold = true;
        true
    }

    /// Pool a ciphertext buffer a send is done with, unless it is larger
    /// than a part needs or the pool is full.
    fn give_back(&mut self, buf: Vec<u8>) {
        let cap = buf.capacity();
        if cap > 0 && cap <= TLS_BUF && self.tls_pooled + cap <= TLS_POOL {
            self.tls_pooled += cap;
            self.tls_pool.push(buf);
        }
    }

    /// Close `c` once its last answers are out: lingering, or at once.
    fn end(&mut self, c: &mut Conn, linger: bool) {
        if linger {
            self.linger(c)
        } else {
            self.close(c)
        }
    }

    /// Lingering close: `close_notify` first under TLS, then shut the
    /// write side and drain input for at most [`LINGER`].
    fn linger(&mut self, c: &mut Conn) {
        c.io.closing = None;
        if let Some(tls) = &mut c.tls {
            tls.send_close_notify();
            c.state = State::Notify;
            if self.send(c) {
                c.deadline = Some(self.now + LINGER_READ);
                return;
            }
        }
        self.shut_write(c);
    }

    fn shut_write(&mut self, c: &mut Conn) {
        // SAFETY: plain syscall on our socket.
        unsafe { libc::shutdown(c.fd.as_raw_fd(), libc::SHUT_WR) };
        if c.eof {
            return self.close(c);
        }
        let end = self.now + LINGER;
        c.state = State::Linger { end };
        c.deadline = Some((self.now + LINGER_READ).min(end));
    }

    /// Close `c`: cancel what is in flight; it is freed once those
    /// completions are in (see [`settle`](Self::settle)).
    fn close(&mut self, c: &mut Conn) {
        if c.state == State::Dead {
            return;
        }
        c.state = State::Dead;
        c.deadline = None;
        if c.recv != Recv::Off || c.sending || c.watch {
            let fd: RawFd = c.fd.as_raw_fd();
            let sqe = opcode::AsyncCancel2::new(types::CancelBuilder::fd(types::Fd(fd)).all())
                .build()
                .user_data(user_data(CANCEL, c.idx, c.generation));
            // SAFETY: names no buffer.
            unsafe { self.push(c, &sqe) };
        }
    }

    fn arm_timer(&mut self, c: &mut Conn) {
        if let Some(d) = c.deadline
            && c.timer.is_none_or(|t| d < t)
        {
            // Entries of closed connections and superseded ones stay until
            // they come up; rebuild once they outnumber the live ones. Before
            // the push: `c` is out of its slot, so a rebuild leaves it out.
            if self.timers.len() >= 2 * self.conns.live + TIMER_SLACK {
                self.rebuild_timers();
            }
            c.timer = Some(d);
            self.timers.push(Reverse((d, c.idx, c.generation)));
        }
    }

    /// One entry per connection in its slot that has a timer. Not the one
    /// being handled, which is out of its slot: its caller pushes it again.
    fn rebuild_timers(&mut self) {
        self.timers = self
            .conns
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, (generation, c))| {
                Some(Reverse((c.as_ref()?.timer?, i as u32, *generation)))
            })
            .collect();
    }

    /// Trim the buffer ring every [`TRIM_EVERY`] while it has anything to
    /// give back.
    fn trim(&mut self) {
        match self.trim_at {
            Some(t) if t <= self.now => {
                self.bufs.trim();
                self.trim_at = self.bufs.busy().then(|| self.now + TRIM_EVERY);
            }
            None if self.bufs.busy() => self.trim_at = Some(self.now + TRIM_EVERY),
            _ => {}
        }
    }

    /// Close every connection whose deadline has passed.
    fn expire(&mut self) {
        while let Some(&Reverse((t, idx, generation))) = self.timers.peek()
            && t <= self.now
        {
            self.timers.pop();
            let Some(c) = self.conns.get_mut(idx, generation) else {
                continue;
            };
            if c.timer != Some(t) {
                continue;
            }
            c.timer = None;
            match c.deadline {
                Some(d) if d <= self.now => {
                    let mut c = self.conns.take(idx);
                    debug!("deadline passed, closing");
                    self.close(&mut c);
                    self.settle(c);
                }
                Some(d) => {
                    c.timer = Some(d);
                    self.timers.push(Reverse((d, idx, generation)));
                }
                None => {}
            }
        }
    }
}
