//! The threads connections are served on: one per CPU, each with an
//! io_uring of its own and an event loop over it. A connection is handed to
//! one worker when it is accepted and stays there, so serving a request
//! never wakes a second thread or moves the connection's state between
//! cores. Listeners are served on the workers too, each on one of them,
//! which accepts its connections and deals them out to all the workers in
//! turn: there is no accept thread ([`accept`]). Other threads reach a
//! worker through its mailbox, a command queue and an eventfd the ring
//! reads.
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
//!   A send that fits the socket's buffer, as nearly all do, is over with
//!   that call and posts no completion, which would end the wait
//!   ([`quiet`]); [`Worker::sends_done`] follows it up with the next batch.
//! - Deadlines are kept per connection and checked against one timer heap
//!   per worker, which holds at most one entry per connection: a request
//!   that moves a deadline later costs a store, not a timer.
//! - TLS is rustls fed by hand ([`tls`]): every record of a
//!   receive is decrypted and its requests served before the answers are
//!   encrypted and sent together.
//!
//! The protocol itself is a [`Session`]: the framed protocol
//! ([`crate::tcp`]) or HTTP/1.1 ([`crate::h1`]), fed and buffered by the
//! connection's [`Io`] ([`session`]).
//!
//! A connection's life: [`adopt`](Worker::adopt) arms the reset poll and
//! [`drive`](Worker::drive) its receive; every completion, and every batch
//! of input, ends in `drive`, which serves what was held back, sends what is
//! queued, and arms or cancels the receive and the deadline to match. A
//! session that is done closes it at once, or (HTTP) shuts the write side
//! and drains input for a while first ([`State::Linger`]).
//! [`close`](Worker::close) cancels whatever is in flight; the connection
//! (its socket, buffers and slot under the limit) is freed only once the
//! last of those completions is in, since until then the kernel may still
//! read or write its buffers.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use io_uring::{cqueue, opcode, squeue, types};
use oxicache_core::epoch::{self, Guard};
use oxicache_wire::io::{BUF, MAX_IOV};
use parking_lot::Mutex;
use tracing::{debug, warn};

use crate::tcp::{Acceptor, Permit};
use crate::uring::{BufRing, QUIET, Ring, quiet, whole_pages};

mod accept;
#[cfg(feature = "bench")]
pub mod fed;
mod session;
mod tls;

use accept::Listening;
use session::Io;
pub(crate) use session::{Next, Session, Warm};
use tls::Tls;

/// Provided buffers per worker, and their size: a receive takes one buffer
/// and fills it with as much as the socket holds, up to its size. Only
/// [`RECV_QUEUED`] are handed to the kernel at first, more once a receive
/// finds none left; a buffer costs memory only once data lands in it.
const RECV_BUFS: u16 = 128;
const RECV_BUF: usize = 32 << 10;
const RECV_QUEUED: u16 = 16;
/// All the workers' provided buffers together come to at most this share of
/// the cache's capacity (1/32), but for the first [`RECV_QUEUED`] of each: they
/// stay resident while the workers are busy, and the entries make room for
/// them.
const RECV_SHARE: usize = 32;
/// A connection that always has more input takes all the buffers there are, and
/// another waits for every such connection in turn. Once one has got none for
/// [`DRY_MAX`], receives take one buffer each for this long: fair, but 17 % more
/// CPU where all send values of 64 KiB.
const SHARE_FOR: Duration = Duration::from_secs(1);
const DRY_MAX: Duration = Duration::from_millis(50);
/// How often a busy worker has the process's memory looked at
/// ([`oxicache_core::measure`]).
const MEASURE_EVERY: Duration = Duration::from_millis(2);
/// How long a worker that finds no memory for its ring tries again.
const RING_PATIENCE: Duration = Duration::from_secs(1);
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
/// Answer buffers (`FrameWriter` chunks) a worker keeps for its
/// connections' next answers, in bytes. A connection gives its buffer back
/// once its answers are out, so an idle one holds none; pooling them saves
/// a 16 KiB allocation and free per send.
const OUT_POOL: usize = 256 << 10;
/// As above, but between two trims (see [`TRIM_EVERY`]): a buffer for each
/// connection one batch of completions answers. The kernel hands out up to
/// 40 receives in one go (Linux 6.18), and with fewer buffers the rest are
/// allocated and freed, 16 KiB each, in every batch.
const OUT_POOL_BUSY: usize = 1 << 20;
/// Vectored sends' headers and slices ([`Gather`]) a worker keeps for the
/// next ones, about 1 KiB each: as many as are in flight at once under a
/// steady load of large answers.
const GATHER_POOL: usize = 64;
/// The process warns this often at most of requests it has no memory for:
/// clients may well send them again.
const REFUSED_WARN_EVERY: Duration = Duration::from_secs(60);
/// What the tests read of how their server's workers served, kept per
/// set of workers: tests run at once, each with a server of its own, and
/// counts shared by all of them would mix theirs together.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Probe {
    /// Bytes received straight into connections' input buffers or values.
    pub(crate) direct_received: AtomicUsize,
    /// Requests served from a [`Vacant`] (see [`Session::vacant`]).
    pub(crate) values_filled: AtomicUsize,
    /// The largest ciphertext buffer a connection has held.
    pub(crate) tls_out_peak: AtomicUsize,
}

#[cfg(test)]
thread_local! {
    /// The probe of the workers this thread is one of, if any.
    static PROBE: std::cell::RefCell<Option<Arc<Probe>>> = const { std::cell::RefCell::new(None) };
}

/// Count something on this worker thread's probe; nothing on any other
/// thread (a session driven by a unit test).
#[cfg(test)]
pub(crate) fn probe(f: impl FnOnce(&Probe)) {
    PROBE.with_borrow(|p| {
        if let Some(p) = p {
            f(p);
        }
    });
}
/// Timer heap entries kept past two per live connection before the heap
/// is rebuilt; small in tests, so they rebuild it often.
const TIMER_SLACK: usize = if cfg!(test) { 0 } else { 1024 };
/// How long a worker answers ClientHellos before it goes back to its other
/// connections. One takes 0.15 ms with an ECDSA key, 0.8 with an RSA key of 2048
/// bits and 6 with one of 4096. Only one each time round cost 8 % more CPU.
const HELLO_TIME: Duration = Duration::from_micros(500);
/// Lingering close (HTTP): after the last response, input is read and
/// dropped for up to this long, and until a read waits longer than
/// `LINGER_READ`, so a client still sending a body it was refused gets the
/// response rather than a reset.
pub(crate) const LINGER: Duration = Duration::from_secs(5);
const LINGER_READ: Duration = Duration::from_secs(1);

/// Which listener a connection came from, so a stop or an abort reaches
/// only its connections.
pub(crate) type FrontId = u64;

/// A fresh [`FrontId`].
pub(crate) fn front_id() -> FrontId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// A connection for a worker to serve.
pub(crate) struct NewConn {
    pub fd: OwnedFd,
    pub front: FrontId,
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub session: Box<dyn Session>,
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
    /// Wait for connections on this front end's listener again (see
    /// [`Worker::accept`]).
    Resume(FrontId),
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
        let mut q = self.queue.lock();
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
    /// Why a worker could not start (no io_uring, or no more threads), reported
    /// by the first `bind`.
    error: Option<(io::ErrorKind, String)>,
}

/// Every worker's mailbox, for dealing out accepted connections in turn.
struct Peers {
    mailboxes: Box<[Arc<Mailbox>]>,
    next: AtomicUsize,
    /// How many provided buffers each may keep queued ([`RECV_SHARE`]).
    recv_bufs: AtomicU16,
    #[cfg(test)]
    probe: Arc<Probe>,
}

impl Workers {
    /// One thread per CPU. One that cannot be started is reported by
    /// [`check`](Self::check).
    pub fn new() -> Self {
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        Self::with(threads, RECV_BUF)
    }

    /// `threads` workers whose provided buffers are `recv_buf` bytes (tests
    /// use small ones, for many receives of little data).
    pub fn with(threads: usize, recv_buf: usize) -> Self {
        let failed = |what: &str, e: io::Error| (e.kind(), format!("{what}: {e}"));
        let mailboxes: io::Result<_> = (0..threads).map(|_| Mailbox::new().map(Arc::new)).collect();
        let (mailboxes, mut error) = match mailboxes {
            Ok(m) => (m, None),
            Err(e) => (Box::default(), Some(failed("creating an eventfd", e))),
        };
        let peers = Arc::new(Peers {
            mailboxes,
            next: AtomicUsize::new(0),
            recv_bufs: AtomicU16::new(RECV_BUFS),
            #[cfg(test)]
            probe: Arc::default(),
        });
        let (tx, rx) = mpsc::channel();
        for i in 0..peers.mailboxes.len() {
            let (peers, tx) = (peers.clone(), tx.clone());
            let started = std::thread::Builder::new()
                .name(format!("oxicache-io-{i}"))
                .spawn(move || {
                    #[cfg(test)]
                    PROBE.set(Some(peers.probe.clone()));
                    match Worker::patiently(i, &peers, recv_buf) {
                        Ok(mut w) => {
                            let _ = tx.send(Ok(()));
                            drop(tx);
                            w.run();
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e));
                        }
                    }
                });
            if let Err(e) = started {
                error = Some(failed("starting a thread", e));
                break;
            }
        }
        drop(tx);
        // Newer kernels count the rings of a process without CAP_IPC_LOCK as
        // locked memory, and over the limit on that say there is none left.
        let error = error.or_else(|| {
            let e = rx.iter().find_map(Result::err)?;
            let what = match e.kind() {
                io::ErrorKind::OutOfMemory => {
                    "setting up io_uring, for which the limit on locked memory may be too low"
                }
                _ => "setting up io_uring",
            };
            Some(failed(what, e))
        });
        Self(Arc::new(Pool { peers, error }))
    }

    /// No threads, for connections that no socket feeds.
    /// Not `with(0, ..)`: that links the workers' loop into `bench/frames`,
    /// and compiled next to it a receive there takes 22 instructions more.
    #[cfg(feature = "bench")]
    pub fn none() -> Self {
        Self(Arc::new(Pool {
            peers: Arc::new(Peers {
                mailboxes: Box::default(),
                next: AtomicUsize::new(0),
                recv_bufs: AtomicU16::new(RECV_BUFS),
                #[cfg(test)]
                probe: Arc::default(),
            }),
            error: None,
        }))
    }

    /// How these workers have served, for the tests.
    #[cfg(test)]
    pub(crate) fn probe(&self) -> &Probe {
        &self.0.peers.probe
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

    /// Have the workers' buffers be in proportion to a cache of `capacity`
    /// bytes, which they are about to serve.
    pub fn size_for(&self, capacity: usize) {
        let each = capacity / RECV_SHARE / self.len().max(1) / whole_pages(RECV_BUF);
        let each = u16::try_from(each).unwrap_or(RECV_BUFS);
        let bufs = &self.0.peers.recv_bufs;
        bufs.store(each.clamp(RECV_QUEUED, RECV_BUFS), Ordering::Relaxed);
    }

    fn mailboxes(&self) -> &[Arc<Mailbox>] {
        &self.0.peers.mailboxes
    }

    /// The worker that accepts `front`'s connections.
    fn listening(&self, front: FrontId) -> &Mailbox {
        &self.mailboxes()[front as usize % self.len()]
    }

    /// Accept `acceptor`'s connections on one of the workers, which deals
    /// them out to all of them in turn.
    pub fn listen(&self, acceptor: Acceptor) {
        self.listening(acceptor.front()).send(Cmd::Listen(acceptor));
    }

    /// Stop accepting `front`'s connections; returns once none will be
    /// accepted any more and the listener is not in use.
    pub fn unlisten(&self, front: FrontId) {
        let (tx, rx) = mpsc::channel();
        self.listening(front).send(Cmd::Unlisten(front, tx));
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
/// A quiet send that did not send everything (see [`quiet`]).
const SHORT: u64 = 8;

fn user_data(kind: u64, idx: u32, generation: u32) -> u64 {
    kind | u64::from(idx) << 8 | u64::from(generation & 0xff_ffff) << 40
}

/// The kind of request `cqe` is for (see [`user_data`]).
fn kind_of(cqe: &cqueue::Entry) -> u64 {
    cqe.user_data() & 0xff
}

/// The slot `cqe` is for (see [`user_data`]).
fn slot_of(cqe: &cqueue::Entry) -> u32 {
    (cqe.user_data() >> 8) as u32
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

/// A vectored send's header and slices, read by the kernel while the send
/// is in flight. A connection holds one only from such a send until its
/// answers are out: most are never sent an answer of several pieces.
struct Gather {
    msg: libc::msghdr,
    iov: [libc::iovec; MAX_IOV],
}

impl Gather {
    fn new() -> Box<Self> {
        // SAFETY: all-zero bytes are a valid empty `msghdr`, and valid
        // `iovec`s of no bytes.
        Box::new(unsafe { std::mem::zeroed() })
    }

    /// Point the header at `slices`, as many as fit; returns their length
    /// together.
    fn fill<'a>(&mut self, slices: impl Iterator<Item = &'a [u8]>) -> usize {
        let (mut n, mut len) = (0, 0);
        for (v, s) in self.iov.iter_mut().zip(slices) {
            *v = libc::iovec {
                iov_base: s.as_ptr().cast_mut().cast(),
                iov_len: s.len(),
            };
            n += 1;
            len += s.len();
        }
        self.msg.msg_iov = self.iov.as_mut_ptr();
        self.msg.msg_iovlen = n;
        len
    }
}

struct Conn {
    fd: OwnedFd,
    front: FrontId,
    /// Its slot in the worker's [`Slab`], and the slot's generation.
    idx: u32,
    generation: u32,
    tls: Option<Box<Tls>>,
    io: Io,
    sending: bool,
    /// The length of the send in flight if it is a [`quiet`] one, else
    /// zero: it is done once it is submitted, unless a completion says
    /// otherwise.
    quiet: usize,
    /// There is something to do once that send is done, whether the peer
    /// sends more or not.
    waits: bool,
    /// The vectored send in flight, if it is one, from the worker's pool.
    gather: Option<Box<Gather>>,
    recv: Recv,
    /// Receives left to make straight into `io.acc` before going back to
    /// the ring (see [`DIRECT_STICKY`]).
    sticky: u8,
    /// The poll for the peer's hanging up (see [`Worker::on_watch`]) is in
    /// flight.
    watch: bool,
    /// That poll saw it, a reset or a FIN: a multishot receive must not be left
    /// waiting.
    hup: bool,
    /// Requests in flight whose last completion has not been reaped; the
    /// connection is freed only when this is zero.
    ops: u32,
    state: State,
    /// The peer shut its write side (or the connection failed).
    eof: bool,
    deadline: Option<Instant>,
    /// The earliest timer heap entry for this connection, if any.
    timer: Option<Instant>,
    /// Received input; driven once the batch of completions is handled.
    dirty: bool,
    /// Since when its receives have found no buffer.
    dry: Option<Instant>,
    /// Its ClientHello waits in [`Worker::hellos`].
    hello: bool,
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

    /// Take the connection out of slot `idx` if it is still the one of this
    /// `generation`.
    fn take_live(&mut self, idx: u32, generation: u32) -> Option<Box<Conn>> {
        match self.slots.get_mut(idx as usize)? {
            (g, c) if *g == generation => c.take(),
            _ => None,
        }
    }

    fn put(&mut self, c: Box<Conn>) {
        let idx = c.idx as usize;
        self.slots[idx].1 = Some(c);
    }

    fn remove(&mut self, idx: u32) {
        self.live -= 1;
        self.free.push(idx);
    }

    /// Fetch the connections `cqes` are for, and their sessions, all at
    /// once: with many of them, each was last used many answers ago, and
    /// the kernel has gone through a good part of the cache since.
    fn prefetch(&self, cqes: &[cqueue::Entry]) {
        let conns = || {
            cqes.iter()
                .filter(|c| kind_of(c) == RECV)
                .filter_map(|c| self.peek(slot_of(c)))
        };
        for c in conns() {
            prefetch(c);
        }
        for c in conns() {
            prefetch(&*c.io.session);
        }
    }

    /// The connection in slot `idx`, if it is not taken out.
    fn peek(&self, idx: u32) -> Option<&Conn> {
        self.slots.get(idx as usize)?.1.as_deref()
    }

    fn get_mut(&mut self, idx: u32, generation: u32) -> Option<&mut Conn> {
        match self.slots.get_mut(idx as usize)? {
            (g, Some(c)) if *g == generation => Some(c),
            _ => None,
        }
    }
}

/// Fetch the cache lines of `p`.
#[inline]
fn prefetch<T: ?Sized>(p: &T) {
    #[cfg(target_arch = "x86_64")]
    for at in (0..size_of_val(p).next_multiple_of(64)).step_by(64) {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        let p = std::ptr::from_ref(p).cast::<i8>().wrapping_add(at);
        // SAFETY: a hint: it never faults, and reads nothing into the
        // program.
        unsafe { _mm_prefetch::<_MM_HINT_T0>(p) };
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = p;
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
    /// Connections with a [`quiet`] send in flight, each once.
    sent: Vec<(u32, u32)>,
    /// One of them [waits](Conn::waits) for its send: look again as soon
    /// as it is submitted.
    hurry: bool,
    /// TLS connections whose ClientHello is received and waits to be
    /// answered, for [`HELLO_TIME`] each time round and after everything else:
    /// clients that all come back at once would otherwise have the others wait
    /// until all of them are answered.
    hellos: VecDeque<(u32, u32)>,
    /// Ciphertext buffers no send is using (see [`TLS_BUF`]), and their
    /// total capacity.
    tls_pool: Vec<Vec<u8>>,
    tls_pooled: usize,
    /// Answer buffers no connection is using (see [`OUT_POOL`]), and their
    /// total capacity.
    out_pool: Vec<BytesMut>,
    out_pooled: usize,
    /// [`Gather`]s no send is using. Boxed, as a connection holds one: the
    /// kernel reads it where it is.
    #[allow(clippy::vec_box)]
    gather_pool: Vec<Box<Gather>>,
    /// A receive found the ring empty in this batch of completions.
    starved: bool,
    /// Until then a receive is armed for one buffer, not for as many as the
    /// peer fills (see [`SHARE_FOR`]).
    share_until: Instant,
    /// When the buffer ring is next trimmed; `None` while there is
    /// nothing to trim.
    trim_at: Option<Instant>,
    /// When the process's memory is next looked at (see [`MEASURE_EVERY`]).
    measure_at: Instant,
}

/// If the process has come to more memory than it may hold, make room before
/// anything else is served: whoever takes memory waits for it to be freed. In
/// the middle of a batch too, as one can bring megabytes, which is why the pin
/// is let go of meanwhile: under it nothing of what the batch replaced could be
/// freed.
#[inline]
fn make_room(guard: &mut Guard) {
    if oxicache_core::pressed() {
        guard.unpinned(oxicache_core::make_room);
    }
}

/// Warn that a connection is closed for want of memory for its input.
#[cold]
pub(crate) fn warn_refused(e: &io::Error) {
    static WARNED: Mutex<Option<Instant>> = Mutex::new(None);
    let now = Instant::now();
    let mut warned = WARNED.lock();
    if warned.is_none_or(|t| now >= t + REFUSED_WARN_EVERY) {
        *warned = Some(now);
        drop(warned);
        warn!(error = %e, "no memory for a large request, closing its connection");
    }
}

impl Worker {
    /// [`new`](Self::new), and again for a while if it finds no memory: the kernel
    /// counts the rings of a server that ended towards the limit on locked memory
    /// for some 10 to 50 ms more, and one that is started at once may find no room
    /// beside them.
    fn patiently(index: usize, peers: &Arc<Peers>, recv_buf: usize) -> io::Result<Self> {
        let end = Instant::now() + RING_PATIENCE;
        loop {
            match Self::new(index, peers.clone(), recv_buf) {
                Err(e) if e.kind() == io::ErrorKind::OutOfMemory && Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                made => return made,
            }
        }
    }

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
            sent: Vec::new(),
            hurry: false,
            hellos: VecDeque::new(),
            tls_pool: Vec::new(),
            tls_pooled: 0,
            out_pool: Vec::new(),
            out_pooled: 0,
            gather_pool: Vec::new(),
            starved: false,
            share_until: Instant::now(),
            trim_at: None,
            measure_at: Instant::now(),
        })
    }

    fn run(&mut self) {
        self.arm_wake();
        let mut cqes = Vec::with_capacity(256);
        while !(self.exiting && self.inflight == 0) {
            let wait = self.wait();
            self.bufs.refill();
            let want = u32::from(!std::mem::take(&mut self.hurry));
            if let Err(e) = self.ring.submit_and_wait(want, wait) {
                panic!("io_uring_enter: {e}");
            }
            let sent_at = std::mem::replace(&mut self.now, Instant::now());
            self.ring.completions(&mut cqes);
            if self.now >= self.measure_at {
                self.measure_at = self.now + MEASURE_EVERY;
                oxicache_core::measure();
            }
            let mut guard = epoch::pin();
            // First: `warm`, and the receives, find their connections with
            // nothing in flight.
            self.sends_done(&cqes, sent_at, &guard);
            if cqes.len() > 1 {
                self.conns.prefetch(&cqes);
                self.warm(&cqes, &guard);
            }
            for c in cqes.drain(..) {
                self.complete(c, &guard);
                make_room(&mut guard);
            }
            // More buffers queued only if the receives that found none were
            // competing with many others for them: one connection sending a
            // lot would take any number, and make them all resident.
            if std::mem::take(&mut self.starved)
                && self.dirty.len() * 2 >= usize::from(self.bufs.target())
            {
                self.bufs
                    .starved(self.peers.recv_bufs.load(Ordering::Relaxed));
            }
            self.drive_dirty(&mut guard);
            self.answer_hellos(&guard);
            drop(guard);
            self.expire();
            self.trim();
            self.retry_accepts();
        }
        if let Err(e) = self.bufs.unregister(&self.ring) {
            debug!(error = %e, "unregistering the buffer ring");
        }
    }

    /// How long to wait for completions at most; `None` for as long as it
    /// takes.
    fn wait(&self) -> Option<Duration> {
        if !self.hellos.is_empty() {
            return Some(Duration::ZERO);
        }
        self.timers
            .peek()
            .map(|Reverse((t, ..))| *t)
            .into_iter()
            .chain(self.trim_at)
            .chain(self.next_retry())
            .min()
            .map(|t| t.saturating_duration_since(self.now))
    }

    /// Warm the cache lookups of the requests this batch's receives
    /// carry, across connections, before any is served: with many
    /// connections of one request each, every connection's input holds one
    /// lookup, and serving them in turn would wait out each one's misses
    /// alone (see [`Session::warm`]). Only input the session will be handed
    /// straight from the buffer is looked at.
    fn warm(&self, cqes: &[cqueue::Entry], guard: &Guard) {
        let mut warm = Warm::new(guard);
        for c in cqes {
            let n = c.result();
            if kind_of(c) != RECV || n <= 0 {
                continue;
            }
            let Some(bid) = cqueue::buffer_select(c.flags()) else {
                continue;
            };
            let Some(conn) = self.conns.peek(slot_of(c)) else {
                continue;
            };
            if conn.state != State::Open || conn.tls.is_some() || !conn.io.serves_in_place() {
                continue;
            }
            // SAFETY: the kernel wrote `n` bytes to buffer `bid`, which
            // stays ours until `on_recv` recycles it, after this pass; the
            // slices `warm` keeps are dropped at its end.
            let data = unsafe { &*self.bufs.peek(bid, n as usize) };
            conn.io.session.warm(data, &mut warm);
        }
        warm.flush();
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
        let (kind, idx) = (kind_of(&c), slot_of(&c));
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
            // There was nothing left to cancel. The connection may be gone.
            CANCEL => return,
            _ => {}
        }
        let mut conn = self.conns.take(idx);
        debug_assert_eq!(conn.generation & 0xff_ffff, (c.user_data() >> 40) as u32);
        match kind {
            RECV => self.on_recv(&mut conn, &c, guard),
            DIRECT => self.on_direct(&mut conn, c.result(), guard),
            SEND => self.on_send(&mut conn, c.result(), guard),
            SHORT => self.on_short(&mut conn, c.result(), guard),
            _ => {
                debug_assert_eq!(kind, WATCH);
                self.on_watch(&mut conn, c.result());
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
            // What it held is free in the allocator now: have the next trim
            // give that back, even if no more input comes.
            self.trim_at.get_or_insert(self.now + TRIM_EVERY);
        } else {
            self.conns.put(c);
        }
    }

    fn on_wake(&mut self, guard: &Guard) {
        let cmds = std::mem::take(&mut *self.mailbox.queue.lock());
        for cmd in cmds {
            match cmd {
                Cmd::Conn(new) => self.adopt(new, guard),
                Cmd::Listen(acceptor) => self.listen(acceptor),
                Cmd::Unlisten(front, done) => self.stop_listening(front, done),
                Cmd::Admitted(front, permit) => self.admitted(front, permit, guard),
                Cmd::Resume(front) => self.resume_listening(front),
                Cmd::Stop(front) => self.each(Some(front), |w, c| {
                    c.io.session.stop();
                    w.drive(c, guard);
                }),
                Cmd::Abort(front) => self.each(Some(front), Self::close),
                Cmd::Exit => {
                    self.exiting = true;
                    self.stop_all_listening();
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
        let tls = match new.tls.map(Tls::new).transpose() {
            Ok(tls) => tls,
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
            io: Io::new(new.session),
            sending: false,
            quiet: 0,
            waits: false,
            gather: None,
            recv: Recv::Off,
            sticky: 0,
            watch: false,
            hup: false,
            ops: 0,
            state: State::Open,
            eof: false,
            deadline: None,
            timer: None,
            dirty: false,
            dry: None,
            hello: false,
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
                c.dry = None;
                let bid = cqueue::buffer_select(cqe.flags())
                    .expect("a receive with data names its buffer");
                // SAFETY: the kernel wrote `n` bytes to buffer `bid` and
                // hands it to us until it is recycled below; nothing here
                // keeps the slice past that.
                let data = unsafe { &mut *self.bufs.take(bid, n as usize) };
                if !self.hold_hello(c, data) {
                    self.input(c, data, guard);
                }
                self.bufs.recycle(bid);
            }
            0 => c.eof = true,
            e if e == -libc::ENOBUFS => {
                self.starved = true;
                // Others took every buffer, this one got none: its receive
                // goes back ahead of theirs, which are armed again after the
                // batch. Behind a connection that never runs out of input,
                // and takes all there are each time, it would never get one.
                if !c.dirty {
                    if self.now - *c.dry.get_or_insert(self.now) >= DRY_MAX {
                        self.share_until = self.now + SHARE_FOR;
                    }
                    self.bufs.refill();
                    return self.drive(c, guard);
                }
            }
            e if e == -libc::ECANCELED => {}
            e => {
                debug!(error = %io::Error::from_raw_os_error(-e), "receive failed");
                return self.close(c);
            }
        }
        if c.state == State::Dead && c.recv != Recv::Off {
            // The cancel came while the receive was between two waits, when
            // the kernel does not find it.
            self.cancel(c, RECV);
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

    /// Receive up to `room` bytes straight into `value`, or into `acc`. A
    /// request's length is a claim, not bytes on the wire, so `acc` grows
    /// with what arrives: doubling, and once half the request is in, by all
    /// of the rest in one step, so the tail is not copied again. If the
    /// kernel refuses the memory for that, `c` is closed: nothing is being
    /// sent or received, and no answer is left to send.
    fn recv_direct(&mut self, c: &mut Conn, room: usize) {
        let (ptr, room) = match &mut c.io.value {
            Some(v) => v.spare(),
            None => {
                let acc = &mut c.io.acc;
                if let Err(e) = acc.reserve(room.min(acc.len().max(RECV_BUF))) {
                    warn_refused(&e);
                    return self.close(c);
                }
                (acc.spare_ptr(), acc.spare().min(room))
            }
        };
        let sqe = opcode::Recv::new(types::Fd(c.fd.as_raw_fd()), ptr, room as u32)
            .build()
            .user_data(user_data(DIRECT, c.idx, c.generation));
        // SAFETY: the kernel writes at most `room` bytes, into the rest of
        // the value or `acc`'s spare capacity, which stay where they are:
        // `filling` keeps everything off `value` and `acc` until the
        // completion is reaped, and the connection (with both) is freed
        // only once `ops` is zero. The fd is closed only then too.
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
                self.peers
                    .probe
                    .direct_received
                    .fetch_add(n as usize, Ordering::Relaxed);
                if c.state == State::Open {
                    c.io.serve_kept(guard);
                }
                // `drive` sets it again while a large request is coming.
                c.sticky = c.sticky.saturating_sub(1);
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

    /// The poll for the peer's hanging up completed. A multishot receive can
    /// miss that (Linux 6.18): the receive that empties the socket goes back to
    /// waiting for a wakeup, though the one of a reset, or on a Unix socket of a
    /// FIN, has already been spent on that data. Its error or end is never
    /// posted, and the connection would hold its slot until a deadline. So
    /// unless the end has come by when `c` is driven, its receive is started
    /// over (see [`arm_recv`](Self::arm_recv)): a new one reads what is left and
    /// then that.
    fn on_watch(&mut self, c: &mut Conn, res: i32) {
        c.watch = false;
        self.done(c);
        if res > 0 {
            c.hup = true;
            self.mark_dirty(c);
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
        self.cancel(c, kind);
        c.recv = Recv::Cancelling;
    }

    /// Cancel `c`'s request of this `kind`; its last completion says when it
    /// is over, and may be on its way already. By its user data, which the
    /// kernel finds it by: looking for every request of a socket goes
    /// through those of all the others, up to three times (Linux 6.18), and
    /// took 0.75 ms per connection closed with 6,000 open.
    fn cancel(&mut self, c: &Conn, kind: u64) {
        let sqe = opcode::AsyncCancel::new(user_data(kind, c.idx, c.generation))
            .build()
            .user_data(CANCEL);
        // SAFETY: names no buffer and no descriptor.
        unsafe { self.ring.push(&quiet(sqe)) };
    }

    fn drive_dirty(&mut self, guard: &mut Guard) {
        // Emptied and put back, to keep its allocation: this runs for every
        // batch of completions, and nothing below marks a connection dirty.
        let mut dirty = std::mem::take(&mut self.dirty);
        for (idx, generation) in dirty.drain(..) {
            let Some(mut c) = self.conns.take_live(idx, generation) else {
                continue;
            };
            c.dirty = false;
            self.drive(&mut c, guard);
            self.settle(c);
            make_room(guard);
        }
        debug_assert!(self.dirty.is_empty());
        self.dirty = dirty;
    }

    /// Put `c` in line to have its ClientHello, `data` or a part of it,
    /// answered (see [`Worker::hellos`]). `false` if it has none to answer, or
    /// one of a size that is refused.
    fn hold_hello(&mut self, c: &mut Conn, data: &[u8]) -> bool {
        let held = match &mut c.tls {
            Some(tls) if c.state == State::Open && tls.wants_hello() => tls.hold(data),
            _ => false,
        };
        if held && !std::mem::replace(&mut c.hello, true) {
            self.hellos.push_back((c.idx, c.generation));
        }
        held
    }

    /// Answer the ClientHellos first in line, of connections that are still
    /// open.
    fn answer_hellos(&mut self, guard: &Guard) {
        if self.hellos.is_empty() {
            return;
        }
        let end = Instant::now() + HELLO_TIME;
        while let Some((idx, generation)) = self.hellos.pop_front() {
            let Some(mut c) = self.conns.take_live(idx, generation) else {
                continue;
            };
            c.hello = false;
            if let Some(tls) = &mut c.tls {
                let mut hello = tls.take_held();
                self.input(&mut c, &mut hello, guard);
                self.drive(&mut c, guard);
            }
            self.settle(c);
            if Instant::now() >= end {
                return;
            }
        }
    }

    /// Hand received bytes to the connection.
    fn input(&mut self, c: &mut Conn, data: &mut [u8], guard: &Guard) {
        match c.state {
            State::Open => {}
            State::Linger { end } => {
                // Dropped; the wait for the next read starts again.
                c.deadline = Some((self.now + LINGER_READ).min(end));
                return;
            }
            State::Notify | State::Dead => return,
        }
        self.lend_out(c);
        let Some(tls) = &mut c.tls else {
            return c.io.feed(data, guard);
        };
        match tls.read(data, |plain| c.io.feed(plain, guard)) {
            // `close_notify`: nothing more will come.
            Ok(closed) => c.eof |= closed,
            Err(e) => {
                debug!(error = %e, "tls error");
                // The alert rustls queued goes out, then the connection
                // closes.
                c.io.closing = Some(false);
                c.eof = true;
            }
        }
    }

    /// The [`quiet`] sends made with the last submission are done, except
    /// those that `cqes` has a completion of, which follow as that is
    /// handled. They were made at `sent_at`, or just after.
    fn sends_done(&mut self, cqes: &[cqueue::Entry], sent_at: Instant, guard: &Guard) {
        if self.sent.is_empty() {
            return;
        }
        if !self.ring.sends_done() {
            self.hurry = true;
            return;
        }
        for cqe in cqes.iter().filter(|c| kind_of(c) == SHORT) {
            if let Some(c) = &mut self.conns.slots[slot_of(cqe) as usize].1 {
                c.quiet = 0;
            }
        }
        // What this sends in turn is queued behind them, for next time.
        let n = self.sent.len();
        for i in 0..n {
            let (idx, generation) = self.sent[i];
            if let Some(c) = self.conns.get_mut(idx, generation)
                && c.quiet > 0
            {
                let mut c = self.conns.take(idx);
                self.on_sent(&mut c, sent_at, guard);
                self.settle(c);
            }
        }
        self.sent.drain(..n);
    }

    /// The [`quiet`] send in flight sent everything.
    fn on_sent(&mut self, c: &mut Conn, sent_at: Instant, guard: &Guard) {
        let n = std::mem::take(&mut c.quiet);
        if c.waits || c.state != State::Open {
            return self.on_send(c, n as i32, guard);
        }
        // What `drive` would come to: nothing is left to send, nothing was
        // held back meanwhile, and the receive is armed.
        c.sending = false;
        self.done(c);
        match &mut c.tls {
            Some(tls) => self.give_back(tls.reclaim()),
            None => c.io.out.advance(n),
        }
        c.io.hold = false;
        self.reclaim_out(c);
        // From when it was sent, not from now, which may be when the wait
        // for the next request timed out.
        c.deadline = c.io.session.read_deadline(sent_at);
        self.arm_timer(c);
    }

    /// The [`quiet`] send in flight sent only `res` bytes, or failed.
    fn on_short(&mut self, c: &mut Conn, res: i32, guard: &Guard) {
        if c.quiet > 0 {
            // `sends_done` did not look at this batch, and must not take
            // what follows for this send.
            c.quiet = 0;
            self.sent.retain(|&(idx, _)| idx != c.idx);
        }
        // The rest goes out with a send that waits for room, by the deadline
        // `on_send` sets, or the one a `close_notify` has.
        self.on_send(c, if res == -libc::EAGAIN { 0 } else { res }, guard);
    }

    /// Bound the write of what is queued.
    fn flush_by(&self, c: &mut Conn) {
        let closing = c.io.closing.is_some();
        c.deadline = c.io.session.flush_deadline(self.now, closing);
    }

    /// Whether there is anything to do for `c` once its send is done other
    /// than to serve what the peer sends next.
    fn waits(c: &Conn) -> bool {
        // A part is encrypted, or as many pieces as a vectored send takes
        // are gathered: more is to be sent.
        let more = c.io.out.len() > if c.tls.is_some() { 0 } else { c.quiet };
        more || !c.io.idle()
            || c.io.closing.is_some()
            || c.eof
            || c.state != State::Open
            || c.recv != Recv::On
            || c.io.session.idle_close()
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
        // The peer reads: the wait for it to take the rest starts again.
        // (The fixed cap on a peer that has not authenticated stays.)
        if c.state == State::Open {
            self.flush_by(c);
        }
        if let Some(tls) = &mut c.tls {
            tls.advance(n);
            // The rest, or the next part of a large answer, in the same
            // buffer.
            if (!tls.rest().is_empty() || !c.io.out.is_empty()) && self.send(c) {
                return self.arm_timer(c);
            }
            if let Some(tls) = &mut c.tls {
                self.give_back(tls.reclaim());
            }
        } else {
            c.io.out.advance(n);
            if !c.io.out.is_empty() {
                self.send(c);
                return self.arm_timer(c);
            }
        }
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
        if !c.sending {
            self.reclaim_out(c);
        }
        if c.state == State::Dead {
            return;
        }
        self.arm_recv(c);
        if c.quiet > 0 {
            c.waits = Self::waits(c);
            self.hurry |= c.waits;
        }
        self.arm_timer(c);
    }

    /// Arm or cancel `c`'s receive, to match whether input is wanted and
    /// where it is to go. Not for one that is closed; closes one there is no
    /// memory to receive for.
    fn arm_recv(&mut self, c: &mut Conn) {
        let want_recv = !c.eof
            && match c.state {
                // Hold back a peer that sends faster than it reads.
                State::Open => !c.io.hold || c.io.acc.len() < MAX_HELD_INPUT,
                State::Notify | State::Linger { .. } => true,
                State::Dead => false,
            };
        // The rest of a large request, and after one whatever comes, goes
        // straight into `value` or `acc`; a multishot receive is stopped
        // first. Not while answers are being written: `acc` holds what they
        // answer until then, and is served as soon as they are out, which a
        // receive into it would hold up.
        let direct = match (&c.tls, c.state) {
            (None, State::Open) if want_recv && c.io.closing.is_none() => match c.io.large_rest() {
                Some(rest) => {
                    c.sticky = DIRECT_STICKY;
                    Some(rest)
                }
                None => (c.sticky > 0).then_some(RECV_BUF),
            },
            _ => None,
        };
        match (want_recv, c.recv) {
            (true, Recv::Off) if let Some(room) = direct => {
                if !c.io.hold {
                    self.recv_direct(c, room);
                }
            }
            (true, Recv::On) if direct.is_some() || c.hup => self.cancel_recv(c),
            (true, Recv::Off) => {
                let fd = types::Fd(c.fd.as_raw_fd());
                let sqe = if self.now < self.share_until {
                    opcode::Recv::new(fd, std::ptr::null_mut(), 0)
                        .buf_group(self.bufs.group())
                        .build()
                        .flags(squeue::Flags::BUFFER_SELECT)
                } else {
                    opcode::RecvMulti::new(fd, self.bufs.group()).build()
                }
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
    }

    fn drive_open(&mut self, c: &mut Conn, guard: &Guard) {
        debug_assert!(!(c.io.hold && c.io.filling));
        if c.io.hold {
            c.io.hold = false;
            self.lend_out(c);
            c.io.serve_kept(guard);
        }
        if self.send(c) {
            return self.flush_by(c);
        }
        if let Some(linger) = c.io.closing {
            return self.end(c, linger);
        }
        if c.eof && !c.hello {
            return self.end(c, c.io.session.lingers());
        }
        if c.io.idle() && c.io.session.idle_close() {
            return self.linger(c);
        }
        // Bounds the TLS handshake too: a session starts under its fixed cap.
        c.deadline = c.io.session.read_deadline(self.now);
    }

    /// Start writing what is queued, if anything; `true` if a send is now
    /// in flight.
    fn send(&mut self, c: &mut Conn) -> bool {
        debug_assert!(!c.sending);
        let fd = types::Fd(c.fd.as_raw_fd());
        // The rest of an answer that did not go out at once waits for room.
        let first = !c.io.hold;
        let flags = libc::MSG_NOSIGNAL | if first { QUIET } else { 0 };
        let len;
        let sqe = if let Some(tls) = &mut c.tls {
            if tls.rest().is_empty() {
                if tls.wants_buffer()
                    && let Some(buf) = self.tls_pool.pop()
                {
                    self.tls_pooled -= buf.capacity();
                    tls.lend(buf);
                }
                tls.encrypt(&mut c.io.out);
                if tls.rest().is_empty() {
                    self.give_back(tls.reclaim());
                    return false;
                }
            }
            let rest = tls.rest();
            len = rest.len();
            opcode::Send::new(fd, rest.as_ptr(), len as u32)
                .flags(flags)
                .build()
        } else {
            if c.io.out.is_empty() {
                return false;
            }
            let mut slices = c.io.out.slices();
            match (slices.next(), slices.next()) {
                (Some(one), None) => {
                    len = one.len();
                    opcode::Send::new(fd, one.as_ptr(), len as u32)
                        .flags(flags)
                        .build()
                }
                _ => {
                    let g = c
                        .gather
                        .get_or_insert_with(|| self.gather_pool.pop().unwrap_or_else(Gather::new));
                    len = g.fill(c.io.out.slices());
                    opcode::SendMsg::new(fd, &raw const g.msg)
                        .flags(flags as u32)
                        .build()
                }
            }
        };
        // SAFETY: the send reads `tls`'s ciphertext, or `out`'s pieces, maybe
        // through `gather`, all owned by the boxed connection, which is
        // neither freed nor written to (`sending` holds back everything that
        // would) until the send's completion is reaped.
        unsafe {
            if first {
                let sqe = quiet(sqe).user_data(user_data(SHORT, c.idx, c.generation));
                self.push(c, &sqe);
                self.sent.push((c.idx, c.generation));
                c.quiet = len;
            } else {
                self.push(c, &sqe.user_data(user_data(SEND, c.idx, c.generation)));
            }
        }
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

    /// Give `c` a pooled answer buffer, if it has none, before it is served.
    #[inline]
    fn lend_out(&mut self, c: &mut Conn) {
        if c.io.out.wants_chunk()
            && let Some(b) = self.out_pool.pop()
        {
            self.out_pooled -= b.capacity();
            c.io.out.adopt(b);
        }
    }

    /// Take back `c`'s answer buffer once nothing is queued in it, into the
    /// pool if it has room (and the buffer is no larger than a writer grows
    /// one), else freeing it; and what its last send was gathered with. Not
    /// while a send is in flight.
    #[inline]
    fn reclaim_out(&mut self, c: &mut Conn) {
        if let Some(g) = c.gather.take()
            && self.gather_pool.len() < GATHER_POOL
        {
            self.gather_pool.push(g);
        }
        if let Some(b) = c.io.out.release() {
            let cap = b.capacity();
            if cap <= BUF && self.out_pooled + cap <= OUT_POOL_BUSY {
                self.out_pooled += cap;
                self.out_pool.push(b);
            }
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
            tls.close_notify();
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
        self.cancel_recv(c);
        if c.watch {
            self.cancel(c, WATCH);
        }
        if c.quiet > 0 {
            // Over once it is submitted; nothing else may say so.
            self.hurry = true;
        } else if c.sending {
            self.cancel(c, SEND);
        }
        c.state = State::Dead;
        c.deadline = None;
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
    /// give back, and the allocator's free pages with it; also
    /// [`TRIM_EVERY`] after a connection closed.
    fn trim(&mut self) {
        match self.trim_at {
            Some(t) if t <= self.now => {
                self.bufs.trim();
                while self.out_pooled > OUT_POOL
                    && let Some(b) = self.out_pool.pop()
                {
                    self.out_pooled -= b.capacity();
                }
                let trimmed = oxicache_wire::io::trim_allocator();
                // Chunks this worker cached, or retired last, may be in a span
                // the slab is emptying, and an idle worker would keep them for
                // good. What a flush seals is freed two epochs on.
                for _ in 0..3 {
                    epoch::pin().flush();
                }
                oxicache_core::flush_thread_cache();
                self.trim_at = (self.bufs.busy() || !trimmed).then(|| self.now + TRIM_EVERY);
            }
            None if self.bufs.busy() => self.trim_at = Some(self.now + TRIM_EVERY),
            _ => {}
        }
        // What the last sends read is given back when the worker wakes:
        // have it do so, even if nothing more comes.
        if !self.sent.is_empty() {
            self.trim_at.get_or_insert(self.now + TRIM_EVERY);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A small cache's workers keep few buffers, and no cache's fewer than they
    /// start with or more than there are.
    #[test]
    fn buffers_are_in_proportion_to_the_cache() {
        let w = Workers::with(4, RECV_BUF);
        for (mib, each) in [
            (16, RECV_QUEUED),
            (128, 32),
            (256, 64),
            (16 << 10, RECV_BUFS),
        ] {
            // Larger pages than a buffer: as many as take that much memory.
            w.size_for((mib << 20) / RECV_BUF * whole_pages(RECV_BUF));
            assert_eq!(w.0.peers.recv_bufs.load(Ordering::Relaxed), each, "{mib}");
        }
    }
}
