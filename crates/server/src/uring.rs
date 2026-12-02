//! The TCP front end's I/O: one io_uring per worker thread, no async
//! runtime. Each worker owns its connections outright — a connection is a
//! plain state machine driven by its completions, with exactly one operation
//! in flight at a time (a `recv` into its [`FrameReader`], or a `sendmsg`
//! straight from its [`FrameWriter`]'s pieces), so request bodies stay
//! zero-copy slices of the read buffer and a large cached value is still
//! sent from the entry itself.
//!
//! A worker turns every completion its ring has gathered into the next
//! operations and hands them all to the kernel in the same `io_uring_enter`
//! that waits for more: one syscall per wake for every connection on the
//! thread, where an epoll loop pays a `recv` and a `writev` per connection
//! plus the `epoll_wait`. The rings are set up `SINGLE_ISSUER` +
//! `DEFER_TASKRUN`, so completions are only reaped when the worker asks.
//!
//! Every worker keeps an `accept` armed on the shared listener; an accepted
//! socket goes to the worker with the fewest connections, passed over
//! `MSG_RING` when that is another one. Connections are not pinned there:
//! every [`WINDOW`] each worker measures its own CPU use and, between two
//! operations of a connection, may pass the whole connection to another
//! worker the same way. Light load is gathered onto as few workers as can
//! carry it — a ring that wakes for one or two connections pays a sleep and
//! a wakeup per request, where one serving them all finds several ready per
//! wake, which is what an epoll runtime's shared driver gets for free — and
//! heavy load is spread back out (docs/performance.md, round 17).
//!
//! Timeouts are a periodic sweep: a connection past its deadline is
//! `shutdown(2)`, which completes its pending operation and so closes it
//! through the normal path.

use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_epoch as epoch;
use io_uring::{IoUring, opcode, squeue, types};
use oxicache_wire::io::{FrameReader, FrameWriter};
use tracing::{debug, info, warn};

use crate::tcp::{MAX_AUTH_FRAME, Shared, serve_buffered};

/// Submission queue depth per worker; the completion queue is larger, so a
/// burst of completions does not overflow it.
const SQ_ENTRIES: u32 = 1024;
const CQ_ENTRIES: u32 = 8192;
/// Most pieces one `sendmsg` carries (`IOV_MAX`).
const MAX_IOV: usize = 1024;
/// How long in-flight connections get to finish at shutdown.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Pause after a failed `accept`, and the poll interval of a worker whose
/// `accept` waits for a free connection slot.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
/// Ciphertext buffer per TLS connection: a few records per `recv`.
const TLS_IN: usize = 64 << 10;
/// Most plaintext encrypted per `send` under TLS, so a large reply is
/// streamed rather than encrypted into memory whole.
const TLS_OUT_CHUNK: usize = 256 << 10;

/// What a completion is for: the top 8 bits of its `user_data`; the low 32
/// are a connection's slot (or an fd, for handoffs).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
enum Kind {
    Accept = 1,
    Recv,
    Send,
    /// The stop eventfd's read.
    Wake,
    /// A socket another worker accepted, arriving over `MSG_RING`; its
    /// result is the fd.
    Handoff,
    /// Our `MSG_RING` that passed a socket to another worker; bits 32..48
    /// name that worker.
    HandedOff,
    /// Completions nobody waits for: `close`, `async_cancel`.
    Ignore,
    /// A connection another worker passed over, as a `Box<Conn>` pointer
    /// in the low 56 bits.
    Migrate,
    /// Our `MSG_RING` that passed a connection away; same pointer.
    Migrated,
}

impl Kind {
    fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            1 => Self::Accept,
            2 => Self::Recv,
            3 => Self::Send,
            4 => Self::Wake,
            5 => Self::Handoff,
            6 => Self::HandedOff,
            7 => Self::Ignore,
            8 => Self::Migrate,
            9 => Self::Migrated,
            _ => return None,
        })
    }
}

const PTR_MASK: u64 = (1 << 56) - 1;

#[inline]
fn ptr_token(kind: Kind, p: *mut Conn) -> u64 {
    debug_assert_eq!(p as u64 & !PTR_MASK, 0);
    (kind as u64) << 56 | p as u64
}

#[inline]
fn token(kind: Kind, aux: u16, low: u32) -> u64 {
    (kind as u64) << 56 | (aux as u64) << 32 | low as u64
}

#[inline]
fn untoken(t: u64) -> (u8, u16, u32) {
    ((t >> 56) as u8, (t >> 32) as u16, t as u32)
}

/// Shared by the workers of one [`Running`] server.
struct Pool {
    /// Every worker's ring fd, the target of `MSG_RING` handoffs. The rings
    /// themselves are owned by their workers, which all outlive any
    /// handoff (see the stop barrier).
    rings: Vec<RawFd>,
    /// Connections each worker serves, for picking where a new one goes.
    load: Vec<Padded>,
    /// Each worker's recent CPU use, in permille of one core.
    util: Vec<Padded>,
    /// One eventfd per worker, written to stop it.
    wakers: Vec<OwnedFd>,
    stop: AtomicBool,
    /// Whether a worker is spinning right now: at most one does at a time.
    spinning: AtomicBool,
    /// Stop without draining: open connections are cut at once.
    abort: AtomicBool,
    /// Every ring is enabled, so a handoff to any of them can land.
    started: Barrier,
    /// Every worker has stopped accepting and seen its handoffs land.
    stopped_accepting: Barrier,
}

#[repr(align(128))]
struct Padded(AtomicUsize);

/// A started TCP front end: its worker threads, and the listener they share.
/// Dropping it stops the server like [`abort`](Self::abort).
pub struct Running {
    pool: Arc<Pool>,
    threads: Vec<JoinHandle<()>>,
    shared: Arc<Shared>,
    addr: std::net::SocketAddr,
    _listener: std::net::TcpListener,
}

impl Running {
    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    /// Connections open under the limit, if there is one.
    pub fn open_connections(&self) -> Option<usize> {
        self.shared.open_connections()
    }

    /// Whether connections are served over TLS.
    pub fn is_tls(&self) -> bool {
        self.shared.tls_config.is_some()
    }

    /// Every counter, in the Prometheus text exposition format, for an
    /// embedder to publish however it likes; the server itself serves only
    /// the binary protocol.
    pub fn metrics(&self) -> String {
        self.shared
            .metrics
            .render(&self.shared.cache, self.shared.limit.as_deref())
    }

    /// Stop accepting, give open connections [`DRAIN_TIMEOUT`] to finish
    /// (they are closed after it), and wait for every worker to exit.
    pub fn stop(mut self) {
        self.stop_and_join();
    }

    /// Stop accepting and close every open connection now; returns once
    /// every worker has exited and the listener is closed.
    pub fn abort(mut self) {
        self.pool.abort.store(true, Ordering::Release);
        self.stop_and_join();
    }

    fn stop_and_join(&mut self) {
        if self.threads.is_empty() {
            return;
        }
        self.pool.stop.store(true, Ordering::Release);
        for w in &self.pool.wakers {
            let one = 1u64.to_ne_bytes();
            // SAFETY: an 8-byte write to an eventfd we own.
            unsafe { libc::write(w.as_raw_fd(), one.as_ptr().cast(), 8) };
        }
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.pool.abort.store(true, Ordering::Release);
        self.stop_and_join();
    }
}

/// Build one worker ring. `R_DISABLED` lets it be created here, where a
/// failure can still be returned, and enabled by the thread that will be
/// its single issuer. Kernels without `DEFER_TASKRUN` (< 6.1) get a plain
/// ring.
fn ring() -> io::Result<IoUring> {
    let tuned = IoUring::builder()
        .setup_taskrun_flag()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .setup_submit_all()
        .setup_cqsize(CQ_ENTRIES)
        .setup_r_disabled()
        .build(SQ_ENTRIES);
    match tuned {
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => IoUring::builder()
            .setup_cqsize(CQ_ENTRIES)
            .setup_r_disabled()
            .build(SQ_ENTRIES),
        other => other,
    }
}

/// Start `threads` workers serving `listener`.
pub(crate) fn start(
    listener: std::net::TcpListener,
    shared: Arc<Shared>,
    threads: NonZeroUsize,
) -> io::Result<Running> {
    let addr = listener.local_addr()?;
    let n = threads.get();
    let rings = (0..n).map(|_| ring()).collect::<io::Result<Vec<_>>>()?;
    let wakers = (0..n)
        .map(|_| {
            // SAFETY: eventfd returns a new fd or -1.
            let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: fd is a fresh descriptor owned by nobody else.
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        })
        .collect::<io::Result<Vec<_>>>()?;
    let pool = Arc::new(Pool {
        rings: rings.iter().map(|r| r.as_raw_fd()).collect(),
        load: (0..n).map(|_| Padded(AtomicUsize::new(0))).collect(),
        util: (0..n).map(|_| Padded(AtomicUsize::new(0))).collect(),
        wakers,
        stop: AtomicBool::new(false),
        spinning: AtomicBool::new(false),
        abort: AtomicBool::new(false),
        started: Barrier::new(n),
        stopped_accepting: Barrier::new(n),
    });
    info!(%addr, tls = shared.tls_config.is_some(), workers = n, "listening (tcp)");
    let mut handles = Vec::with_capacity(n);
    for (id, ring) in rings.into_iter().enumerate() {
        let worker = Worker::new(id, ring, pool.clone(), shared.clone(), listener.as_raw_fd());
        handles.push(
            std::thread::Builder::new()
                .name(format!("oxicache-io-{id}"))
                .spawn(move || worker.run())?,
        );
    }
    Ok(Running {
        pool,
        threads: handles,
        shared,
        addr,
        _listener: listener,
    })
}

struct Conn {
    fd: RawFd,
    reader: FrameReader,
    out: FrameWriter,
    /// The `sendmsg` in flight reads these; boxed with the connection, so
    /// their addresses hold while it is.
    iov: Vec<libc::iovec>,
    msg: libc::msghdr,
    authed: bool,
    /// Close once the queued replies are sent.
    closing: bool,
    /// `shutdown(2)` was called: close on the next completion, whatever it is.
    shut: bool,
    /// When the operation in flight times out.
    deadline: Option<Instant>,
    accepted: Instant,
    /// The worker this connection is being passed to, while it is.
    moving_to: usize,
    tls: Option<Box<TlsConn>>,
}

// SAFETY: the raw pointers in `iov`/`msg` point into this connection's own
// buffers and are only used by the worker thread that owns it.
unsafe impl Send for Conn {}

struct TlsConn {
    conn: rustls::ServerConnection,
    inbuf: Box<[u8]>,
    /// Records waiting to be sent, and how far the send has got.
    outbuf: Vec<u8>,
    out_off: usize,
}

struct Worker {
    id: usize,
    ring: IoUring,
    pool: Arc<Pool>,
    shared: Arc<Shared>,
    listener: RawFd,
    conns: Vec<Option<Box<Conn>>>,
    free: Vec<u32>,
    live: usize,
    /// An `accept` is in flight, holding a reserved connection slot.
    accepting: bool,
    /// The connection limit kept us from arming `accept`.
    accept_parked: bool,
    retry_accept_at: Option<Instant>,
    wake_buf: Box<[u8; 8]>,
    handoffs_inflight: usize,
    /// Set at stop: when open connections are cut.
    drain_deadline: Option<Instant>,
    drained: bool,
    /// Past the stop barrier: no handoff can arrive any more once the ring
    /// has been entered once more.
    quiescent: bool,
    tick: Duration,
    next_sweep: Instant,
    cqes: Vec<(u64, i32)>,
    /// Utilisation window: start, thread CPU time at its start, and the
    /// smoothed result (permille).
    win_start: Instant,
    win_cpu: Duration,
    util: usize,
    /// The current spin-before-sleep window (see [`Worker::spin`]).
    spin: Duration,
    /// Times this window the worker found nothing to do, and requests it
    /// served; their ratio decides `latency_bound` at the window's end.
    idle: u64,
    served: u64,
    latency_bound: bool,
    /// Connections still to pass to `migrate_to` as they go idle.
    migrate_left: usize,
    migrate_to: usize,
}

impl Worker {
    fn new(
        id: usize,
        ring: IoUring,
        pool: Arc<Pool>,
        shared: Arc<Shared>,
        listener: RawFd,
    ) -> Self {
        let auth = shared.auth_timeout;
        let shortest = shared.idle_timeout.map_or(auth, |i| i.min(auth));
        let tick = (shortest / 10).clamp(Duration::from_millis(10), Duration::from_secs(1));
        Self {
            id,
            ring,
            pool,
            shared,
            listener,
            conns: Vec::new(),
            free: Vec::new(),
            live: 0,
            accepting: false,
            accept_parked: false,
            retry_accept_at: None,
            wake_buf: Box::new([0; 8]),
            handoffs_inflight: 0,
            drain_deadline: None,
            drained: false,
            quiescent: false,
            tick,
            next_sweep: Instant::now() + tick,
            cqes: Vec::with_capacity(CQ_ENTRIES as usize),
            win_start: Instant::now(),
            win_cpu: Duration::ZERO,
            util: 0,
            spin: Duration::ZERO,
            idle: 0,
            served: 0,
            latency_bound: false,
            migrate_left: 0,
            migrate_to: 0,
        }
    }

    fn run(mut self) {
        let enabled = self.ring.submitter().register_enable_rings();
        // No worker accepts (and so hands a socket over) before every ring
        // can take one: a disabled ring refuses `MSG_RING` with EBADFD.
        self.pool.started.wait();
        if let Err(e) = enabled {
            // Fatal for this worker only; the others carry on, and handoffs
            // to it fail and are served by the sender.
            warn!(error = %e, worker = self.id, "enabling io_uring failed");
            return;
        }
        let wake = opcode::Read::new(
            types::Fd(self.pool.wakers[self.id].as_raw_fd()),
            self.wake_buf.as_mut_ptr(),
            8,
        )
        .build()
        .user_data(token(Kind::Wake, 0, 0));
        self.push(wake);
        let mut wake_pending = true;
        loop {
            let now = Instant::now();
            self.maybe_accept(now);
            if self.drain_deadline.is_some() && !self.quiescent && self.stopped_accepting() {
                // Every worker waits here until all have stopped accepting:
                // after it, no handoff is in flight towards anyone, and the
                // next enter below delivers any that already landed.
                self.pool.stopped_accepting.wait();
                self.quiescent = true;
            } else if self.quiescent && self.live == 0 {
                break;
            }
            let wait = self.wait_for(now);
            let found_work = wait == Some(Duration::ZERO) || self.spin();
            let before = Instant::now();
            let res = match wait {
                None => self.ring.submit_and_wait(1),
                Some(d) => {
                    let ts = types::Timespec::from(d);
                    let args = types::SubmitArgs::new().timespec(&ts);
                    self.ring.submitter().submit_with_args(1, &args)
                }
            };
            match res {
                Ok(_) => {}
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)
                    ) => {}
                Err(e) => {
                    warn!(error = %e, worker = self.id, "io_uring_enter failed");
                    break;
                }
            }
            if !found_work {
                self.slept(before.elapsed());
            }
            self.cqes.clear();
            self.cqes
                .extend(self.ring.completion().map(|c| (c.user_data(), c.result())));

            let now = Instant::now();
            let guard = epoch::pin();
            for i in 0..self.cqes.len() {
                let (t, res) = self.cqes[i];
                if untoken(t).0 == Kind::Wake as u8 {
                    wake_pending = false;
                }
                self.complete(t, res, now, &guard);
            }
            drop(guard);
            if now >= self.next_sweep {
                self.sweep(now);
            }
            if now >= self.win_start + WINDOW {
                self.rebalance(now);
            }
        }
        if wake_pending {
            // The eventfd read borrows `wake_buf`: cancel it and wait for it
            // to be gone before the buffer is.
            self.push(
                opcode::AsyncCancel::new(token(Kind::Wake, 0, 0))
                    .build()
                    .user_data(token(Kind::Ignore, 0, 0)),
            );
            while wake_pending {
                if self.ring.submit_and_wait(1).is_err() {
                    break;
                }
                for c in self.ring.completion() {
                    if untoken(c.user_data()).0 == Kind::Wake as u8 {
                        wake_pending = false;
                    }
                }
            }
        }
        // Let queued closes reach the kernel.
        let _ = self.ring.submit();
    }

    fn stopped_accepting(&self) -> bool {
        !self.accepting && self.handoffs_inflight == 0
    }

    /// How long the next enter may block: forever when there is nothing to
    /// time, else until the next sweep or accept retry.
    fn wait_for(&self, now: Instant) -> Option<Duration> {
        if self.quiescent && self.live == 0 {
            return Some(Duration::ZERO);
        }
        let mut at: Option<Instant> = None;
        let mut by = |t: Instant| at = Some(at.map_or(t, |a| a.min(t)));
        if self.live > 0 || self.drain_deadline.is_some() {
            by(self.next_sweep);
        }
        if self.accept_parked {
            by(now + ACCEPT_BACKOFF);
        }
        if let Some(t) = self.retry_accept_at {
            by(t);
        }
        at.map(|t| t.saturating_duration_since(now))
    }

    /// Queue `e`, making room by submitting what is queued if the
    /// submission queue is full.
    fn push(&mut self, e: squeue::Entry) {
        // SAFETY: every buffer an entry points at is owned by the worker or
        // a connection and outlives the operation (see `Conn`).
        while unsafe { self.ring.submission().push(&e) }.is_err() {
            if let Err(e) = self.ring.submit() {
                warn!(error = %e, "io_uring submit failed");
            }
        }
    }

    fn maybe_accept(&mut self, now: Instant) {
        if self.accepting || self.drain_deadline.is_some() {
            return;
        }
        if let Some(t) = self.retry_accept_at {
            if now < t {
                return;
            }
            self.retry_accept_at = None;
        }
        if let Some(l) = &self.shared.limit
            && !l.try_reserve()
        {
            self.accept_parked = true;
            return;
        }
        self.accept_parked = false;
        self.accepting = true;
        self.push(
            opcode::Accept::new(
                types::Fd(self.listener),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
            .flags(libc::SOCK_CLOEXEC)
            .build()
            .user_data(token(Kind::Accept, 0, 0)),
        );
    }

    fn complete(&mut self, t: u64, res: i32, now: Instant, guard: &epoch::Guard) {
        let (kind, aux, low) = untoken(t);
        match Kind::from_u8(kind) {
            Some(Kind::Recv) => self.on_recv(low, res, now, guard),
            Some(Kind::Send) => self.on_send(low, res, now),
            Some(Kind::Accept) => self.on_accept(res, now),
            Some(Kind::Handoff) => self.add_conn(res, now),
            Some(Kind::HandedOff) => {
                self.handoffs_inflight -= 1;
                if res < 0 {
                    // The target cannot take it: serve it here.
                    warn!(error = %io::Error::from_raw_os_error(-res), worker = aux, "handing a connection over failed");
                    self.pool.load[aux as usize]
                        .0
                        .fetch_sub(1, Ordering::Relaxed);
                    self.pool.load[self.id].0.fetch_add(1, Ordering::Relaxed);
                    self.add_conn(low as RawFd, now);
                }
            }
            Some(Kind::Migrate) => {
                // SAFETY: the sending worker gave up this box to us.
                let conn = unsafe { Box::from_raw((t & PTR_MASK) as *mut Conn) };
                let idx = self.insert(conn);
                self.arm_recv(idx, now);
            }
            Some(Kind::Migrated) => {
                self.handoffs_inflight -= 1;
                if res < 0 {
                    // SAFETY: the target never took it; it is still ours.
                    let conn = unsafe { Box::from_raw((t & PTR_MASK) as *mut Conn) };
                    self.pool.load[conn.moving_to]
                        .0
                        .fetch_sub(1, Ordering::Relaxed);
                    self.pool.load[self.id].0.fetch_add(1, Ordering::Relaxed);
                    let idx = self.insert(conn);
                    self.arm_recv(idx, now);
                }
            }
            Some(Kind::Wake) if self.pool.stop.load(Ordering::Acquire) => self.begin_stop(now),
            Some(Kind::Wake | Kind::Ignore) | None => {}
        }
    }

    fn on_accept(&mut self, res: i32, now: Instant) {
        self.accepting = false;
        if res < 0 {
            if let Some(l) = &self.shared.limit {
                l.unreserve();
            }
            if res != -libc::ECANCELED {
                warn!(error = %io::Error::from_raw_os_error(-res), "accept failed");
                self.retry_accept_at = Some(now + ACCEPT_BACKOFF);
            }
            return;
        }
        if let Some(l) = &self.shared.limit {
            l.opened();
        }
        // The least-loaded worker takes it, this one on a tie.
        let load = &self.pool.load;
        let target = (0..load.len())
            .min_by_key(|&i| (load[i].0.load(Ordering::Relaxed), i != self.id))
            .expect("at least one worker");
        load[target].0.fetch_add(1, Ordering::Relaxed);
        if target == self.id {
            self.add_conn(res, now);
            return;
        }
        self.handoffs_inflight += 1;
        self.push(
            opcode::MsgRingData::new(
                types::Fd(self.pool.rings[target]),
                res,
                token(Kind::Handoff, 0, 0),
                None,
            )
            .build()
            .user_data(token(Kind::HandedOff, target as u16, res as u32)),
        );
    }

    /// Start serving an accepted socket whose slot (limit and load) is
    /// already counted.
    fn add_conn(&mut self, fd: RawFd, now: Instant) {
        if fd < 0 {
            return;
        }
        let one: libc::c_int = 1;
        // SAFETY: a valid socket fd and a correctly sized option value.
        unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                (&raw const one).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
        let tls = match &self.shared.tls_config {
            None => None,
            Some(cfg) => match rustls::ServerConnection::new(cfg.clone()) {
                Ok(mut conn) => {
                    conn.set_buffer_limit(None);
                    Some(Box::new(TlsConn {
                        conn,
                        inbuf: vec![0; TLS_IN].into_boxed_slice(),
                        outbuf: Vec::new(),
                        out_off: 0,
                    }))
                }
                Err(e) => {
                    warn!(error = %e, "tls session setup failed");
                    self.pool.load[self.id].0.fetch_sub(1, Ordering::Relaxed);
                    self.drop_fd(fd);
                    return;
                }
            },
        };
        let conn = Box::new(Conn {
            fd,
            reader: FrameReader::new(MAX_AUTH_FRAME),
            out: FrameWriter::new(),
            iov: Vec::new(),
            // SAFETY: msghdr is plain data; all-zero is a valid empty header.
            msg: unsafe { std::mem::zeroed() },
            authed: false,
            closing: false,
            shut: false,
            deadline: None,
            accepted: now,
            moving_to: 0,
            tls,
        });
        let idx = self.insert(conn);
        debug!(fd, worker = self.id, "connection open");
        self.arm_recv(idx, now);
    }

    fn insert(&mut self, conn: Box<Conn>) -> u32 {
        self.live += 1;
        match self.free.pop() {
            Some(i) => {
                self.conns[i as usize] = Some(conn);
                i
            }
            None => {
                self.conns.push(Some(conn));
                (self.conns.len() - 1) as u32
            }
        }
    }

    /// Pass an idle connection (nothing in flight, nothing queued) to
    /// `migrate_to`; it resumes there with a `recv`.
    fn migrate_out(&mut self, idx: u32) {
        let mut conn = self.conns[idx as usize].take().expect("live slot");
        self.free.push(idx);
        self.live -= 1;
        self.migrate_left -= 1;
        let to = self.migrate_to;
        conn.moving_to = to;
        debug!(fd = conn.fd, from = self.id, to, "moving connection");
        self.pool.load[self.id].0.fetch_sub(1, Ordering::Relaxed);
        self.pool.load[to].0.fetch_add(1, Ordering::Relaxed);
        let p = Box::into_raw(conn);
        self.handoffs_inflight += 1;
        self.push(
            opcode::MsgRingData::new(
                types::Fd(self.pool.rings[to]),
                0,
                ptr_token(Kind::Migrate, p),
                None,
            )
            .build()
            .user_data(ptr_token(Kind::Migrated, p)),
        );
    }

    /// End a utilisation window: publish this worker's CPU use and decide
    /// whether to move connections. Light load is concentrated on as few
    /// workers as can carry it — a worker that wakes for one or two
    /// connections pays a sleep and a wakeup per request, where one worker
    /// serving them all finds several ready per wake — and heavy load is
    /// spread back out.
    /// Before blocking: if this worker is latency-bound and nobody else is
    /// spinning, watch for work for up to the current window rather than
    /// sleep. Returns whether work turned up (so the coming enter will not
    /// sleep). Watching costs no syscall: with `TASKRUN_FLAG` the kernel
    /// sets `IORING_SQ_TASKRUN` in the shared ring when a completion is
    /// waiting to be run.
    ///
    /// Sleeping is what a worker serving unpipelined requests does between
    /// every few of them, and the wakeup is expensive (a cross-CPU
    /// interrupt, and in a VM an exit to the hypervisor), which shows up as
    /// latency and so as throughput. Spinning trades CPU for it, so it is
    /// bounded three ways (docs/performance.md, round 18): only a
    /// latency-bound worker spins, only one worker at a time, and the
    /// window adapts like KVM's halt-polling.
    fn spin(&mut self) -> bool {
        if self.work_pending() {
            return true;
        }
        // Counted whether we then spin or sleep, so a spin that catches the
        // next request does not switch itself off.
        self.idle += 1;
        if !self.latency_bound || self.spin.is_zero() {
            return false;
        }
        if self
            .pool
            .spinning
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        // Push queued replies out first, so the peers can answer meanwhile.
        let _ = self.ring.submit();
        let until = Instant::now() + self.spin;
        let found = loop {
            if self.work_pending() {
                break true;
            }
            if Instant::now() >= until {
                break false;
            }
            for _ in 0..16 {
                std::hint::spin_loop();
            }
        };
        self.pool.spinning.store(false, Ordering::Release);
        found
    }

    fn work_pending(&mut self) -> bool {
        self.ring.submission().taskrun() || !self.ring.completion().is_empty()
    }

    /// After a sleep of `slept`: halt-polling's rule. A sleep the window
    /// would have covered doubles it (from [`SPIN_MIN`]), a longer one
    /// halves it (to zero below the minimum), so a worker that is idle for
    /// long stops spinning altogether.
    fn slept(&mut self, slept: Duration) {
        self.spin = next_spin(self.spin, slept, self.shared.spin);
    }

    fn rebalance(&mut self, now: Instant) {
        // Latency-bound: idle at least once per `LATENCY_BOUND_PER` requests.
        // Pipelined or batched load is idle far less often than that.
        self.latency_bound = self.served > 0 && self.idle * LATENCY_BOUND_PER >= self.served;
        self.idle = 0;
        self.served = 0;
        let cpu = thread_cpu_time();
        let wall = now - self.win_start;
        let inst = ((cpu.saturating_sub(self.win_cpu)).as_nanos() * 1000 / wall.as_nanos().max(1))
            as usize;
        self.util = (self.util + inst.min(1000)) / 2;
        self.win_start = now;
        self.win_cpu = cpu;
        self.pool.util[self.id].0.store(
            if self.live == 0 { 0 } else { self.util },
            Ordering::Relaxed,
        );
        self.migrate_left = 0;
        if self.live == 0 || self.drain_deadline.is_some() {
            return;
        }
        let util = |j: usize| self.pool.util[j].0.load(Ordering::Relaxed);
        let n = self.pool.util.len();
        let me = self.util;
        if me < LOW_UTIL {
            // Into the busiest worker that still has room for this load;
            // between equals, towards the lower index, so two light
            // workers do not swap connections.
            let into = (0..n)
                .filter(|&j| j != self.id && self.pool.load[j].0.load(Ordering::Relaxed) > 0)
                .filter(|&j| {
                    util(j) + me < MERGED_UTIL && (util(j) > me || (util(j) == me && j < self.id))
                })
                .max_by_key(|&j| (util(j), std::cmp::Reverse(j)));
            if let Some(j) = into {
                self.migrate_to = j;
                self.migrate_left = self.live.div_ceil(2);
            }
        } else if me > HIGH_UTIL && self.live > 1 {
            let into = (0..n)
                .filter(|&j| j != self.id)
                .min_by_key(|&j| util(j))
                .filter(|&j| util(j) + SPREAD_GAP < me);
            if let Some(j) = into {
                self.migrate_to = j;
                self.migrate_left = (self.live / 4).max(1);
            }
        }
    }

    /// Close an fd that never became a connection, freeing its limit slot.
    fn drop_fd(&mut self, fd: RawFd) {
        if let Some(l) = &self.shared.limit {
            l.closed();
        }
        self.push(
            opcode::Close::new(types::Fd(fd))
                .build()
                .user_data(token(Kind::Ignore, 0, 0)),
        );
    }

    fn conn(&mut self, idx: u32) -> &mut Conn {
        self.conns[idx as usize].as_deref_mut().expect("live slot")
    }

    /// The deadline for the next wait: fixed until AUTH, then the idle
    /// clock restarted at every wait, so a peer only has to move something
    /// within each window, not finish a request. Sends are under the same
    /// clock: a peer that stops reading must not hold its slot forever.
    fn deadline(&self, c: &Conn, now: Instant) -> Option<Instant> {
        if c.authed {
            self.shared.idle_timeout.map(|d| now + d)
        } else {
            Some(c.accepted + self.shared.auth_timeout)
        }
    }

    fn arm_recv(&mut self, idx: u32, now: Instant) {
        let deadline = self.deadline(self.conns[idx as usize].as_deref().expect("live"), now);
        let c = self.conn(idx);
        c.deadline = deadline;
        let (ptr, len) = match &mut c.tls {
            None => {
                let b = c.reader.read_buf();
                (b.as_mut_ptr().cast::<u8>(), b.len())
            }
            Some(t) => (t.inbuf.as_mut_ptr(), t.inbuf.len()),
        };
        let e = opcode::Recv::new(types::Fd(c.fd), ptr, len.min(u32::MAX as usize) as u32)
            .build()
            .user_data(token(Kind::Recv, 0, idx));
        self.push(e);
    }

    fn arm_send(&mut self, idx: u32, now: Instant) {
        let deadline = self.deadline(self.conns[idx as usize].as_deref().expect("live"), now);
        let c = self.conn(idx);
        c.deadline = deadline;
        let e = match &c.tls {
            None => {
                c.iov.clear();
                c.iov
                    .extend(c.out.unsent().take(MAX_IOV).map(|p| libc::iovec {
                        iov_base: p.as_ptr() as *mut _,
                        iov_len: p.len(),
                    }));
                c.msg.msg_iov = c.iov.as_mut_ptr();
                c.msg.msg_iovlen = c.iov.len() as _;
                opcode::SendMsg::new(types::Fd(c.fd), &raw const c.msg)
                    .flags((libc::MSG_NOSIGNAL | libc::MSG_WAITALL) as u32)
                    .build()
            }
            Some(t) => {
                let rest = &t.outbuf[t.out_off..];
                opcode::Send::new(types::Fd(c.fd), rest.as_ptr(), rest.len() as u32)
                    .flags(libc::MSG_NOSIGNAL | libc::MSG_WAITALL)
                    .build()
            }
        };
        self.push(e.user_data(token(Kind::Send, 0, idx)));
    }

    fn on_recv(&mut self, idx: u32, res: i32, now: Instant, guard: &epoch::Guard) {
        let c = self.conns[idx as usize].as_deref_mut().expect("live slot");
        let shared = &*self.shared;
        if c.shut || res <= 0 {
            if res < 0 {
                debug!(fd = c.fd, error = %io::Error::from_raw_os_error(-res), "connection closed");
            }
            return self.close(idx);
        }
        let n = res as usize;
        match &mut c.tls {
            // SAFETY: the kernel wrote `n` bytes into `read_buf`.
            None => unsafe { c.reader.filled(n) },
            Some(t) => match tls_feed(t, &mut c.reader, n) {
                Ok(false) => {}
                // close_notify: serve what came before it, then close.
                Ok(true) => c.closing = true,
                Err(e) => {
                    debug!(fd = c.fd, error = %e, "tls error");
                    // Whatever alert rustls queued goes out before the close.
                    c.closing = true;
                    c.reader = FrameReader::new(0);
                }
            },
        }
        let mut served = 0;
        if c.tls.as_ref().is_none_or(|t| !t.conn.is_handshaking()) {
            c.closing = serve_buffered(
                &mut c.reader,
                &mut c.out,
                &mut c.authed,
                shared,
                guard,
                &mut served,
            ) || c.closing;
        }
        c.out.seal();
        self.served += served;
        self.next(idx, now);
    }

    fn on_send(&mut self, idx: u32, res: i32, now: Instant) {
        let c = self.conn(idx);
        if c.shut || res < 0 {
            if res < 0 {
                debug!(fd = c.fd, error = %io::Error::from_raw_os_error(-res), "connection closed");
            }
            return self.close(idx);
        }
        match &mut c.tls {
            None => c.out.advance(res as usize),
            Some(t) => t.out_off += res as usize,
        }
        self.next(idx, now);
    }

    /// After a completion: send what is queued, else close if asked to,
    /// else read.
    fn next(&mut self, idx: u32, now: Instant) {
        let c = self.conn(idx);
        let pending = match &mut c.tls {
            None => !c.out.is_empty(),
            Some(t) => tls_output(t, &mut c.out),
        };
        if pending {
            self.arm_send(idx, now);
        } else if c.closing {
            self.close(idx);
        } else if self.migrate_left > 0 {
            self.migrate_out(idx);
        } else {
            self.arm_recv(idx, now);
        }
    }

    fn close(&mut self, idx: u32) {
        let c = self.conns[idx as usize].take().expect("live slot");
        self.free.push(idx);
        self.live -= 1;
        self.pool.load[self.id].0.fetch_sub(1, Ordering::Relaxed);
        debug!(fd = c.fd, worker = self.id, "connection closed");
        self.drop_fd(c.fd);
    }

    /// Cut every connection past its deadline (all of them, once the drain
    /// deadline has passed): `shutdown(2)` completes the operation in
    /// flight, and that completion closes it.
    fn sweep(&mut self, now: Instant) {
        self.next_sweep = now + self.tick;
        let drain_over = self.drain_deadline.is_some_and(|d| now >= d);
        if drain_over && !self.drained {
            self.drained = true;
            if self.live > 0 && !self.pool.abort.load(Ordering::Relaxed) {
                info!(
                    open = self.live,
                    worker = self.id,
                    "drain timeout, closing connections"
                );
            }
        }
        for c in self.conns.iter_mut().flatten() {
            if !c.shut && (drain_over || c.deadline.is_some_and(|d| now >= d)) {
                c.shut = true;
                debug!(fd = c.fd, authed = c.authed, "deadline passed, closing");
                // SAFETY: shutting down a socket we own.
                unsafe { libc::shutdown(c.fd, libc::SHUT_RDWR) };
            }
        }
    }

    fn begin_stop(&mut self, now: Instant) {
        if self.drain_deadline.is_some() {
            return;
        }
        let abort = self.pool.abort.load(Ordering::Acquire);
        self.drain_deadline = Some(if abort { now } else { now + DRAIN_TIMEOUT });
        if self.live > 0 {
            info!(open = self.live, worker = self.id, "draining connections");
        }
        if self.accepting {
            self.push(
                opcode::AsyncCancel::new(token(Kind::Accept, 0, 0))
                    .build()
                    .user_data(token(Kind::Ignore, 0, 0)),
            );
        }
        self.accept_parked = false;
        self.retry_accept_at = None;
        self.migrate_left = 0;
        if abort {
            self.sweep(now);
        }
    }
}

/// Smallest non-zero spin window.
const SPIN_MIN: Duration = Duration::from_micros(5);
/// A worker idle at least once per this many requests is latency-bound.
const LATENCY_BOUND_PER: u64 = 10;

/// How often a worker measures its CPU use and reconsiders where its
/// connections should live.
const WINDOW: Duration = Duration::from_millis(25);
/// Below this (permille of a core) a worker hands its connections to a
/// busier one...
const LOW_UTIL: usize = 400;
/// ...as long as the two together stay under this.
const MERGED_UTIL: usize = 750;
/// Above this a worker gives connections to the least busy one, if that
/// one is at least `SPREAD_GAP` less busy.
const HIGH_UTIL: usize = 900;
const SPREAD_GAP: usize = 300;

/// The spin window after a sleep of `slept` with the window at `spin`, at
/// most `max`.
fn next_spin(spin: Duration, slept: Duration, max: Duration) -> Duration {
    if slept <= max {
        (spin * 2).clamp(SPIN_MIN.min(max), max)
    } else if spin / 2 < SPIN_MIN {
        Duration::ZERO
    } else {
        spin / 2
    }
}

fn thread_cpu_time() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: a valid clock id and an out-pointer to a timespec.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

/// Decrypt `n` received bytes into `reader`; `true` means the peer sent
/// `close_notify`. An error means the session is over; rustls has queued an
/// alert for the peer if it owes one.
fn tls_feed(t: &mut TlsConn, reader: &mut FrameReader, n: usize) -> io::Result<bool> {
    let mut data = &t.inbuf[..n];
    while !data.is_empty() {
        t.conn.read_tls(&mut data)?;
        t.conn
            .process_new_packets()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        loop {
            let spare = reader.read_buf();
            // SAFETY: `Reader::read` only writes into the slice and reports
            // how much it wrote; nothing reads the uninitialised tail.
            let spare = unsafe {
                std::slice::from_raw_parts_mut(spare.as_mut_ptr().cast::<u8>(), spare.len())
            };
            match t.conn.reader().read(spare) {
                // close_notify: nothing more will come.
                Ok(0) => return Ok(true),
                // SAFETY: rustls wrote `n` bytes.
                Ok(n) => unsafe { reader.filled(n) },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(false)
}

/// Make sure `t.outbuf` holds the next records to send — handshake or
/// alert records, or the next [`TLS_OUT_CHUNK`] of `out` encrypted — and
/// report whether there is anything to send.
fn tls_output(t: &mut TlsConn, out: &mut FrameWriter) -> bool {
    if t.out_off < t.outbuf.len() {
        return true;
    }
    t.outbuf.clear();
    t.out_off = 0;
    // One vectored write per round: rustls packs the pieces into as few
    // records as fit, where a write per piece would seal every large value
    // (each its own piece) in a record of its own.
    let mut budget = TLS_OUT_CHUNK;
    let mut iov = [io::IoSlice::new(&[]); 64];
    let mut n = 0;
    for p in out.unsent().take(iov.len()) {
        let take = p.len().min(budget);
        iov[n] = io::IoSlice::new(&p[..take]);
        n += 1;
        budget -= take;
        if budget == 0 {
            break;
        }
    }
    if n > 0 {
        // Unlimited buffer (set at setup): the write takes everything.
        let taken = t.conn.writer().write_vectored(&iov[..n]).unwrap_or(0);
        out.advance(taken);
    }
    while t.conn.wants_write() {
        if t.conn.write_tls(&mut t.outbuf).is_err() {
            break;
        }
    }
    !t.outbuf.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Short sleeps open the window up to the cap, long ones close it, and
    /// a zero cap never opens it.
    #[test]
    fn spin_window_follows_sleep_lengths() {
        let us = Duration::from_micros;
        let max = us(50);
        let mut w = Duration::ZERO;
        for want in [5, 10, 20, 40, 50, 50] {
            w = next_spin(w, us(30), max);
            assert_eq!(w, us(want));
        }
        for want in [25_000, 12_500, 6_250, 0, 0] {
            w = next_spin(w, us(5000), max);
            assert_eq!(w, Duration::from_nanos(want));
        }
        assert_eq!(
            next_spin(Duration::ZERO, us(1), Duration::ZERO),
            Duration::ZERO
        );
    }

    /// Every kind survives the trip through `user_data`, with its payload.
    #[test]
    fn tokens_round_trip() {
        for k in [
            Kind::Accept,
            Kind::Recv,
            Kind::Send,
            Kind::Wake,
            Kind::Handoff,
            Kind::HandedOff,
            Kind::Ignore,
            Kind::Migrate,
            Kind::Migrated,
        ] {
            let (kind, aux, low) = untoken(token(k, 7, u32::MAX));
            assert_eq!((Kind::from_u8(kind), aux, low), (Some(k), 7, u32::MAX));
            let p = 0x7fff_dead_beef_usize as *mut Conn;
            let t = ptr_token(k, p);
            assert_eq!(Kind::from_u8(untoken(t).0), Some(k));
            assert_eq!(t & PTR_MASK, p as u64);
        }
        assert_eq!(Kind::from_u8(0), None);
    }
}
