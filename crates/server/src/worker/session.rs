//! The protocol side of a connection: the [`Session`] a front end
//! implements, and the [`Io`] a worker keeps per connection to feed it
//! input and queue its answers. Complete requests are served straight from
//! the buffer they arrived in; only the start of one that a buffer ends in
//! the middle of is kept, in `acc`, and the rest of a large SET's value goes
//! straight into the entry that keeps it ([`Session::vacant`]). The worker
//! owns the socket, the receive buffers and TLS.

use std::io::Write;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::time::Instant;

use oxicache_core::epoch::Guard;
use oxicache_core::{Cache, PREFETCH_MAX, Vacant};
use oxicache_wire::io::{FrameWriter, INLINE_BODY};

#[cfg(test)]
use super::probe;
use super::{DIRECT_MIN, RECV_BUF, TLS_CHUNK};
use crate::hot;
use crate::uring::InputBuf;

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

    /// Count the hot keys of the requests just served, `served` (see
    /// [`hot`]): called for one [`serve`](Self::serve) in so many. Apart
    /// from `serve` so that its loop compiles as it would without: there,
    /// it cost every pipelined request 7 instructions
    /// (docs/performance.md, round 50).
    fn sample(&self, _served: &[u8]) {}

    /// Name to `warm` the cache lookups of the first requests in `input`,
    /// which [`serve`](Self::serve) is about to be given. The worker asks
    /// every connection of a batch of receives before serving any, so the
    /// memory misses of different connections' requests overlap. A hint
    /// only: nothing may depend on it.
    fn warm<'a>(&'a self, _input: &'a [u8], _warm: &mut Warm<'a>) {}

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
    /// [`LINGER`](super::LINGER) (HTTP), instead of closing at once.
    fn lingers(&self) -> bool {
        false
    }
}

/// The keys a batch of receives will look up, gathered across connections
/// (see [`Session::warm`]) and handed to [`Cache::prefetch`]
/// [`PREFETCH_MAX`] at a time: one call per connection would wait out each
/// key's bucket miss alone, since the call reads the buckets it fetched.
pub(crate) struct Warm<'a> {
    cache: Option<&'a Cache>,
    keys: [&'a [u8]; PREFETCH_MAX],
    /// Which of `keys` are read, a bit each (see [`Cache::prefetch`]).
    reads: u32,
    n: usize,
    guard: &'a Guard,
}

impl<'a> Warm<'a> {
    pub(super) fn new(guard: &'a Guard) -> Self {
        Self {
            cache: None,
            keys: [&[]; PREFETCH_MAX],
            reads: 0,
            n: 0,
            guard,
        }
    }

    /// `key` will be looked up in `cache`, and with `read` its value read.
    #[inline]
    pub(crate) fn key(&mut self, cache: &'a Cache, key: &'a [u8], read: bool) {
        if self.n == PREFETCH_MAX || !self.cache.is_some_and(|c| std::ptr::eq(c, cache)) {
            self.flush();
            self.cache = Some(cache);
        }
        self.keys[self.n] = key;
        self.reads |= u32::from(read) << self.n;
        self.n += 1;
    }

    /// Prefetch the keys gathered so far.
    #[inline]
    pub(super) fn flush(&mut self) {
        if let Some(cache) = self.cache
            && self.n > 0
        {
            cache.prefetch(&self.keys[..self.n], self.reads, self.guard);
        }
        self.n = 0;
        self.reads = 0;
    }
}

/// What a connection's input and answers go through, apart from its
/// socket: the session, the input it has not consumed, the answers queued.
pub(super) struct Io {
    pub(super) session: Box<dyn Session>,
    /// Input not consumed yet: the start of a request, or requests held
    /// back while answers are written. Empty, and unallocated, otherwise.
    pub(super) acc: InputBuf,
    /// The rest of a large request whose start was in `acc`, being
    /// received straight where it stays (see [`Session::vacant`]); `acc`
    /// is empty until all of it is in.
    pub(super) value: Option<Vacant>,
    pub(super) out: FrameWriter,
    /// Serve nothing until the queued answers are written.
    pub(super) hold: bool,
    /// A receive is writing into `acc`'s spare capacity, or into `value`:
    /// neither may be touched until it completes.
    pub(super) filling: bool,
    /// The session answered for the last time; `Some(linger)`.
    pub(super) closing: Option<bool>,
}

impl Io {
    pub(super) fn new(session: Box<dyn Session>) -> Self {
        Self {
            session,
            acc: InputBuf::default(),
            value: None,
            out: FrameWriter::unallocated(16 << 10, INLINE_BODY),
            hold: false,
            filling: false,
            closing: None,
        }
    }

    /// Whether input that arrives now is served straight from its buffer,
    /// from its first byte.
    #[inline]
    pub(super) fn serves_in_place(&self) -> bool {
        self.acc.is_empty() && self.value.is_none() && !self.hold && self.closing.is_none()
    }

    /// Serve what `data` completes: straight from `data` while nothing is
    /// held back, the rest kept in `acc`.
    pub(super) fn feed(&mut self, mut data: &[u8], guard: &Guard) {
        loop {
            if data.is_empty() || self.closing.is_some() {
                return;
            }
            if let Some(v) = &mut self.value {
                let (part, rest) = data.split_at(v.remaining().min(data.len()));
                v.extend(part);
                data = rest;
                self.fill_value();
                if self.value.is_some() {
                    // Still coming, or all in and held back with the
                    // rest: what follows it waits in `acc`.
                    return self.keep(data);
                }
                continue;
            }
            if self.hold {
                return self.keep(data);
            }
            if self.acc.is_empty() {
                let (n, next) = self.session.serve(data, &mut self.out, guard);
                if hot::due() {
                    self.session.sample(&data[..n]);
                }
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

    /// Serve the large request in `value` if all of it is in, then what
    /// `acc` holds (which came after it).
    pub(super) fn serve_kept(&mut self, guard: &Guard) {
        debug_assert!(!self.filling);
        self.fill_value();
        if self.acc.is_empty() || self.hold || self.closing.is_some() {
            return;
        }
        let (n, next) = self.session.serve(&self.acc, &mut self.out, guard);
        if hot::due() {
            self.session.sample(&self.acc[..n]);
        }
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

    /// Serve the large request in `value` if all of it is in. Not while
    /// `hold`: a send may be reading `out`, and an answer added now could
    /// move it; [`serve_kept`](Self::serve_kept) serves it once the send
    /// is done.
    fn fill_value(&mut self) {
        if !self.hold && self.value.as_ref().is_some_and(|v| v.remaining() == 0) {
            let v = self.value.take().expect("checked above");
            self.session.filled(v, &mut self.out);
            #[cfg(test)]
            probe(|p| {
                p.values_filled.fetch_add(1, Ordering::Relaxed);
            });
        }
    }

    /// No request has started arriving.
    pub(super) fn idle(&self) -> bool {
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

    /// How much of the request being received is still to come, if that
    /// makes it a large one (see [`DIRECT_MIN`]).
    pub(super) fn large_rest(&self) -> Option<usize> {
        if let Some(v) = &self.value {
            return Some(v.remaining());
        }
        if self.acc.is_empty() {
            return None;
        }
        let rest = self.session.need(&self.acc)?.checked_sub(self.acc.len())?;
        (rest >= DIRECT_MIN).then_some(rest)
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

    /// Encrypt up to [`TLS_CHUNK`] of the queued answers into `buf`, with
    /// whatever else rustls has to send (handshake, alert, `close_notify`).
    pub(super) fn encrypt(&mut self, tls: &mut rustls::ServerConnection, buf: &mut Vec<u8>) {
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
        probe(|p| {
            p.tls_out_peak.fetch_max(buf.capacity(), Ordering::Relaxed);
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use oxicache_core::Cache;
    use oxicache_wire::encode_header;

    use super::*;

    /// Answers each `serve` call with one empty frame of tag 9, and a
    /// filled value with an empty `Ok`.
    struct Values(Arc<Cache>);

    impl Session for Values {
        fn serve(&mut self, input: &[u8], out: &mut FrameWriter, _: &Guard) -> (usize, Next) {
            out.header(9, 0);
            (input.len(), Next::Read)
        }
        fn filled(&mut self, v: Vacant, out: &mut FrameWriter) {
            self.0.insert(v).unwrap();
            out.header(0, 0);
        }
        fn read_deadline(&mut self, _: Instant) -> Option<Instant> {
            None
        }
        fn flush_deadline(&self, _: Instant, _: bool) -> Option<Instant> {
            None
        }
    }

    /// The end of a large value that arrives while a send is reading `out`
    /// (`hold`) is not answered into `out`, which the answer could move
    /// under the send; it is answered once the send is done, before the
    /// input that followed it.
    #[test]
    fn a_value_completed_during_a_send_is_answered_after_it() {
        let cache = Arc::new(Cache::for_tests(1 << 20, 1));
        let mut io = Io::new(Box::new(Values(cache.clone())));
        let guard = oxicache_core::epoch::pin();
        io.value = Some(cache.vacant(b"k", 8, 0).unwrap());
        io.hold = true;
        io.feed(b"01234567next", &guard);
        assert!(io.out.is_empty(), "answered while a send reads `out`");
        assert!(cache.get(b"k").is_none());

        io.hold = false;
        io.serve_kept(&guard);
        assert!(io.value.is_none() && io.acc.is_empty());
        assert_eq!(
            io.out.take(),
            [encode_header(0, 0), encode_header(9, 0)].concat()
        );
        assert_eq!(cache.get(b"k").unwrap().value(), b"01234567");
    }
}
