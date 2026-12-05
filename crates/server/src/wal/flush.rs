//! The flusher: turns appended records into commits, keeps as many commits
//! in flight as serves records fastest, and publishes the durable LSN in log
//! order as they finish.
//!
//! **Sealing.** A commit covers every record from the end of the previous
//! commit to the current end of the log. Writers take their LSN and encode
//! their record into their stripe's buffer under the stripe's lock, so after
//! reading the end of the log the flusher takes each stripe's lock once: any
//! record below that end is then fully in its buffer. The flusher moves the
//! buffers out (a pointer swap under the lock) and copies each record to its
//! LSN's place in an aligned commit buffer.
//!
//! **Concurrent commits and the shared block.** A commit rarely ends on a
//! block boundary, and two writes in flight must never cover the same block:
//! the device may finish them in either order, and the older one would
//! overwrite the newer one's bytes in that block. With one commit in flight
//! at a time, the next commit rewrites the previous one's partial last block
//! with its prefix unchanged (see the [parent module](super)), wasting
//! nothing. Once
//! the window allows more than one, a commit instead ends the log at the next
//! block boundary, leaving zeros after its last record that recovery skips.
//! The next commit then starts on a fresh block and can go out at once. That
//! costs half a block per commit on average, and only while commits overlap.
//!
//! **Window.** How many commits may be in flight adapts, with no fixed
//! cap, to what it is for: the time a record waits until it is durable.
//! The first writer after each seal stamps the time, so a commit's records
//! waited `done - (first + sealed) / 2` on average; the flusher averages
//! that over an epoch of completions, weighted by bytes. It holds a window
//! for an epoch, then tries one more (or, above the smallest, alternately
//! one fewer) for an epoch, and keeps whichever served records faster, a
//! larger window only if clearly faster, since overlapping commits pad.
//! There is no model of the device to go stale: on one that writes in
//! parallel the window keeps climbing while that pays, on one that does not
//! it stays at one, and under light load, where there is nothing to
//! overlap, a larger window serves no faster and is not kept. Trying a
//! larger window from the smallest costs padding, so after such a try
//! fails, the next waits twice as long, from one second up to a minute.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::aio::{Done, Io};
use super::format::{Aligned, BLOCK, DATA_OFFSET, HEADER};
use super::{KEEP_BUFFER, Shared, fatal};

/// Largest single write: `io_uring`'s length is a `u32`.
const MAX_WRITE: usize = 1 << 30;
/// Wait before trying a larger window from the smallest again after a try
/// failed, doubling per failure up to the maximum.
const PROBE_MIN: Duration = Duration::from_secs(1);
const PROBE_MAX: Duration = Duration::from_secs(60);
/// An epoch: at least this many completions and this much time.
const EPOCH_COMPLETIONS: u32 = 64;
const EPOCH_TIME: Duration = Duration::from_millis(50);
/// How much faster a larger window must serve to be kept, and how much
/// slower a smaller one may be and still be kept.
const MARGIN: f64 = 0.03;

struct Commit {
    /// LSN the commit makes durable up to (its padding included).
    end: u64,
    /// Data bytes, padding excluded, for stats.
    bytes: u64,
    buf: Aligned,
    /// Writes not yet finished.
    pending: usize,
    /// When its first record was appended, and when it was sealed.
    first: Instant,
    sealed: Instant,
    done: bool,
}

/// One write of a commit: a piece of its buffer (split at the ring's end
/// and at [`MAX_WRITE`]), resubmitted from where it stopped if the kernel
/// writes it short.
struct Piece {
    commit: u64,
    ptr: *const u8,
    len: usize,
    off: u64,
}

pub(super) struct Flusher<'a> {
    s: &'a Shared,
    io: Io,
    /// Commits in submission order, by id `first_id + index`.
    inflight: VecDeque<Commit>,
    first_id: u64,
    pieces: HashMap<u64, Piece>,
    next_piece: u64,
    /// LSN the next commit starts at.
    sealed: u64,
    /// The committed bytes of the partial block at `sealed`, when the last
    /// commit ended mid-block; the next commit rewrites them.
    tail: Vec<u8>,
    /// Id of the commit still writing the block `tail` came from: until it
    /// finishes, the next commit may not touch that block.
    tail_owner: Option<u64>,
    /// Records a stripe handed over that belong to a later commit, per
    /// stripe and in LSN order; they go before anything newer from it.
    carry: Vec<Vec<u8>>,
    /// Emptied buffers to swap into the stripes.
    spare: Vec<Vec<u8>>,
    window: Window,
    /// Whether records were already waiting when the last commit finished:
    /// writers outpace commits, so the next commit will want to go out
    /// while this one is in flight.
    busy: bool,
    done: Vec<Done>,
    free: Vec<Aligned>,
}

impl<'a> Flusher<'a> {
    pub(super) fn new(s: &'a Shared, io: Io, tail: Vec<u8>, end: u64, min_window: usize) -> Self {
        Self {
            s,
            io,
            inflight: VecDeque::new(),
            first_id: 0,
            pieces: HashMap::new(),
            next_piece: 0,
            sealed: end,
            tail,
            tail_owner: None,
            carry: vec![Vec::new(); s.stripes.len()],
            spare: Vec::new(),
            window: Window::new(min_window, Instant::now()),
            busy: false,
            done: Vec::new(),
            free: Vec::new(),
        }
    }

    fn allowed(&self) -> usize {
        self.window.allowed()
    }

    fn has_records(&self) -> bool {
        self.s.next.load(Ordering::SeqCst) > self.sealed
    }

    /// Whether another commit may go out now.
    fn can_start(&self) -> bool {
        self.inflight.len() < self.allowed() && self.tail_owner.is_none()
    }

    pub(super) fn run(mut self) {
        loop {
            self.collect(false);
            while self.can_start() && self.has_records() {
                self.start_commit();
            }
            if self.inflight.is_empty()
                && !self.has_records()
                && self.s.shutdown.load(Ordering::SeqCst)
            {
                return;
            }
            // Sleep until a write finishes or, if another commit could go
            // out, until a writer appends.
            if self.can_start() {
                self.s.wake.idle.store(true, Ordering::SeqCst);
                if self.has_records()
                    || (self.inflight.is_empty() && self.s.shutdown.load(Ordering::SeqCst))
                {
                    self.s.wake.idle.store(false, Ordering::SeqCst);
                    continue;
                }
            }
            self.collect(true);
            self.s.wake.idle.store(false, Ordering::SeqCst);
        }
    }

    fn collect(&mut self, block: bool) {
        if let Err(e) = self.io.wait(block, &mut self.done) {
            fatal("waiting for log writes", &e);
        }
        let mut done = std::mem::take(&mut self.done);
        for (tag, res) in done.drain(..) {
            let n = match res {
                Ok(n) => n,
                Err(e) => fatal("writing the log", &e),
            };
            let p = self.pieces.get_mut(&tag).expect("unknown log write");
            if n == 0 {
                fatal("writing the log", &std::io::ErrorKind::WriteZero.into());
            }
            if n < p.len {
                // Short write: the rest goes out under the same tag.
                p.ptr = p.ptr.wrapping_add(n);
                p.len -= n;
                p.off += n as u64;
                let (ptr, len, off) = (p.ptr, p.len, p.off);
                self.io.submit(tag, ptr, len, off);
                continue;
            }
            let id = self.pieces.remove(&tag).unwrap().commit;
            let c = &mut self.inflight[(id - self.first_id) as usize];
            c.pending -= 1;
            if c.pending == 0 {
                c.done = true;
                let now = Instant::now();
                let mid = c.first + (c.sealed - c.first) / 2;
                let (wait, bytes) = ((now - mid).as_secs_f64(), c.bytes);
                self.adapt(wait, bytes, now);
                if self.tail_owner == Some(id) {
                    self.tail_owner = None;
                }
                self.busy = self.has_records();
            }
        }
        self.done = done;
        self.publish();
    }

    fn adapt(&mut self, wait: f64, bytes: u64, now: Instant) {
        self.window.complete(wait, bytes as f64, now);
        self.s
            .stats
            .window
            .store(self.allowed() as u64, Ordering::Relaxed);
    }

    /// Advance the durable LSN past every finished commit at the front.
    fn publish(&mut self) {
        let mut durable = None;
        while self.inflight.front().is_some_and(|c| c.done) {
            let c = self.inflight.pop_front().unwrap();
            self.first_id += 1;
            durable = Some(c.end);
            let st = &self.s.stats;
            st.commits.fetch_add(1, Ordering::Relaxed);
            st.bytes.fetch_add(c.bytes, Ordering::Relaxed);
            if c.buf.len() <= KEEP_BUFFER && self.free.len() < 4 {
                self.free.push(c.buf);
            }
        }
        if let Some(d) = durable {
            self.s.publish_durable(d);
        }
    }

    fn start_commit(&mut self) {
        let s = self.s;
        let start = self.sealed;
        let sealed = Instant::now();
        let first = s.take_first_append().unwrap_or(sealed).min(sealed);
        // Pad to a block boundary when the next commit is expected to go out
        // before this one finishes: the window allows it and writers are
        // outpacing commits. A lone writer waiting on each commit never
        // pads. The padding is log space like any record's and is claimed
        // first, the most it can be.
        let pad = self.allowed() > 1
            && (self.busy || !self.inflight.is_empty())
            && s.claim_hard(BLOCK as u64 - 1);
        let mut end = s.next.load(Ordering::SeqCst);
        let mut log_end = end;
        if pad {
            loop {
                let up = end.next_multiple_of(BLOCK as u64);
                if up == end {
                    break;
                }
                match s
                    .next
                    .compare_exchange(end, up, Ordering::SeqCst, Ordering::SeqCst)
                {
                    Ok(_) => {
                        log_end = up;
                        break;
                    }
                    Err(now) => {
                        end = now;
                        log_end = now;
                    }
                }
            }
            s.unclaim(BLOCK as u64 - 1 - (log_end - end));
            s.stats.padding.fetch_add(log_end - end, Ordering::Relaxed);
        }

        // The block-aligned buffer: the previous commit's partial block,
        // then every record up to `end`, then zeros to the block's end.
        let lead = self.tail.len();
        let len = lead + (end - start) as usize;
        let padded = len.next_multiple_of(BLOCK);
        let mut buf = self.free.pop().unwrap_or_default();
        buf.reserve(padded);
        let b = &mut buf.as_mut()[..padded];
        b[..lead].copy_from_slice(&self.tail);
        b[len..].fill(0);
        self.gather(start, end, &mut b[lead..len]);

        let id = self.first_id + self.inflight.len() as u64;
        self.tail.clear();
        self.tail_owner = None;
        if !log_end.is_multiple_of(BLOCK as u64) {
            self.tail
                .extend_from_slice(&b[len - (end % BLOCK as u64) as usize..len]);
            self.tail_owner = Some(id);
        }
        self.sealed = log_end;

        // Submit, split at the end of the ring and at `MAX_WRITE`.
        let base = start - lead as u64;
        let mut pending = 0;
        let mut at = 0usize;
        while at < padded {
            let pos = (base + at as u64) % s.data_size;
            let n = (padded - at)
                .min((s.data_size - pos) as usize)
                .min(MAX_WRITE);
            let tag = self.next_piece;
            self.next_piece += 1;
            let ptr = b[at..].as_ptr();
            self.pieces.insert(
                tag,
                Piece {
                    commit: id,
                    ptr,
                    len: n,
                    off: DATA_OFFSET + pos,
                },
            );
            self.io.submit(tag, ptr, n, DATA_OFFSET + pos);
            pending += 1;
            at += n;
        }
        self.inflight.push_back(Commit {
            end: log_end,
            bytes: end - start,
            buf,
            pending,
            first,
            sealed,
            done: false,
        });
    }

    /// Copy every record in `[start, end)` from the stripes into `out`.
    fn gather(&mut self, start: u64, end: u64, out: &mut [u8]) {
        let mut copied = 0;
        for i in 0..self.s.stripes.len() {
            let fresh = {
                let spare = self.spare.pop().unwrap_or_default();
                std::mem::replace(&mut *self.s.stripes[i].0.lock(), spare)
            };
            let carry = std::mem::take(&mut self.carry[i]);
            let mut keep = Vec::new();
            for src in [&carry, &fresh] {
                let mut at = 0;
                while at < src.len() {
                    let h: &[u8; HEADER] = src[at..at + HEADER].try_into().unwrap();
                    let size = HEADER + u32::from_le_bytes(h[4..8].try_into().unwrap()) as usize;
                    let lsn = u64::from_le_bytes(h[8..16].try_into().unwrap());
                    if lsn >= end {
                        // This and everything after it in this buffer is
                        // newer: keep it for a later commit.
                        keep.extend_from_slice(&src[at..]);
                        break;
                    }
                    debug_assert!(lsn >= start);
                    let o = (lsn - start) as usize;
                    out[o..o + size].copy_from_slice(&src[at..at + size]);
                    copied += size;
                    at += size;
                }
            }
            self.carry[i] = keep;
            for mut v in [carry, fresh] {
                if v.capacity() <= KEEP_BUFFER {
                    v.clear();
                    self.spare.push(v);
                }
            }
        }
        self.spare.truncate(2 * self.s.stripes.len());
        debug_assert_eq!(
            copied as u64,
            end - start,
            "a record below the seal is missing"
        );
    }
}

/// How many commits may be in flight; see the module docs.
struct Window {
    w: usize,
    min: usize,
    trying: Option<Try>,
    /// The current epoch: byte-weighted sum of waits, total weight,
    /// completions, and its start.
    sum: f64,
    weight: f64,
    n: u32,
    since: Instant,
    /// Completions still to ignore after a change: commits that went out
    /// under the previous window.
    skip: usize,
    /// Above the smallest window, tries alternate between one more and one
    /// fewer.
    up_next: bool,
    /// When a larger window may next be tried from the smallest, and the
    /// wait after the next failed try.
    probe_at: Instant,
    backoff: Duration,
}

/// A window being tried: the one it replaced and that one's mean wait.
struct Try {
    from: usize,
    wait: f64,
}

impl Window {
    fn new(min: usize, now: Instant) -> Self {
        let min = min.max(1);
        Self {
            w: min,
            min,
            trying: None,
            sum: 0.0,
            weight: 0.0,
            n: 0,
            since: now,
            skip: 0,
            up_next: true,
            probe_at: now,
            backoff: PROBE_MIN,
        }
    }

    fn allowed(&self) -> usize {
        self.w
    }

    fn set(&mut self, w: usize, now: Instant) {
        self.skip = self.w;
        self.w = w;
        self.restart(now);
    }

    fn restart(&mut self, now: Instant) {
        (self.sum, self.weight, self.n, self.since) = (0.0, 0.0, 0, now);
    }

    /// Account for a commit whose `bytes` of records waited `wait` seconds
    /// on average.
    fn complete(&mut self, wait: f64, bytes: f64, now: Instant) {
        if self.skip > 0 {
            self.skip -= 1;
            self.restart(now);
            return;
        }
        let weight = bytes.max(1.0);
        self.sum += wait * weight;
        self.weight += weight;
        self.n += 1;
        if self.n < EPOCH_COMPLETIONS || now - self.since < EPOCH_TIME {
            return;
        }
        let mean = self.sum / self.weight;
        self.restart(now);
        match self.trying.take() {
            None => {
                let to = if self.w == self.min {
                    (now >= self.probe_at).then_some(self.w + 1)
                } else if self.up_next {
                    Some(self.w + 1)
                } else {
                    Some(self.w - 1)
                };
                self.up_next = !self.up_next;
                if let Some(to) = to {
                    self.trying = Some(Try {
                        from: self.w,
                        wait: mean,
                    });
                    self.set(to, now);
                }
            }
            Some(t) => {
                let up = self.w > t.from;
                let keep = if up {
                    mean < t.wait * (1.0 - MARGIN)
                } else {
                    mean < t.wait * (1.0 + MARGIN)
                };
                if keep {
                    if up {
                        self.backoff = PROBE_MIN;
                    }
                } else {
                    self.set(t.from, now);
                    if up && t.from == self.min {
                        self.probe_at = now + self.backoff;
                        self.backoff = (self.backoff * 2).min(PROBE_MAX);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    use super::*;

    /// A simulated device: a write takes `l0 * (1 + serial * (q - 1)) +
    /// per_byte * bytes` seconds, `q` being the writes in flight when it
    /// starts, times up to `1 + jitter` of noise.
    struct Device {
        l0: f64,
        serial: f64,
        per_byte: f64,
        jitter: f64,
    }

    /// Run the flusher's policy against `dev` for `seconds` of simulated
    /// time with `clients` that each append a 100-byte record, wait until
    /// it is durable, then think for `think` seconds, as the server's
    /// clients do; with the window held at one if `pin`. Returns the final
    /// window, the mean wait of records, and the share of time spent above
    /// a window of one.
    fn simulate(
        dev: &Device,
        clients: u64,
        think: f64,
        seconds: f64,
        pin: bool,
    ) -> (usize, f64, f64) {
        let t0 = Instant::now();
        let at = |t: f64| t0 + Duration::from_secs_f64(t);
        let ns = |t: f64| (t * 1e9) as u64;
        let mut win = Window::new(1, t0);
        // Commits in flight: (done, first record, sealed, records), and
        // clients about to append: (when, how many), in nanoseconds.
        let mut inflight: BinaryHeap<Reverse<(u64, u64, u64, u64)>> = BinaryHeap::new();
        let mut arrivals: BinaryHeap<Reverse<(u64, u64)>> = BinaryHeap::new();
        arrivals.push(Reverse((0, clients)));
        let mut t = 0.0;
        // Records not yet sealed: when the first came, and how many.
        let mut pending: Option<(f64, u64)> = None;
        let (mut waited, mut records, mut above) = (0.0, 0.0, 0.0);
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        while t < seconds {
            let allowed = if pin { 1 } else { win.allowed() };
            if inflight.len() < allowed
                && let Some((first, n)) = pending.take()
            {
                let noise = 1.0 + dev.jitter * next(&mut rng);
                let q = (inflight.len() + 1) as f64;
                let lat = (dev.l0 * (1.0 + dev.serial * (q - 1.0))
                    + dev.per_byte * (100 * n) as f64)
                    * noise;
                inflight.push(Reverse((ns(t + lat), ns(first), ns(t), n)));
                continue;
            }
            let done = inflight.peek().map(|Reverse(c)| c.0);
            let arrive = arrivals.peek().map(|Reverse(a)| a.0);
            let prev = t;
            if done.is_some_and(|d| arrive.is_none_or(|a| d <= a)) {
                let Reverse((d, first, sealed, n)) = inflight.pop().unwrap();
                t = d as f64 / 1e9;
                let mid = (first + sealed) as f64 / 2e9;
                waited += (t - mid) * n as f64;
                records += n as f64;
                win.complete(t - mid, (100 * n) as f64, at(t));
                // Each client comes back after its round trip, up to
                // `RTT`, and its thinking.
                for _ in 0..n {
                    let rtt = RTT * next(&mut rng);
                    arrivals.push(Reverse((ns(t + rtt + think), 1)));
                }
            } else {
                let Reverse((a, n)) = arrivals.pop().unwrap();
                t = a as f64 / 1e9;
                pending.get_or_insert((t, 0)).1 += n;
            }
            if win.allowed() > 1 {
                above += t - prev;
            }
        }
        (win.allowed(), waited / records, above / t)
    }

    const RTT: f64 = 10e-6;

    /// A uniform number in [0, 1).
    fn next(rng: &mut u64) -> f64 {
        *rng ^= *rng << 13;
        *rng ^= *rng >> 7;
        *rng ^= *rng << 17;
        (*rng % 1_000_000) as f64 / 1e6
    }

    const NVME: Device = Device {
        l0: 20e-6,
        serial: 0.0,
        per_byte: 0.0,
        jitter: 0.1,
    };

    #[test]
    fn grows_without_a_cap_on_a_parallel_device() {
        // Busy, and writes take as long however many are in flight.
        let (w, wait, _) = simulate(&NVME, 256, 0.0, 5.0, false);
        let (_, wait1, _) = simulate(&NVME, 256, 0.0, 5.0, true);
        assert!(w >= 4, "window {w}");
        assert!(wait < wait1 * 0.9, "{wait} vs {wait1} at one");
    }

    #[test]
    fn grows_as_far_as_the_load_needs() {
        // Transfer dominates: carrying every client's record takes 20 times
        // a write's fixed cost, so splitting it over many overlapping
        // writes keeps paying well past any small fixed limit.
        let dev = Device {
            per_byte: 16e-9,
            ..NVME
        };
        let (w, _, _) = simulate(&dev, 256, 0.0, 5.0, false);
        assert!(w >= 12, "window {w}");
    }

    #[test]
    fn stays_at_one_and_rarely_tries_more_on_a_serial_device() {
        let dev = Device {
            serial: 1.0,
            ..NVME
        };
        let (w, _, share) = simulate(&dev, 16, 0.0, 120.0, false);
        assert!(w <= 2, "window {w}");
        assert!(share < 0.01, "{:.2}% of the time above one", share * 100.0);
    }

    #[test]
    fn stays_at_one_under_light_load() {
        // Four clients thinking a millisecond, writes of 20 µs: nothing to
        // overlap.
        let (w, _, share) = simulate(&NVME, 4, 1e-3, 120.0, false);
        assert_eq!(w, 1);
        assert!(share < 0.01, "{:.2}% of the time above one", share * 100.0);
    }
}
