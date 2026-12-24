//! The traffic a cache copes with worst, against one server that stays up for
//! all of it, while its memory and CPU time are watched from outside.
//!
//! Every value is checked: a connection knows what it last wrote to each of
//! its keys, so a GET must answer with exactly that or a miss. Not something
//! older, cut short, of another key, deleted or expired.
//!
//! A run is `--rounds` times the same patterns. The server may not pass its
//! limit by more than a few MiB at any moment of them ([`Verdict`]). After each
//! one it is left alone, until it is back within if it was not, then everything
//! is deleted.
//! What it keeps of that may not grow from round to round, and at the end it
//! must hold about as much as when it was new: a server that stays within its
//! limit by holding less and less leaks as well.
//!
//! Prints a line per pattern and round, and one that starts with FAIL for each
//! thing that was not as it should be ([`Verdict`]); the exit status is 1 then.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::sleep;
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use clap::Parser;
use load::proto::{Answer, Proto, Stop};
use load::{Rng, ran, resident};

#[derive(Parser)]
struct Opts {
    proto: Proto,
    addr: SocketAddr,
    /// Patterns to run, in this order; all of them by default.
    patterns: Vec<String>,
    /// The server's process.
    #[arg(long)]
    pid: u32,
    /// The memory limit it was given, in MiB.
    #[arg(long)]
    limit: usize,
    #[arg(long, default_value_t = 64)]
    conns: usize,
    /// At least 2: what is left after the last is held against the first.
    /// More of them find smaller leaks.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(2..))]
    rounds: u32,
    /// How often each pattern writes the cache anew, times what it does by
    /// default.
    #[arg(long, default_value_t = 1.0)]
    scale: f64,
}

/// Requests a connection has under way at most, and the bytes of them it
/// queues at most before it waits for answers.
const PIPELINE: usize = 16;
const QUEUED: usize = 256 << 10;
/// The longest value: with its key and header it fits memcached's 1 MiB.
const MAX: usize = 1_000_000;
/// Values are cut from this much noise.
const NOISE: usize = 4 << 20;
/// How long a server gets to be back within its limit.
const PATIENCE: Duration = Duration::from_secs(6);
/// How long the longest request of a client that asks for little may take, in
/// ms: nothing it asks for is much, whatever the others do.
const WAIT: f64 = 500.0;
/// A server that says nothing for this long has failed.
const SILENCE: Duration = Duration::from_secs(10);

/// Set in the number of a key that every connection writes. What such a key
/// holds follows from its length alone, so any of them can check it.
const SHARED: u32 = 1 << 31;

#[derive(Clone, Copy)]
enum Op {
    Get(u32),
    /// Read, and store a value of this length if it is not there.
    Through(u32, usize),
    /// Key, length of the value, seconds to live (0: for good).
    Set(u32, usize, u32),
    Del(u32),
}

#[derive(Default, Clone, Copy)]
struct Tally {
    reqs: u64,
    /// Bytes of values, both ways.
    bytes: u64,
    gets: u64,
    hits: u64,
    refused: u64,
    wrong: u64,
}

/// What a key last had written to it: which of the connection's writes that
/// was, from 1, and how long the value is. 0 is for a key that must not be
/// found.
type Written = (u32, u32);

struct Client<'a> {
    proto: Proto,
    noise: &'a [u8],
    id: usize,
    /// Keys are numbered from 0 on each connection; this many have one.
    of: usize,
    s: TcpStream,
    out: BytesMut,
    inp: BytesMut,
    sent: VecDeque<(Op, u32)>,
    rng: Rng,
    writes: u32,
    have: Vec<Written>,
    missed: Vec<(u32, usize)>,
    t: Tally,
}

/// SplitMix64's last step: one to one, and without a pattern.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// The key of a number: 16 bytes, and up to 249 for one in eight.
fn key(id: u64) -> ([u8; 250], usize) {
    let mut k = [b'-'; 250];
    let name = mix(id);
    for (i, b) in k[..16].iter_mut().enumerate() {
        *b = b"0123456789abcdef"[(name >> (i * 4)) as usize & 15];
    }
    let more = mix(name);
    let pad = if more.is_multiple_of(8) {
        more >> 32
    } else {
        0
    };
    (k, 16 + (pad % 234) as usize)
}

/// What the `write`th write of a key stores if it is `len` bytes long.
fn value(noise: &[u8], id: u64, write: u32, len: usize) -> &[u8] {
    let at = mix(id ^ mix(u64::from(write) << 32 | len as u64)) as usize % (NOISE - MAX);
    &noise[at..][..len]
}

fn connect(proto: Proto, addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).expect("connecting to the server");
    s.set_nodelay(true).unwrap();
    let mut out = BytesMut::new();
    if proto.hello(&mut out) > 0 {
        s.write_all(&out).unwrap();
        let mut b = [0; oxicache_wire::HEADER_LEN];
        s.read_exact(&mut b).unwrap();
        let (status, len) = oxicache_wire::decode_header(&b);
        assert_eq!(status, 0, "the server refused the token");
        s.read_exact(&mut vec![0; len]).unwrap();
    }
    s
}

impl<'a> Client<'a> {
    fn new(o: &Opts, noise: &'a [u8], id: usize) -> Self {
        let s = connect(o.proto, o.addr);
        s.set_nonblocking(true).unwrap();
        Self {
            proto: o.proto,
            noise,
            id,
            of: o.conns + 1,
            s,
            out: BytesMut::new(),
            inp: BytesMut::new(),
            sent: VecDeque::new(),
            rng: Rng(mix(id as u64 + 1)),
            writes: 0,
            have: Vec::new(),
            missed: Vec::new(),
            t: Tally::default(),
        }
    }

    /// The number of key `k` among those of all connections.
    fn number(&self, k: u32) -> u64 {
        if k & SHARED != 0 {
            1 << 60 | u64::from(k)
        } else {
            u64::from(k) * self.of as u64 + self.id as u64
        }
    }

    fn has(&mut self, k: u32) -> &mut Written {
        let k = k as usize;
        if k >= self.have.len() {
            self.have.resize(k + 1, (0, 0));
        }
        &mut self.have[k]
    }

    fn ask(&mut self, op: Op) {
        let (Op::Get(k) | Op::Through(k, _) | Op::Set(k, ..) | Op::Del(k)) = op;
        let id = self.number(k);
        let (key, n) = key(id);
        let key = &key[..n];
        let mut write = 0;
        match op {
            Op::Get(_) | Op::Through(..) => self.proto.get(&mut self.out, [key].into_iter()),
            Op::Del(_) => self.proto.del(&mut self.out, key),
            Op::Set(_, len, ttl) => {
                if k & SHARED == 0 {
                    self.writes += 1;
                    write = self.writes;
                }
                let v = value(self.noise, id, write, len);
                self.proto.set(&mut self.out, key, v, ttl);
            }
        }
        self.sent.push_back((op, write));
    }

    /// Take the oldest answer, if all of it is here.
    fn answer(&mut self) -> bool {
        let Some(&(op, write)) = self.sent.front() else {
            return false;
        };
        let a: Result<Answer, Stop> = match op {
            Op::Del(_) => self.proto.deleted(&self.inp),
            _ => self.proto.answer(&self.inp, matches!(op, Op::Set(..)), 1),
        };
        let a = match a {
            Ok(a) => a,
            Err(Stop::More) => return false,
            Err(Stop::Bad(e)) => panic!("the server answered: {e}"),
        };
        self.sent.pop_front();
        self.t.reqs += 1;
        match op {
            Op::Set(k, len, _) => {
                self.t.bytes += len as u64;
                self.t.refused += u64::from(a.refused);
                // What was there may be left or gone after a refusal.
                if !a.refused && k & SHARED == 0 {
                    *self.has(k) = (write, len as u32);
                }
            }
            Op::Del(k) => {
                if k & SHARED == 0 {
                    let had = std::mem::take(self.has(k));
                    self.check(a.hits == 0 || had.0 != 0, "deleted what was not there");
                }
            }
            Op::Get(k) | Op::Through(k, _) => {
                self.t.gets += 1;
                self.t.hits += u64::from(a.hits);
                if a.hits > 0 {
                    let id = self.number(k);
                    let (write, len) = if k & SHARED == 0 {
                        *self.has(k)
                    } else {
                        (0, u32::MAX)
                    };
                    let v = self.proto.value(&self.inp[..a.len]);
                    let right = (len == u32::MAX || (write > 0 && v.len() == len as usize))
                        && v.len() <= MAX
                        && v == value(self.noise, id, write, v.len());
                    self.t.bytes += v.len() as u64;
                    self.check(right, "a GET was not answered with what was last SET");
                } else {
                    // Gone, and it may not come back.
                    if k & SHARED == 0 {
                        *self.has(k) = (0, 0);
                    }
                    if let Op::Through(_, len) = op {
                        self.missed.push((k, len));
                    }
                }
            }
        }
        self.inp.advance(a.len);
        true
    }

    fn check(&mut self, right: bool, what: &str) {
        if !right {
            if self.t.wrong == 0 {
                eprintln!("connection {}: {what}", self.id);
            }
            self.t.wrong += 1;
        }
    }

    /// Send what is queued and wait for every answer. Reads while it writes:
    /// a server that waits for its answers to be taken may read no more.
    fn exchange(&mut self) {
        while !self.sent.is_empty() {
            if !self.out.is_empty() {
                match self.s.write(&self.out) {
                    Ok(n) => self.out.advance(n),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                    Err(e) => panic!("writing to the server: {e}"),
                }
            }
            let mut p = libc::pollfd {
                fd: self.s.as_raw_fd(),
                events: libc::POLLIN
                    | if self.out.is_empty() {
                        0
                    } else {
                        libc::POLLOUT
                    },
                revents: 0,
            };
            // SAFETY: one live pollfd, as it is told.
            let n = unsafe { libc::poll(&mut p, 1, SILENCE.as_millis() as i32) };
            assert!(n != 0, "no answer in {SILENCE:?}");
            if p.revents & !libc::POLLOUT == 0 {
                continue;
            }
            self.inp.reserve(64 << 10);
            let spare = self.inp.spare_capacity_mut();
            // SAFETY: the kernel writes at most what the spare capacity
            // holds, and `n` bytes of it are initialised when it returns.
            let n = unsafe {
                let n = libc::recv(p.fd, spare.as_mut_ptr().cast(), spare.len(), 0);
                self.inp.set_len(self.inp.len() + n.max(0) as usize);
                n
            };
            if n < 0 {
                let e = io::Error::last_os_error();
                assert!(e.kind() == ErrorKind::WouldBlock, "reading: {e}");
            }
            assert!(n != 0, "the server closed a connection");
            while self.answer() {}
        }
    }

    /// Ask for what `next` says, from its 0th to the first `None`.
    fn run(&mut self, next: impl Fn(&mut Rng, usize) -> Option<Op>) {
        let mut i = 0;
        loop {
            while self.sent.len() < PIPELINE && self.out.len() < QUEUED {
                let op = match self.missed.pop() {
                    Some((k, len)) => Some(Op::Set(k, len, 0)),
                    None => next(&mut self.rng, i).inspect(|_| i += 1),
                };
                let Some(op) = op else { break };
                self.ask(op);
            }
            if self.sent.is_empty() {
                return;
            }
            self.exchange();
        }
    }
}

/// `lo` to `hi`, both included, each as likely.
fn even(r: &mut Rng, lo: usize, hi: usize) -> usize {
    lo + r.below(hi - lo + 1) as usize
}

/// `lo` to `hi`, each doubling as likely: many short ones, and most of the
/// bytes in a few long ones.
fn log(r: &mut Rng, lo: usize, hi: usize) -> usize {
    let u = (r.next() >> 11) as f64 / (1u64 << 53) as f64;
    (lo as f64 * (hi as f64 / lo as f64).powf(u)) as usize
}

/// The mean of [`log`].
fn log_mean(lo: usize, hi: usize) -> usize {
    ((hi - lo) as f64 / (hi as f64 / lo as f64).ln()) as usize
}

struct Suite<'a> {
    o: &'a Opts,
    noise: &'a [u8],
    clients: Vec<Client<'a>>,
}

const PATTERNS: [&str; 11] = [
    "sizes", "flip", "drift", "holes", "expire", "hot", "scan", "once", "rude", "stuck", "storm",
];

impl Suite<'_> {
    fn run(&mut self, pattern: &str) {
        match pattern {
            "sizes" => self.sizes(),
            "flip" => self.flip(),
            "drift" => self.drift(),
            "holes" => self.holes(),
            "expire" => self.expire(),
            "hot" => self.hot(),
            "scan" => self.scan(),
            "once" => self.once(),
            "rude" => self.rude(),
            "stuck" => self.stuck(),
            "storm" => self.storm(),
            _ => panic!("no pattern {pattern}"),
        }
    }

    /// Entries of `mean` bytes per connection that would fill the cache, or
    /// a little less.
    fn fit(&self, mean: usize) -> usize {
        // Key and header come to some 80 bytes.
        ((self.o.limit << 20) / (mean + 80) / self.clients.len()).max(1)
    }

    /// Requests per connection to write the cache `times` over.
    fn fills(&self, times: f64, mean: usize) -> usize {
        (self.fit(mean) as f64 * times * self.o.scale).ceil() as usize
    }

    /// All connections at once: `next` is told which one it is asked by and
    /// how many requests that has made.
    fn all(&mut self, next: impl Fn(&mut Rng, usize, usize) -> Option<Op> + Sync) {
        std::thread::scope(|s| {
            for c in &mut self.clients {
                let (next, id) = (&next, c.id);
                s.spawn(move || c.run(|r, i| next(r, id, i)));
            }
        });
    }

    fn delete_all(&mut self) {
        std::thread::scope(|s| {
            for c in &mut self.clients {
                s.spawn(|| {
                    let (n, first) = (c.have.len(), c.id == 0);
                    c.run(|_, i| (i < n).then_some(Op::Del(i as u32)));
                    c.have = Vec::new();
                    if first {
                        c.run(|_, i| (i < 8).then_some(Op::Del(SHARED | i as u32)));
                    }
                });
            }
        });
    }

    /// Any size from a byte to a megabyte, on keys that change size with
    /// every write.
    fn sizes(&mut self) {
        let mean = log_mean(1, MAX);
        let (keys, n) = (4 * self.fit(mean), self.fills(32.0, mean));
        self.all(|r, _, i| {
            let k = r.below(keys);
            (i < n).then(|| match r.below(100) {
                0..50 => Op::Set(k, log(r, 1, MAX), 0),
                50..55 => Op::Del(k),
                _ => Op::Get(k),
            })
        });
    }

    /// Full of the smallest values, then of the largest, and back, more than
    /// once: memory and index are always laid out for the other kind. How far
    /// a server goes over its limit differs from one flip to the next.
    fn flip(&mut self) {
        let small = self.fit(16);
        let (tiny, huge) = (self.fills(1.0, 16), self.fills(8.0, MAX / 2));
        let large = 2 * self.fit(MAX / 2);
        for large_ones in [false, true, false, true, false, true, false] {
            self.all(|r, _, i| match large_ones {
                false => (i < tiny).then(|| Op::Set((i % small) as u32, even(r, 1, 32), 0)),
                true => (i < huge).then(|| {
                    let k = small as u32 + r.below(large);
                    match r.below(4) {
                        0 => Op::Get(k),
                        _ => Op::Set(k, even(r, 64 << 10, MAX), 0),
                    }
                }),
            });
        }
    }

    /// Lengths that creep up and down again: no chunk that is freed fits what
    /// comes next.
    fn drift(&mut self) {
        let (keys, n) = (2 * self.fit(2000), self.fills(16.0, 2000));
        self.all(|r, _, i| {
            let k = r.below(keys);
            // Up and down, twice.
            let at = (i as f64 / n as f64 * 4.0) % 2.0;
            let len = 16 + ((1.0 - (at - 1.0).abs()) * 4000.0) as usize;
            (i < n).then(|| match r.below(4) {
                0 => Op::Get(k),
                _ => Op::Set(k, even(r, len, len + len / 8), 0),
            })
        });
    }

    /// Every 16th entry stays and is kept in use, the others go, and what
    /// comes next fits none of the holes they leave.
    fn holes(&mut self) {
        let mut first = 0;
        for (lo, hi) in [(100, 400), (3000, 8000), (500, 1500), (20_000, 60_000)] {
            let mean = (lo + hi) / 2;
            let n = self.fit(mean);
            self.all(|r, _, i| {
                // One in two reads what is left of the last lengths.
                let old = first > 0 && i % 2 == 0;
                (i < 2 * n).then(|| match old {
                    true => Op::Get(r.below(first / 16) * 16),
                    false => Op::Set((first + i / 2) as u32, even(r, lo, hi), 0),
                })
            });
            self.all(|_, _, i| {
                let k = first + i + i / 15 + 1;
                (k < first + n).then_some(Op::Del(k as u32))
            });
            first = (first + n).next_multiple_of(16);
        }
    }

    /// Everything expires at once with nobody left to ask for it, and the
    /// next writes come into a cache full of what is dead.
    fn expire(&mut self) {
        let n = self.fills(3.0, log_mean(1, 16 << 10));
        let write = |first: usize| {
            move |r: &mut Rng, _: usize, i: usize| {
                (i < n).then(|| Op::Set((first + i) as u32, log(r, 1, 16 << 10), 1))
            }
        };
        self.all(write(0));
        // A second to live, and memcached counts whole ones.
        sleep(Duration::from_millis(2100));
        self.all(|r, _, i| (i < 100).then(|| Op::Get(r.below(n))));
        for c in &mut self.clients {
            c.t.wrong += c.t.hits;
        }
        self.all(write(n));
    }

    /// Everybody writes and reads the same four keys.
    fn hot(&mut self) {
        let n = (1500.0 * self.o.scale) as usize;
        self.all(|r, _, i| {
            let k = SHARED | r.below(4);
            (i < n).then(|| match r.below(2) {
                0 => Op::Get(k),
                _ => Op::Set(k, log(r, 1, 256 << 10), 0),
            })
        });
    }

    /// A cycle a quarter longer than the cache, read in order and filled
    /// where it misses: least recently used is next.
    fn scan(&mut self) {
        let (keys, n) = (self.fit(600) * 5 / 4, self.fills(6.0, 600));
        self.all(|_, _, i| {
            let k = i % keys;
            (i < n).then(|| Op::Through(k as u32, 200 + mix(k as u64) as usize % 800))
        });
    }

    /// Nothing is ever asked for again.
    fn once(&mut self) {
        let n = self.fills(4.0, 512);
        self.all(|r, _, i| (i < n).then(|| Op::Set(i as u32, even(r, 1, 1024), 0)));
    }

    /// Two in three connections misbehave beside the rest: they announce a
    /// megabyte and send part of it, ask for 64 of them and read none, or
    /// hang up in the middle of a request, again and again.
    fn rude(&mut self) {
        let (o, noise) = (self.o, self.noise);
        let n = 2 * self.clients.len();
        self.beside(|| {
            std::thread::scope(|s| {
                for t in 0..n {
                    s.spawn(move || misbehave(o, noise, t));
                }
            });
        });
        self.never_came(100, n);
    }

    /// Clients stop near the end of a megabyte each and stay like that, as many
    /// as make half the limit of what they announced. (A server that refuses
    /// nobody has to go over its limit if they come to more than all of it.)
    fn stuck(&mut self) {
        let (o, noise) = (self.o, self.noise);
        let sent = MAX / 10 * 9;
        let n = ((o.limit << 20) / 2 / MAX).min(800);
        self.beside(|| {
            let mut out = BytesMut::new();
            let all: Vec<_> = (0..n)
                .map(|i| {
                    let mut s = connect(o.proto, o.addr);
                    let (k, len) = key(1 << 60 | u64::from(SHARED | (1000 + i as u32)));
                    out.clear();
                    o.proto.set(&mut out, &k[..len], &noise[..MAX], 0);
                    // A server may refuse it and hang up.
                    let _ = s.write_all(&out[..sent]);
                    s
                })
                .collect();
            sleep(Duration::from_secs_f64(1.5 * o.scale));
            drop(all);
        });
        self.never_came(1000, n);
    }

    /// Everybody reads and writes what does not all fit, for as long as `f`
    /// takes.
    fn beside(&mut self, f: impl FnOnce()) {
        let done = AtomicBool::new(false);
        let keys = self.fit(4000);
        std::thread::scope(|s| {
            for c in &mut self.clients {
                let done = &done;
                s.spawn(move || {
                    while !done.load(Relaxed) {
                        c.run(|r, i| {
                            let k = r.below(keys);
                            (i < 200).then(|| match r.below(100) {
                                // What `rude`'s others ask for and do not read
                                // is replaced meanwhile.
                                0 => Op::Set(SHARED | r.below(8), MAX, 0),
                                1..50 => Op::Set(k, log(r, 1, 16 << 10), 0),
                                _ => Op::Get(k),
                            })
                        });
                    }
                });
            }
            f();
            done.store(true, Relaxed);
        });
    }

    /// Of `n` values that did not come whole, from this shared key on, nothing
    /// may be there.
    fn never_came(&mut self, first: u32, n: usize) {
        let c = &mut self.clients[0];
        let before = c.t.hits;
        c.run(|_, i| (i < n).then(|| Op::Get(SHARED | (first + i as u32))));
        c.t.wrong += c.t.hits - before;
    }

    /// Several of the above at once, each on connections of its own.
    fn storm(&mut self) {
        let until = Instant::now() + Duration::from_secs_f64(2.0 * self.o.scale);
        let keys = self.fit(2000);
        self.all(|r, id, i| {
            let k = r.below(keys);
            (Instant::now() < until).then(|| match (id % 6, r.below(2)) {
                (0, 0) => Op::Set(k, log(r, 1, MAX), 0),
                (1, 0) => Op::Set(SHARED | (k % 4), log(r, 1, 256 << 10), 0),
                (1, _) => Op::Get(SHARED | (k % 4)),
                (2, 0) => Op::Set(k, even(r, 1, 32), 0),
                (3, 0) => Op::Set(k, log(r, 1, 4096), 1),
                (4, _) => Op::Through((i % keys) as u32, 200 + i % keys % 800),
                (5, 0) => Op::Del(k),
                (5, _) => Op::Set(k, 16 + i / 64 % 4000, 0),
                _ => Op::Get(k),
            })
        });
    }

    /// MiB of plain values that can be read back after three times what fits
    /// was written: the most of a few tries, or the first that comes to
    /// `enough`. A server may take some seconds to make room for them.
    fn holds(&mut self, enough: f64, tries: usize) -> f64 {
        let n = 3 * self.fit(1000);
        let mut most = 0.0;
        for _ in 0..tries {
            self.all(|r, _, i| (i < n).then(|| Op::Set(i as u32, even(r, 200, 1800), 0)));
            self.take();
            self.all(|_, _, i| (i < n).then_some(Op::Get(i as u32)));
            most = f64::max(most, self.take().bytes as f64 / (1 << 20) as f64);
            if most >= enough {
                break;
            }
        }
        self.delete_all();
        self.take();
        most
    }

    /// What was counted since the last time.
    fn take(&mut self) -> Tally {
        self.clients.iter_mut().fold(Tally::default(), |a, c| {
            let t = std::mem::take(&mut c.t);
            Tally {
                reqs: a.reqs + t.reqs,
                bytes: a.bytes + t.bytes,
                gets: a.gets + t.gets,
                hits: a.hits + t.hits,
                refused: a.refused + t.refused,
                wrong: a.wrong + t.wrong,
            }
        })
    }
}

/// One of `rude`'s connections, and the next, and the next.
fn misbehave(o: &Opts, noise: &[u8], t: usize) {
    let mut r = Rng(mix(t as u64 + 1000));
    let hold = Duration::from_millis(200);
    let mut out = BytesMut::new();
    for round in 0..(6.0 * o.scale).ceil() as usize {
        out.clear();
        let (k, n) = key(1 << 60 | u64::from(SHARED | (100 + t as u32)));
        match (t + round) % 3 {
            0 => {
                let mut s = connect(o.proto, o.addr);
                o.proto.set(&mut out, &k[..n], &noise[..MAX], 0);
                // Which the server may well end first.
                let _ = s.write_all(&out[..even(&mut r, 300, MAX)]);
                sleep(hold);
            }
            1 => {
                let mut s = connect(o.proto, o.addr);
                for _ in 0..64 {
                    let (k, n) = key(1 << 60 | u64::from(SHARED | r.below(8)));
                    o.proto.get(&mut out, [&k[..n]].into_iter());
                }
                let _ = s.write_all(&out);
                sleep(hold);
            }
            _ => {
                let until = Instant::now() + hold;
                o.proto.set(&mut out, &k[..n], &noise[..1000], 0);
                while Instant::now() < until {
                    let mut s = connect(o.proto, o.addr);
                    let _ = s.write_all(&out[..even(&mut r, 0, 1000)]);
                }
            }
        }
    }
}

/// What the threads that look on write down.
#[derive(Default)]
struct Seen {
    /// Resident memory, in MiB.
    rss: Mutex<Vec<f64>>,
    /// How long one small SET and GET took, in ms.
    probe: Mutex<Vec<f64>>,
    /// Nobody asks for anything: what the server does it does by itself.
    quiet: AtomicBool,
    done: AtomicBool,
}

impl Seen {
    fn watch(&self, pid: u32) {
        while !self.done.load(Relaxed) {
            self.rss.lock().unwrap().push(resident(pid));
            sleep(Duration::from_millis(1));
        }
    }

    /// A client that asks for little, at most 500 times a second: what
    /// everybody else's traffic does to it.
    fn probe(&self, mut c: Client) {
        // First in line for a CPU, if this user may be: the wait is to be the
        // server's.
        // SAFETY: takes no pointers.
        unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, -20) };
        let every = Duration::from_millis(2);
        while !self.done.load(Relaxed) {
            sleep(every);
            if self.quiet.load(Relaxed) {
                continue;
            }
            let start = Instant::now();
            c.run(|_, i| [Op::Set(0, 100, 0), Op::Get(0)].get(i).copied());
            let ms = start.elapsed().as_secs_f64() * 1e3;
            self.probe.lock().unwrap().push(ms);
        }
        assert_eq!(c.t.wrong, 0, "wrong answers to the probe");
    }

    /// Leave the server alone until it is within `enough` MiB, for
    /// [`PATIENCE`] at most, or if there is no such number until its memory
    /// stands still. (Not in both cases: oxicache gives memory back in steps,
    /// with a second and more between them.)
    fn settle(&self, pid: u32, enough: Option<f64>) -> Rest {
        self.quiet.store(true, Relaxed);
        let start = Instant::now();
        let mut last = [f64::MAX; 5];
        let mut idle = 0.0;
        let rest = loop {
            last.rotate_left(1);
            last[4] = resident(pid);
            let done = match enough {
                Some(m) => last[4] <= m,
                None => last.iter().all(|m| (m - last[4]).abs() < 0.5),
            };
            let secs = start.elapsed().as_secs_f64();
            if done || start.elapsed() > PATIENCE {
                break Rest {
                    secs,
                    rss: last[4],
                    idle,
                };
            }
            let (now, before) = (Instant::now(), ran(pid));
            sleep(Duration::from_millis(250));
            idle = (ran(pid) - before) as f64 / now.elapsed().as_nanos() as f64;
        };
        self.quiet.store(false, Relaxed);
        rest
    }
}

/// How a server that was left alone came to rest.
struct Rest {
    secs: f64,
    /// MiB resident then.
    rss: f64,
    /// CPUs it took just before, with nothing to do.
    idle: f64,
}

/// What a server must keep to. The limit on memory is oxicache's own promise
/// (under Memory in the chart's README).
struct Verdict {
    /// MiB it had when it started.
    base: f64,
    limit: f64,
    failed: bool,
}

impl Verdict {
    /// MiB a server may have at any moment, under load as at rest: its limit,
    /// what it took to start, and a few more.
    fn within(&self) -> f64 {
        self.base + self.limit + (self.limit / 64.0).max(4.0)
    }

    fn fail(&mut self, what: std::fmt::Arguments) {
        println!("FAIL {what}");
        self.failed = true;
    }

    /// `full` is how it came to rest after the load, `empty` once everything
    /// was deleted.
    /// `wait` is the longest a client that asks for little had to, in ms.
    fn pattern(&mut self, name: &str, t: &Tally, wait: f64, peak: f64, full: &Rest, empty: &Rest) {
        if t.wrong > 0 {
            self.fail(format_args!("{name}: {} answers were wrong", t.wrong));
        }
        if wait > WAIT {
            self.fail(format_args!(
                "{name}: a small request took {wait:.0} ms, over {WAIT:.0}"
            ));
        }
        let within = self.within();
        if peak > within {
            self.fail(format_args!(
                "{name}: {peak:.0} MiB at its peak, over {within:.0}"
            ));
        }
        if full.rss > within {
            self.fail(format_args!(
                "{name}: {:.0} MiB {:.0} s after the load, not back within {within:.0}",
                full.rss, full.secs
            ));
        }
        if empty.idle > 0.05 {
            self.fail(format_args!(
                "{name}: takes {:.2} CPUs with nothing to do",
                empty.idle
            ));
        }
    }

    /// `kept` is what was left after each pattern of a round, in MiB; `new`
    /// and `old` what it held at the start and at the end.
    fn end(&mut self, kept: &[Vec<f64>], new: f64, old: f64) {
        // What leaks in a round is there after every pattern of the next: the
        // median leaves out what one of them had not given back yet.
        let (first, last) = (&kept[0], &kept[kept.len() - 1]);
        let mut grown: Vec<f64> = last.iter().zip(first).map(|(l, f)| l - f).collect();
        grown.sort_by(f64::total_cmp);
        let grown = grown[grown.len() / 2];
        println!("end new={new:.1} old={old:.1} grown={grown:.1}");
        if grown > self.limit / 8.0 {
            self.fail(format_args!(
                "leak: with nothing in it, it kept {grown:.0} MiB more in the last round than in the first"
            ));
        }
        // Not all of it: what its threads and connections keep once they have
        // been busy is in its limit too. That is some MiB, however large the
        // cache (oxicache loses 7 to 12, most of it in holes in glibc's heap).
        if new - old > (new / 10.0).max(16.0) {
            self.fail(format_args!(
                "wear: it holds {old:.0} MiB of values, and held {new:.0} when it was new"
            ));
        }
    }
}

fn main() {
    // Any thread's: a server that drops or refuses requests has no result.
    std::panic::set_hook(Box::new(|p| {
        eprintln!("{p}");
        let why = p.payload_as_str().unwrap_or("panicked");
        println!("FAIL stopped: {why}");
        std::process::exit(1);
    }));
    let o = &Opts::parse();
    let mut patterns: Vec<_> = o.patterns.iter().map(String::as_str).collect();
    if patterns.is_empty() {
        patterns = PATTERNS.to_vec();
    }
    let mut r = Rng(1);
    let noise: Vec<u8> = (0..NOISE).map(|_| (r.next() >> 32) as u8).collect();
    let base = resident(o.pid);
    let mut suite = Suite {
        o,
        noise: &noise,
        clients: (0..o.conns).map(|i| Client::new(o, &noise, i)).collect(),
    };
    let seen = &Seen::default();
    std::thread::scope(|s| {
        s.spawn(|| seen.watch(o.pid));
        let probe = Client::new(o, &noise, o.conns);
        s.spawn(|| seen.probe(probe));
        let new = suite.holds(f64::MAX, 3);
        let mut verdict = Verdict {
            base,
            limit: o.limit as f64,
            failed: false,
        };
        let mut kept = Vec::new();
        for round in 1..=o.rounds {
            let mut left = Vec::new();
            for name in &patterns {
                seen.rss.lock().unwrap().clear();
                seen.probe.lock().unwrap().clear();
                let (start, before) = (Instant::now(), ran(o.pid));
                suite.run(name);
                let (secs, used) = (start.elapsed().as_secs_f64(), ran(o.pid) - before);
                let t = suite.take();
                let full = seen.settle(o.pid, Some(verdict.within()));
                suite.delete_all();
                suite.take();
                let mut lat = std::mem::take(&mut *seen.probe.lock().unwrap());
                let peak = seen.rss.lock().unwrap().iter().copied().fold(0.0, f64::max);
                let empty = seen.settle(o.pid, None);
                lat.sort_by(f64::total_cmp);
                let q = |p: f64| lat[((lat.len() - 1) as f64 * p) as usize];
                println!(
                    "{name} round={round} secs={secs:.2} rps={:.0} mbps={:.0} us={:.2} cores={:.2} \
                     hits={:.3} refused={} wrong={} p50={:.2} p99={:.2} max={:.1} \
                     peak={peak:.0} after={:.0} back_s={:.2} kept={:.1} idle={:.3}",
                    t.reqs as f64 / secs,
                    t.bytes as f64 / 1e6 / secs,
                    used as f64 / 1e3 / t.reqs as f64,
                    used as f64 / 1e9 / secs,
                    t.hits as f64 / t.gets.max(1) as f64,
                    t.refused,
                    t.wrong,
                    q(0.5),
                    q(0.99),
                    q(1.0),
                    full.rss,
                    full.secs,
                    empty.rss,
                    empty.idle,
                );
                verdict.pattern(name, &t, q(1.0), peak, &full, &empty);
                left.push(empty.rss);
            }
            kept.push(left);
        }
        verdict.end(&kept, new, suite.holds(0.95 * new, 10));
        seen.done.store(true, Relaxed);
        if verdict.failed {
            std::process::exit(1);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        /// Answers with what was there before the last SET.
        Old,
        /// Leaves the last byte out.
        Short,
        /// Keeps what is deleted.
        Undeleted,
    }

    /// Enough of memcached for one connection.
    fn serve(l: TcpListener, fault: Fault) {
        let (mut s, _) = l.accept().unwrap();
        s.set_nodelay(true).unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut held: HashMap<String, Vec<Vec<u8>>> = HashMap::new();
        let mut line = String::new();
        while r.read_line(&mut line).unwrap() > 0 {
            let f: Vec<_> = line.split_whitespace().map(String::from).collect();
            line.clear();
            let k = f[1].clone();
            match f[0].as_str() {
                "set" => {
                    let mut v = vec![0; f[4].parse::<usize>().unwrap() + 2];
                    r.read_exact(&mut v).unwrap();
                    v.truncate(v.len() - 2);
                    held.entry(k).or_default().push(v);
                    s.write_all(b"STORED\r\n").unwrap();
                }
                "get" => {
                    let back = if fault == Fault::Old { 2 } else { 1 };
                    if let Some(v) = held.get(&k) {
                        let v = &v[v.len().saturating_sub(back)];
                        let v = &v[..v.len() - usize::from(fault == Fault::Short)];
                        let head = format!("VALUE {k} 0 {}\r\n", v.len());
                        s.write_all(&[head.as_bytes(), v, b"\r\n"].concat())
                            .unwrap();
                    }
                    s.write_all(b"END\r\n").unwrap();
                }
                _ if fault != Fault::Undeleted && held.remove(&k).is_none() => {
                    s.write_all(b"NOT_FOUND\r\n").unwrap();
                }
                _ => s.write_all(b"DELETED\r\n").unwrap(),
            }
        }
    }

    #[test]
    fn wrong_answers_are_noticed() {
        let mut r = Rng(1);
        let noise: Vec<u8> = (0..NOISE).map(|_| (r.next() >> 32) as u8).collect();
        for fault in [Fault::None, Fault::Old, Fault::Short, Fault::Undeleted] {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap().to_string();
            let o = Opts::parse_from(["hard", "mc", &addr, "--pid", "0", "--limit", "1"]);
            std::thread::scope(|s| {
                s.spawn(|| serve(l, fault));
                let mut c = Client::new(&o, &noise, 0);
                c.run(|r, i| {
                    let k = r.below(20);
                    (i < 2000).then(|| match r.below(4) {
                        0 => Op::Get(k),
                        1 => Op::Through(k, 300),
                        2 => Op::Del(k),
                        _ => Op::Set(k, log(r, 1, 20_000), 0),
                    })
                });
                assert_eq!(c.t.wrong > 0, fault != Fault::None);
                assert!(c.t.reqs >= 2000 && c.t.hits > 0);
            });
        }
    }

    #[test]
    fn keys_and_lengths() {
        let mut seen = HashSet::new();
        let shared = (0..200).map(|k| 1 << 60 | u64::from(SHARED | k));
        for id in (0..20_000).chain(shared) {
            let (k, n) = key(id);
            // memcached takes no longer ones.
            assert!((16..=250).contains(&n));
            assert!(k[..n].iter().all(u8::is_ascii_graphic));
            assert!(seen.insert(k[..n].to_vec()));
        }
        let mut r = Rng(1);
        let lens: Vec<_> = (0..100_000).map(|_| log(&mut r, 1, MAX)).collect();
        assert!(lens.iter().all(|l| (1..=MAX).contains(l)));
        let mean = lens.iter().sum::<usize>() / lens.len();
        assert!(mean.abs_diff(log_mean(1, MAX)) < 2000, "{mean}");
    }

    #[test]
    fn verdicts() {
        let new = || Verdict {
            base: 4.0,
            limit: 128.0,
            failed: false,
        };
        let failed = |wrong, wait, peak, rss, idle| {
            let mut v = new();
            let t = Tally {
                wrong,
                ..Tally::default()
            };
            let rest = Rest {
                secs: 1.0,
                rss,
                idle,
            };
            v.pattern("p", &t, wait, peak, &rest, &rest);
            v.failed
        };
        assert!(!failed(0, 400.0, 135.0, 135.0, 0.01));
        assert!(failed(1, 400.0, 135.0, 135.0, 0.01));
        assert!(failed(0, 600.0, 135.0, 135.0, 0.01));
        assert!(failed(0, 400.0, 137.0, 135.0, 0.01));
        assert!(failed(0, 400.0, 135.0, 137.0, 0.01));
        assert!(failed(0, 400.0, 135.0, 135.0, 0.5));
        let failed = |last: [f64; 3], old| {
            let mut v = new();
            v.end(&[vec![20.0, 25.0, 30.0], last.to_vec()], 100.0, old);
            v.failed
        };
        assert!(!failed([21.0, 60.0, 29.0], 85.0));
        assert!(failed([40.0, 45.0, 50.0], 85.0));
        assert!(failed([21.0, 25.0, 29.0], 83.0));
    }
}
