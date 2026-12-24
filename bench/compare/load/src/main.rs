//! One load generator for every server compared: the same keys, values,
//! connections, pipelines and packets, whatever the protocol, so that what
//! differs between two runs is the server (and what its protocol costs).
//!
//! Closed loop (the default): a connection sends `--pipeline` requests in
//! one write, waits for all their answers, and sends the next ones. That
//! finds the most a server does. Open loop (`--rate`): requests are due at
//! a fixed rate whatever the server does, and latency is taken from when a
//! request was due, so a stall counts for every request it held up.
//!
//! The server's CPU time, the machine's, and the server's memory are read
//! at both ends of the measured window, by this process, so that they cover
//! the same requests as the count.

mod proto;

use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use clap::Parser;
use hdrhistogram::Histogram;
use oxicache_wire::Status;
use proto::{Proto, Stop};

#[derive(Parser, Clone)]
struct Opts {
    proto: Proto,
    addr: SocketAddr,
    /// The server's process, for its CPU time and memory.
    #[arg(long)]
    pid: u32,
    #[arg(long, default_value_t = 64)]
    conns: usize,
    /// Requests a connection sends at once.
    #[arg(long, default_value_t = 1)]
    pipeline: usize,
    /// Keys per GET.
    #[arg(long, default_value_t = 1)]
    batch: usize,
    #[arg(long, default_value_t = 4)]
    threads: usize,
    #[arg(long, default_value_t = 400_000)]
    keys: usize,
    #[arg(long, default_value_t = 256)]
    value: usize,
    /// Percent of requests that are SETs.
    #[arg(long, default_value_t = 0)]
    writes: u32,
    /// Key popularity: Zipf with this exponent; 0 is uniform.
    #[arg(long, default_value_t = 0.0)]
    zipf: f64,
    /// Requests per second, all connections together; 0 is as many as the
    /// server answers.
    #[arg(long, default_value_t = 0)]
    rate: u64,
    #[arg(long, default_value_t = 1.0)]
    warmup: f64,
    #[arg(long, default_value_t = 4.0)]
    secs: f64,
    /// What the keys drawn go by: two runs of one seed ask for the same.
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Store every key once, in order, and exit.
    #[arg(long)]
    fill: bool,
}

/// Zipf draws are made ahead: finding one's rank is slow. A run may go round
/// them more than once, which a cache that does not hold every key would see
/// as popularity, so uniform keys are drawn as they are asked for.
const DRAWS: usize = 1 << 22;
const KEY_LEN: usize = 14;

const WARM: u8 = 0;
const MEASURE: u8 = 1;
const STOP: u8 = 2;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// One of `n`, each as likely.
    fn below(&mut self, n: usize) -> u32 {
        (((self.next() >> 32) * n as u64) >> 32) as u32
    }
}

fn draws(o: &Opts) -> Vec<u32> {
    let mut r = Rng(0x9E37_79B9_7F4A_7C15);
    let mut cdf = Vec::with_capacity(o.keys);
    let mut sum = 0.0;
    for i in 1..=o.keys {
        sum += (i as f64).powf(-o.zipf);
        cdf.push(sum);
    }
    (0..DRAWS)
        .map(|_| {
            let u = (r.next() >> 11) as f64 / (1u64 << 53) as f64 * sum;
            let rank = cdf.partition_point(|&c| c < u).min(o.keys - 1);
            // Popular keys are spread over the key space, not next to each
            // other in the order they were stored.
            (rank as u64 * 2_654_435_761 % o.keys as u64) as u32
        })
        .collect()
}

struct Shared<'a> {
    o: &'a Opts,
    keys: Vec<u8>,
    draws: Vec<u32>,
    value: Vec<u8>,
    phase: AtomicU8,
}

impl Shared<'_> {
    fn key(&self, i: u32) -> &[u8] {
        &self.keys[i as usize * KEY_LEN..][..KEY_LEN]
    }
}

struct Conn {
    s: TcpStream,
    out: BytesMut,
    inp: BytesMut,
    /// Sent and not answered, oldest first: whether each is a write, and
    /// when it was sent (or, at a fixed rate, due).
    sent: std::collections::VecDeque<(bool, Instant)>,
    at: usize,
    writable: bool,
}

struct Tally {
    reqs: u64,
    gets: u64,
    hits: u64,
    refused: u64,
    lat: Histogram<u64>,
}

struct Epoll(i32);

impl Epoll {
    fn new() -> Self {
        // SAFETY: takes no pointers.
        let fd = unsafe { libc::epoll_create1(0) };
        assert!(fd >= 0, "epoll_create1: {}", io::Error::last_os_error());
        Self(fd)
    }

    fn set(&self, op: i32, fd: i32, token: usize, write: bool) {
        let mut ev = libc::epoll_event {
            events: (libc::EPOLLIN | if write { libc::EPOLLOUT } else { 0 }) as u32,
            u64: token as u64,
        };
        // SAFETY: `ev` outlives the call.
        let r = unsafe { libc::epoll_ctl(self.0, op, fd, &mut ev) };
        assert!(r == 0, "epoll_ctl: {}", io::Error::last_os_error());
    }

    fn wait(&self, evs: &mut [libc::epoll_event], timeout: Duration) -> usize {
        let ts = libc::timespec {
            tv_sec: timeout.as_secs() as i64,
            tv_nsec: i64::from(timeout.subsec_nanos()),
        };
        // SAFETY: `evs` and `ts` outlive the call, and its length is given.
        let n = unsafe {
            libc::epoll_pwait2(
                self.0,
                evs.as_mut_ptr(),
                evs.len() as i32,
                &ts,
                std::ptr::null(),
            )
        };
        n.max(0) as usize
    }
}

impl Conn {
    fn open(o: &Opts, at: usize) -> Self {
        let mut s = TcpStream::connect(o.addr).expect("connecting to the server");
        s.set_nodelay(true).unwrap();
        let mut out = BytesMut::with_capacity(1 << 16);
        for _ in 0..o.proto.hello(&mut out) {
            s.write_all(&out).unwrap();
            let mut b = [0; oxicache_wire::HEADER_LEN];
            s.read_exact(&mut b).unwrap();
            let (status, len) = oxicache_wire::decode_header(&b);
            assert_eq!(status, Status::Ok as u8, "the server refused the token");
            // Who the server is.
            s.read_exact(&mut vec![0; len]).unwrap();
        }
        out.clear();
        s.set_nonblocking(true).unwrap();
        Self {
            s,
            out,
            inp: BytesMut::with_capacity(1 << 16),
            sent: Default::default(),
            at,
            writable: true,
        }
    }

    /// Queue one request.
    fn ask(&mut self, sh: &Shared, rng: &mut Rng, when: Instant) {
        let o = sh.o;
        let write = o.writes > 0 && rng.below(100) < o.writes;
        let at = self.at;
        self.at += if write { 1 } else { o.batch };
        let mut draw = |i: usize| {
            sh.key(if o.zipf == 0.0 {
                rng.below(o.keys)
            } else {
                sh.draws[(at + i) % DRAWS]
            })
        };
        if write {
            o.proto.set(&mut self.out, draw(0), &sh.value);
        } else {
            o.proto.get(&mut self.out, (0..o.batch).map(draw));
        }
        self.sent.push_back((write, when));
    }

    fn flush(&mut self) {
        while !self.out.is_empty() {
            match self.s.write(&self.out) {
                Ok(n) => self.out.advance(n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    self.writable = false;
                    return;
                }
                Err(e) => panic!("writing to the server: {e}"),
            }
        }
        self.writable = true;
    }

    /// Read what has arrived and hand each answer to `f`.
    fn answers(&mut self, o: &Opts, mut f: impl FnMut(bool, proto::Answer, Instant)) {
        loop {
            self.inp.reserve(1 << 16);
            let spare = self.inp.spare_capacity_mut();
            let room = spare.len();
            // SAFETY: the kernel writes at most `room` bytes into the spare
            // capacity, and `n` of them are initialised when it returns.
            let n = unsafe {
                let n = libc::recv(self.s.as_raw_fd(), spare.as_mut_ptr().cast(), room, 0);
                if n > 0 {
                    self.inp.set_len(self.inp.len() + n as usize);
                }
                n
            };
            if n < 0 {
                let e = io::Error::last_os_error();
                assert!(e.kind() == ErrorKind::WouldBlock, "reading: {e}");
                return;
            }
            assert!(n > 0, "the server closed a connection");
            while let Some(&(write, when)) = self.sent.front() {
                match o.proto.answer(&self.inp, write, o.batch) {
                    Ok(a) => {
                        self.inp.advance(a.len);
                        self.sent.pop_front();
                        f(write, a, when);
                    }
                    Err(Stop::More) => break,
                    Err(Stop::Bad(e)) => panic!("the server answered: {e}"),
                }
            }
            if (n as usize) < room {
                return;
            }
        }
    }
}

fn worker(sh: &Shared, thread: usize) -> Tally {
    let o = sh.o;
    let ep = Epoll::new();
    // SAFETY: takes no pointers. Timeouts to the microsecond, not to 50.
    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1000) };
    let seed = o.seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut rng = Rng(0xD1B5_4A32_D192_ED03 ^ (thread as u64 + 1) ^ seed);
    let mut conns: Vec<Conn> = (thread..o.conns)
        .step_by(o.threads)
        .map(|c| Conn::open(o, (c * 1_000_003 + (seed >> 40) as usize) % DRAWS))
        .collect();
    for (i, c) in conns.iter().enumerate() {
        ep.set(libc::EPOLL_CTL_ADD, c.s.as_raw_fd(), i, false);
    }
    let mut t = Tally {
        reqs: 0,
        gets: 0,
        hits: 0,
        refused: 0,
        lat: Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap(),
    };
    let every = (o.rate > 0).then(|| Duration::from_secs_f64(o.threads as f64 / o.rate as f64));
    let mut due = Instant::now();
    if let Some(every) = every {
        due += every * thread as u32 / o.threads as u32;
    } else {
        for c in &mut conns {
            for _ in 0..o.pipeline {
                c.ask(sh, &mut rng, due);
            }
            c.flush();
        }
    }
    let mut turn = 0;
    // SAFETY: plain data, for which zeroes are a value.
    let mut evs: Vec<libc::epoll_event> = vec![unsafe { std::mem::zeroed() }; 256];
    loop {
        let mut timeout = Duration::from_millis(50);
        if let Some(every) = every {
            let now = Instant::now();
            while due <= now {
                let c = &mut conns[turn];
                c.ask(sh, &mut rng, due);
                c.flush();
                if !c.writable {
                    ep.set(libc::EPOLL_CTL_MOD, c.s.as_raw_fd(), turn, true);
                }
                turn = (turn + 1) % conns.len();
                due += every;
            }
            timeout = timeout.min(due - now);
        }
        let n = ep.wait(&mut evs, timeout);
        let phase = sh.phase.load(Relaxed);
        if phase == STOP {
            return t;
        }
        for ev in &evs[..n] {
            let i = ev.u64 as usize;
            let c = &mut conns[i];
            let was = c.writable;
            if ev.events & libc::EPOLLOUT as u32 != 0 {
                c.flush();
            }
            if ev.events & !(libc::EPOLLOUT as u32) != 0 {
                let now = Instant::now();
                c.answers(o, |write, a, when| {
                    if phase == MEASURE {
                        t.reqs += 1;
                        t.refused += u64::from(a.refused);
                        if !write {
                            t.gets += o.batch as u64;
                            t.hits += u64::from(a.hits);
                        }
                        let ns = now.saturating_duration_since(when).as_nanos() as u64;
                        t.lat.saturating_record(ns);
                    }
                });
                if every.is_none() && c.sent.is_empty() {
                    let now = Instant::now();
                    for _ in 0..o.pipeline {
                        c.ask(sh, &mut rng, now);
                    }
                    c.flush();
                }
            }
            if c.writable != was || !c.writable {
                ep.set(libc::EPOLL_CTL_MOD, c.s.as_raw_fd(), i, !c.writable);
            }
        }
    }
}

/// Every key once, over one connection.
fn fill(sh: &Shared) {
    let o = sh.o;
    let mut c = Conn::open(o, 0);
    c.s.set_nonblocking(false).unwrap();
    let now = Instant::now();
    for from in (0..o.keys).step_by(64) {
        for i in from..(from + 64).min(o.keys) {
            o.proto.set(&mut c.out, sh.key(i as u32), &sh.value);
            c.sent.push_back((true, now));
        }
        c.s.write_all(&c.out).unwrap();
        c.out.clear();
        while let Some(&(write, _)) = c.sent.front() {
            match o.proto.answer(&c.inp, write, 1) {
                Ok(a) => {
                    c.inp.advance(a.len);
                    c.sent.pop_front();
                }
                Err(Stop::More) => {
                    let mut b = [0; 4096];
                    let n = c.s.read(&mut b).unwrap();
                    assert!(n > 0, "the server closed the connection");
                    c.inp.extend_from_slice(&b[..n]);
                }
                Err(Stop::Bad(e)) => panic!("the server answered: {e}"),
            }
        }
    }
}

/// Clock ticks of CPU: the server's own (user, system), and what the whole
/// machine was busy.
fn cpu(pid: u32) -> [u64; 3] {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("the server runs");
    // The name, in parentheses, may hold spaces.
    let f: Vec<&str> = stat[stat.rfind(')').unwrap() + 2..].split(' ').collect();
    let all = std::fs::read_to_string("/proc/stat").unwrap();
    let all: Vec<u64> = all
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .skip(1)
        .map(|n| n.parse().unwrap())
        .collect();
    // user nice system idle iowait irq softirq steal
    let busy = all[0] + all[1] + all[2] + all[5] + all[6];
    [f[11].parse().unwrap(), f[12].parse().unwrap(), busy]
}

/// Nanoseconds the server's threads have run, user and system: finer than
/// [`cpu`]'s ticks, for short runs.
fn ran(pid: u32) -> u64 {
    std::fs::read_dir(format!("/proc/{pid}/task"))
        .expect("the server runs")
        .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("schedstat")).ok())
        .map(|s| s.split(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

/// `VmRSS` and `VmHWM`, in MiB.
fn memory(pid: u32) -> [f64; 2] {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).expect("the server runs");
    ["VmRSS:", "VmHWM:"].map(|name| {
        let l = s.lines().find(|l| l.starts_with(name)).unwrap();
        l.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap() / 1024.0
    })
}

fn main() {
    let mut o = Opts::parse();
    o.threads = o.threads.min(o.conns);
    let o = &o;
    let sh = Shared {
        o,
        keys: (0..o.keys)
            .flat_map(|i| format!("bench:{i:08}").into_bytes())
            .collect(),
        draws: if o.fill || o.zipf == 0.0 {
            Vec::new()
        } else {
            draws(o)
        },
        value: vec![b'x'; o.value],
        phase: AtomicU8::new(WARM),
    };
    if o.fill {
        return fill(&sh);
    }
    let (tallies, secs, used, ran) = std::thread::scope(|s| {
        let sh = &sh;
        // If one panics, so does the program: a server that refuses or
        // drops requests has no result.
        let threads: Vec<_> = (0..o.threads)
            .map(|t| {
                s.spawn(move || {
                    std::panic::catch_unwind(|| worker(sh, t))
                        .unwrap_or_else(|_| std::process::exit(1))
                })
            })
            .collect();
        std::thread::sleep(Duration::from_secs_f64(o.warmup));
        let (start, before, ran_before) = (Instant::now(), cpu(o.pid), ran(o.pid));
        sh.phase.store(MEASURE, Relaxed);
        std::thread::sleep(Duration::from_secs_f64(o.secs));
        sh.phase.store(STOP, Relaxed);
        let (secs, after) = (start.elapsed().as_secs_f64(), cpu(o.pid));
        let ran = ran(o.pid) - ran_before;
        let tallies: Vec<Tally> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        (tallies, secs, [0, 1, 2].map(|i| after[i] - before[i]), ran)
    });
    let mut lat = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
    let (mut reqs, mut gets, mut hits, mut refused) = (0, 0, 0, 0);
    for t in &tallies {
        (reqs, gets, hits) = (reqs + t.reqs, gets + t.gets, hits + t.hits);
        refused += t.refused;
        lat.add(&t.lat).unwrap();
    }
    // SAFETY: takes no pointers.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    let us = |ticks: u64| ticks as f64 / hz * 1e6 / reqs as f64;
    let q = |p: f64| lat.value_at_quantile(p) as f64 / 1000.0;
    let [rss, peak] = memory(o.pid);
    println!(
        "rps={:.0} server_us={:.3} user_us={:.3} sys_us={:.3} machine_us={:.3} cores={:.2} busy={:.2} p50={:.1} p99={:.1} p999={:.1} hits={:.4} refused={refused} rss={rss:.0} peak={peak:.0} ran_ns={:.1}",
        reqs as f64 / secs,
        us(used[0] + used[1]),
        us(used[0]),
        us(used[1]),
        us(used[2]),
        (used[0] + used[1]) as f64 / hz / secs,
        used[2] as f64 / hz / secs,
        q(0.5),
        q(0.99),
        q(0.999),
        hits as f64 / (gets as f64).max(1.0),
        ran as f64 / reqs as f64,
    );
}
