//! The engine's write path under eviction, with and without TTLs, in process:
//! one shard, 16 B keys, 100 B values, 8 MiB. The clock is driven by
//! `Cache::advance` (core's `test-util`), so a run does the same work under
//! callgrind as natively. `bench/ab/engine.sh` compares two builds.
//!
//! `enginebench <scenario>` prints one line: ns/op, and the evictions and
//! expiries of the measured part. Scenarios (250k measured writes over 400k
//! keys after 200k of warm-up, unless said):
//!
//! - `notl`: no TTLs.
//! - `longttl`: every write 1 h: nothing expires.
//! - `churn`: TTLs uniform in 1-200 ms, the clock 1 ms on every 100 writes.
//! - `mixed`: every other write without a TTL, the rest 50 ms, same clock.
//! - `resident`: 1M overwrites of 20k resident keys, 1 h TTL: no eviction.
//! - `gets`: 1M GETs over 50k resident keys.
//!
//! And past the caches, where a lookup is its memory misses (2M resident
//! keys in 1 GiB, about 300 MB of entries; 400k measured operations):
//!
//! - `biggets`: GETs one at a time.
//! - `bigwarm`: GETs as the server serves a pipeline: 16 keys warmed with
//!   `Cache::warm`, then looked up in turn under one pin, each value
//!   copied out.
//! - `bigmany`: the same keys through `Cache::get_many`.
//! - `bigbatch`: 512 keys a call.
//! - `bigmiss`: GETs of absent keys, warmed as in `bigwarm`.
//! - `bigsets`: overwrites of the resident keys, no eviction.
//! - `bigevict`: SETs of 4M keys in 256 MiB: most evict.
//! - `evict512`, `evict1k`, `evict1500`, `evict2k`, `evict4k`, `evict16k`:
//!   SETs of values that long, of twice the keys that fit in 512 MiB.
//! - `received`: `varied` with its keys written well before they are read,
//!   as a receive from a socket leaves them.
//! - `evictmany`: `bigevict` in runs of 16 through `Cache::set_many`, as the
//!   server stores a pipeline of SETs.
//! - `midwarm`, `midevict`: `bigwarm` over 500k keys, and `bigevict` over
//!   1M, in 120 MiB, whose slab takes memory in small units: after enough
//!   turns of the background thread to settle.
//! - `drift`: evicting SETs in 64 MiB whose values are 20 to 420 bytes long,
//!   then slowly up to 600 more and back, so that the slab has to turn chunks of
//!   one size into another's; with the background thread's part (spans
//!   emptied, entries moved) in the time measured, every 50k writes.
//! - `evictbatch`: `bigevict` as the server serves a pipeline of SETs: 16
//!   keys warmed with `Cache::prefetch`, then stored with `Cache::set_many`.
//! - `evictpipe`: the same, half of them GETs: SETs next to each other are
//!   stored together, one between GETs with `Cache::set_ex`.
//! - `rare10`, `rare100`, `rare1000`: overwrites of 200k hot keys in a full
//!   256 MiB, but one operation in so many is a SET of a new key, which
//!   evicts: the time of those SETs alone, each the first eviction for a
//!   while. `rareget100` and so on: GETs of the hot keys between them. With
//!   `-all` behind the name, the time of all operations.
//! - `varied`: 90 % GETs and 10 % SETs of 400k keys of 9 to 72 bytes with
//!   values of 1 to 1000, warmed as in `bigwarm`: branches on lengths miss.
//!
//! And threads that share a cache of 4 shards and 256 MiB, 2M keys resident
//! or 4M in turn, [`THREADS`] of them (`$THREADS`), each doing its share of
//! the operations; the time is that of one operation of one thread. They need
//! as many CPUs: `CPU=0-2 iso machine bench/ab/pairs.py -m 30 ...`.
//!
//! - `mtevict`: SETs, most of which evict.
//! - `mtruns`: the same, 16 at a time through `Cache::set_many`.
//! - `mtsizes`: as `mtruns`, the values of each thread 16 bytes longer than
//!   those of the one before it: a size class each, side by side.
//! - `mthot`: overwrites of 20k keys in one shard: all wait for one mutex.
//! - `mtgets`: single GETs, but the last thread SETs.
//!
//! `enginebench <scenario> serve` warms up, then runs a slice of the
//! scenario for every line on stdin (the number of operations) and answers
//! with its ns/op: `bench/ab/pairs.py` alternates two builds that way.
//!
//! Callgrind counts only the `run_*` functions, once warmed up
//! (`--toggle-collect=enginebench::run_* --zero-before=enginebench::measured`).
use oxicache_core::{Cache, Warmed, epoch};
use std::cell::Cell;
use std::hint::black_box;
use std::io::{BufRead, Write};
use std::sync::atomic::{Ordering::SeqCst, fence};
use std::time::Instant;

const CAP: usize = 8 << 20;
const KEYS: u64 = 400_000;
const OPS: u64 = 250_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn key(i: u64) -> [u8; 16] {
    let mut k = [b'k'; 16];
    k[..8].copy_from_slice(&i.to_le_bytes());
    k
}

/// What a write's TTL is and how fast the clock moves.
#[derive(Clone, Copy)]
enum Mode {
    NoTtl,
    LongTtl,
    /// TTLs uniform in 1..=200 ms, clock +1 ms per 100 writes.
    Churn,
    /// Every other write without a TTL, the rest 50 ms; clock +1 ms per 100.
    Mixed,
}

fn ttl(mode: Mode, i: u64, r: u64) -> u64 {
    match mode {
        Mode::NoTtl => 0,
        Mode::LongTtl => 3_600_000,
        Mode::Churn => 1 + r % 200,
        Mode::Mixed => {
            if i.is_multiple_of(2) {
                0
            } else {
                50
            }
        }
    }
}

fn ticks(mode: Mode) -> bool {
    matches!(mode, Mode::Churn | Mode::Mixed)
}

#[inline(always)]
fn sets(c: &Cache, mode: Mode, rng: &mut Rng, ops: u64, val: &[u8]) {
    for i in 0..ops {
        let r = rng.next();
        let k = key(r % KEYS);
        let _ = black_box(c.set_ex(&k, val, ttl(mode, i, r >> 20)));
        if ticks(mode) && i % 100 == 99 {
            c.advance(1);
        }
    }
}

/// Measured: callgrind collects only inside the `run_*` functions.
#[inline(never)]
fn run_sets(c: &Cache, mode: Mode, rng: &mut Rng, ops: u64, val: &[u8]) {
    sets(c, mode, rng, ops, val)
}

#[inline(never)]
fn run_resident(c: &Cache, rng: &mut Rng, ops: u64, val: &[u8]) {
    for _ in 0..ops {
        let k = key(rng.next() % 20_000);
        let _ = black_box(c.set_ex(&k, val, 3_600_000u64));
    }
}

#[inline(never)]
fn run_gets(c: &Cache, rng: &mut Rng, ops: u64) {
    for _ in 0..ops {
        let k = key(rng.next() % 50_000);
        black_box(c.get(&k));
    }
}

const BIG: u64 = 2_000_000;
const BATCH: usize = 16;

#[inline(never)]
fn run_biggets(c: &Cache, rng: &mut Rng, ops: u64) {
    for _ in 0..ops {
        let k = key(rng.next() % BIG);
        let guard = epoch::pin();
        black_box(c.get_in(&k, &guard).map(|e| e.value()[0]));
    }
}

/// Keys from `base` on, [`BATCH`] at a time, as the server serves a
/// pipeline of GETs.
#[inline(never)]
fn run_bigwarm<const FROM: u64, const N: u64>(
    c: &Cache,
    rng: &mut Rng,
    ops: u64,
    out: &mut Vec<u8>,
) {
    for _ in 0..ops / BATCH as u64 {
        let ks: [[u8; 16]; BATCH] = std::array::from_fn(|_| key(FROM + rng.next() % N));
        let refs: [&[u8]; BATCH] = std::array::from_fn(|i| &ks[i][..]);
        let guard = epoch::pin();
        let mut warmed = Warmed::new();
        c.warm(&refs, u32::MAX, 0, &guard, &mut warmed);
        out.clear();
        for k in refs {
            let w = warmed.of(k).expect("a key warmed");
            if let Some(e) = c.get_warm(w, &guard) {
                out.extend_from_slice(&e.value());
            }
        }
        black_box(&out);
    }
}

#[inline(never)]
fn run_bigmany<const N: usize>(c: &Cache, rng: &mut Rng, ops: u64, out: &mut Vec<u8>) {
    for _ in 0..ops.div_ceil(N as u64) {
        let ks: [[u8; 16]; N] = std::array::from_fn(|_| key(rng.next() % BIG));
        out.clear();
        c.get_many(ks.iter().map(|k| &k[..]), |found| {
            for e in found.iter().flatten() {
                out.extend_from_slice(&e.value());
            }
        });
        black_box(&out);
    }
}

#[inline(never)]
fn run_bigsets(c: &Cache, rng: &mut Rng, ops: u64, keys: u64, val: &[u8]) {
    for _ in 0..ops {
        let _ = black_box(c.set_ex(&key(rng.next() % keys), val, 0u64));
    }
}

/// SETs of values of `len` bytes, each from another place in 32 KiB, as
/// they come out of a receive buffer.
#[inline(never)]
fn run_values(c: &Cache, rng: &mut Rng, ops: u64, keys: u64, val: &[u8], len: usize) {
    for i in 0..ops {
        let from = (i as usize * 4133) % (val.len() - len);
        let _ = black_box(c.set_ex(&key(rng.next() % keys), &val[from..from + len], 0u64));
    }
}

#[inline(never)]
fn run_evictmany(c: &Cache, rng: &mut Rng, ops: u64, val: &[u8]) {
    for _ in 0..ops / BATCH as u64 {
        let ks: [[u8; 16]; BATCH] = std::array::from_fn(|_| key(rng.next() % (2 * BIG)));
        let _ = black_box(c.set_many(ks.iter().map(|k| (&k[..], val, 0u64))));
    }
}

/// Writes between two turns of the background thread's work in `drift`, and
/// writes for the lengths to go up and back down.
const TURN: u64 = 50_000;
const SWING: u64 = 4_000_000;

/// One turn of the background thread's work.
fn turn(c: &Cache) {
    c.rebalance();
    c.relocate();
    for _ in 0..3 {
        epoch::pin().flush();
    }
    oxicache_core::flush_thread_cache();
    c.settle();
}

#[inline(never)]
fn run_drift(c: &Cache, rng: &mut Rng, at: &mut u64, ops: u64, val: &[u8]) {
    for _ in 0..ops {
        let phase = *at % SWING;
        let up = phase.min(SWING - phase) * 600 / (SWING / 2);
        let r = rng.next();
        let len = 20 + up + (r >> 40) % 400;
        let _ = black_box(c.set_ex(&key(r % KEYS), &val[..len as usize], 0u64));
        *at += 1;
        c.tidy();
        if at.is_multiple_of(TURN) {
            turn(c);
        }
    }
}

/// Keys, [`BATCH`] at a time, as the server serves a pipeline: `sets` of
/// every 16 are SETs.
#[inline(never)]
fn run_pipe(c: &Cache, rng: &mut Rng, ops: u64, sets: u64, val: &[u8], out: &mut Vec<u8>) {
    for _ in 0..ops / BATCH as u64 {
        let draws: [u64; BATCH] = std::array::from_fn(|_| rng.next());
        let ks: [[u8; 16]; BATCH] = std::array::from_fn(|i| key(draws[i] % (2 * BIG)));
        let refs: [&[u8]; BATCH] = std::array::from_fn(|i| &ks[i][..]);
        let is_set = |i: usize| (draws[i] >> 40) % 16 < sets;
        let rewrites = (0..BATCH).fold(0u32, |m, i| m | u32::from(is_set(i)) << i);
        let guard = epoch::pin();
        c.prefetch(&refs, !rewrites, rewrites, &guard);
        out.clear();
        let mut i = 0;
        while i < BATCH {
            let from = i;
            while i < BATCH && is_set(i) {
                i += 1;
            }
            match i - from {
                0 => {
                    if let Some(e) = c.get_in(refs[i], &guard) {
                        out.extend_from_slice(&e.value());
                    }
                    i += 1;
                }
                1 => {
                    let _ = black_box(c.set_ex(refs[from], val, 0u64));
                }
                _ => {
                    let _ = black_box(c.set_many(refs[from..i].iter().map(|k| (*k, val, 0u64))));
                }
            }
        }
        black_box(&out);
    }
}

const HOT: u64 = 200_000;

thread_local! {
    /// What the operations timed one by one took, in ns, and how many they
    /// were: a slice that has any is reported by them alone.
    static LONE: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// The time, with everything before it done and nothing after it begun.
#[inline(always)]
fn fenced() -> Instant {
    fence(SeqCst);
    let t = Instant::now();
    fence(SeqCst);
    t
}

/// One in `every` operations is a SET of a key not seen before.
#[derive(Clone, Copy)]
struct Rare {
    every: u64,
    gets: bool,
    all: bool,
}

#[inline(never)]
fn run_rare(c: &Cache, rng: &mut Rng, next: &mut u64, ops: u64, how: Rare, val: &[u8]) {
    let (mut ns, mut n) = (0, 0);
    for i in 0..ops {
        if i % how.every != how.every - 1 {
            let k = key(rng.next() % HOT);
            if how.gets {
                black_box(c.get(&k).map(|e| e.value().len()));
            } else {
                let _ = black_box(c.set_ex(&k, val, 0u64));
            }
            continue;
        }
        *next += 1;
        let k = key(*next);
        if how.all {
            let _ = black_box(c.set_ex(&k, val, 0u64));
        } else {
            let t = fenced();
            let _ = black_box(c.set_ex(&k, val, 0u64));
            ns += fenced().duration_since(t).as_nanos() as u64;
            n += 1;
        }
    }
    LONE.set((ns, n));
}

const VARIED: u64 = 400_000;

/// Key `i` of `varied`, 9 to 72 bytes: the number, and a prefix as an
/// application's keys have.
fn varied_key(i: u64, buf: &mut [u8; 72]) -> &[u8] {
    let len = 9 + (i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize;
    buf[..len - 8].fill(b'p');
    buf[len - 8..len].copy_from_slice(&i.to_le_bytes());
    &buf[..len]
}

/// The length of its value: small ones are the more common.
fn varied_len(i: u64) -> usize {
    let r = i.wrapping_mul(0xd134_2543_de82_ef95) >> 40;
    1 + (r % 1000 * (r / 1000 % 1000) / 1000) as usize
}

#[inline(never)]
fn run_varied(c: &Cache, rng: &mut Rng, ops: u64, out: &mut Vec<u8>, val: &[u8]) {
    for _ in 0..ops / BATCH as u64 {
        let draws: [u64; BATCH] = std::array::from_fn(|_| rng.next());
        let mut bufs = [[0u8; 72]; BATCH];
        let mut refs: [&[u8]; BATCH] = [&[]; BATCH];
        let mut reads = 0u32;
        for (i, b) in bufs.iter_mut().enumerate() {
            refs[i] = varied_key(draws[i] % VARIED, b);
            reads |= u32::from(!(draws[i] >> 32).is_multiple_of(10)) << i;
        }
        let guard = epoch::pin();
        let mut warmed = Warmed::new();
        c.warm(&refs, reads, 0, &guard, &mut warmed);
        out.clear();
        for (i, k) in refs.iter().enumerate() {
            if reads >> i & 1 == 1 {
                let w = warmed.of(k).expect("a key warmed");
                if let Some(e) = c.get_warm(w, &guard) {
                    out.extend_from_slice(&e.value());
                }
            } else {
                let _ = black_box(c.set_ex(k, &val[..varied_len(draws[i] % VARIED)], 0u64));
            }
        }
        black_box(&out);
    }
}

/// `varied` with its keys written well before they are read, as a socket's
/// receive leaves them: [`AHEAD`] at a time, end to end in one buffer.
#[inline(never)]
fn run_received(c: &Cache, rng: &mut Rng, ops: u64, out: &mut Vec<u8>, val: &[u8]) {
    const AHEAD: usize = 512;
    let mut buf = vec![0u8; AHEAD * 72];
    let mut at = [(0usize, 0usize, 0u64); AHEAD];
    for _ in 0..ops / AHEAD as u64 {
        let mut end = 0;
        for a in &mut at {
            let r = rng.next();
            let mut b = [0u8; 72];
            let k = varied_key(r % VARIED, &mut b);
            buf[end..end + k.len()].copy_from_slice(k);
            *a = (end, k.len(), r);
            end += k.len();
        }
        for at in at.as_chunks::<BATCH>().0 {
            let refs: [&[u8]; BATCH] = at.map(|(from, len, _)| &buf[from..from + len]);
            let mut reads = 0u32;
            for (i, (_, _, r)) in at.iter().enumerate() {
                reads |= u32::from(!(r >> 32).is_multiple_of(10)) << i;
            }
            let guard = epoch::pin();
            c.prefetch(&refs, reads, 0, &guard);
            out.clear();
            for (i, k) in refs.iter().enumerate() {
                if reads >> i & 1 == 1 {
                    if let Some(e) = c.get_in(k, &guard) {
                        out.extend_from_slice(&e.value());
                    }
                } else {
                    let _ = black_box(c.set_ex(k, &val[..varied_len(at[i].2 % VARIED)], 0u64));
                }
            }
            black_box(&out);
        }
    }
}

type Slice = Box<dyn FnMut(&Cache, u64)>;

/// Threads of the `mt*` scenarios.
const THREADS: u64 = 3;

fn mt_ops(c: &Cache, name: &str, last: bool, rng: &mut Rng, ops: u64, val: &[u8]) {
    match name {
        "mtgets" if !last => run_biggets(c, rng, ops),
        // Done before the GETs are, whose time this is.
        "mtgets" => run_bigsets(c, rng, ops / 5, BIG / 2, val),
        "mthot" => run_bigsets(c, rng, ops, 20_000, val),
        "mtevict" => run_bigsets(c, rng, ops, 2 * BIG, val),
        _ => run_evictmany(c, rng, ops, val),
    }
}

/// A `mt*` scenario: its threads wait for a number of operations each, do
/// them at the same time, and say when they are done.
fn threads(name: &'static str) -> (Cache, u64, Slice) {
    use std::sync::mpsc::channel;
    let shards = if name == "mthot" { 1 } else { 4 };
    let c: &'static Cache = Box::leak(Box::new(Cache::for_tests(256 << 20, shards)));
    let val = vec![7u8; 100];
    let mut rng = Rng(0x9e3779b97f4a7c15);
    match name {
        "mthot" => run_bigsets(c, &mut rng, 200_000, 20_000, &val),
        "mtgets" => (0..BIG / 2).for_each(|i| c.set_ex(&key(i), &val, 0u64).unwrap()),
        _ => run_bigsets(c, &mut rng, 3_000_000, 2 * BIG, &val),
    }
    let n = std::env::var("THREADS").map_or(THREADS, |t| t.parse().expect("a number"));
    let (done_tx, done) = channel();
    let go: Vec<_> = (0..n)
        .map(|i| {
            let (tx, rx) = channel::<u64>();
            let (done, mut val) = (done_tx.clone(), val.clone());
            if name == "mtsizes" {
                val.resize(val.len() + 16 * i as usize, 7);
            }
            let mut rng = Rng(rng.next() | 1);
            std::thread::spawn(move || {
                for ops in rx {
                    mt_ops(c, name, i + 1 == n, &mut rng, ops, &val);
                    done.send(()).unwrap();
                }
            });
            tx
        })
        .collect();
    let run = move |_: &Cache, ops: u64| {
        go.iter().for_each(|tx| tx.send(ops).unwrap());
        go.iter().for_each(|_| done.recv().unwrap());
    };
    (Cache::for_tests(1 << 20, 1), 1_000_000, Box::new(run))
}

/// A scenario warmed up: its cache, the operations it measures by default,
/// and what runs some of them.
fn scenario(name: &str) -> (Cache, u64, Slice) {
    for mt in ["mtevict", "mtruns", "mtsizes", "mthot", "mtgets"] {
        if name == mt {
            return threads(mt);
        }
    }
    let val = vec![7u8; 100];
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let mut out = Vec::with_capacity(1 << 16);
    let small = || Cache::for_tests(CAP, 1);
    let mode = match name {
        "notl" => Some(Mode::NoTtl),
        "longttl" => Some(Mode::LongTtl),
        "churn" => Some(Mode::Churn),
        "mixed" => Some(Mode::Mixed),
        _ => None,
    };
    if let Some(mode) = mode {
        // Warm up: fill and reach a steady state of evictions.
        let c = small();
        warm_up(&c, mode, &mut rng, &val);
        return (
            c,
            OPS,
            Box::new(move |c, n| run_sets(c, mode, &mut rng, n, &val)),
        );
    }
    let fill = |c: &Cache, keys: u64, ttl: u64| {
        for i in 0..keys {
            c.set_ex(&key(i), &val, ttl).unwrap();
        }
    };
    match name {
        "resident" => {
            let c = small();
            fill(&c, 20_000, 3_600_000);
            (
                c,
                1_000_000,
                Box::new(move |c, n| run_resident(c, &mut rng, n, &val)),
            )
        }
        "gets" => {
            let c = small();
            fill(&c, 50_000, 3_600_000);
            (c, 1_000_000, Box::new(move |c, n| run_gets(c, &mut rng, n)))
        }
        "biggets" | "bigwarm" | "bigmany" | "bigbatch" | "bigmiss" | "bigsets" => {
            let c = Cache::for_tests(1 << 30, 1);
            fill(&c, BIG, 0);
            let run: Slice = match name {
                "biggets" => Box::new(move |c, n| run_biggets(c, &mut rng, n)),
                "bigwarm" => Box::new(move |c, n| run_bigwarm::<0, BIG>(c, &mut rng, n, &mut out)),
                "bigmiss" => {
                    Box::new(move |c, n| run_bigwarm::<BIG, BIG>(c, &mut rng, n, &mut out))
                }
                "bigmany" => Box::new(move |c, n| run_bigmany::<BATCH>(c, &mut rng, n, &mut out)),
                "bigbatch" => Box::new(move |c, n| run_bigmany::<512>(c, &mut rng, n, &mut out)),
                _ => Box::new(move |c, n| run_bigsets(c, &mut rng, n, BIG, &val)),
            };
            (c, 400_000, run)
        }
        "bigevict" => {
            let c = Cache::for_tests(256 << 20, 1);
            run_bigsets(&c, &mut rng, 3_000_000, 2 * BIG, &val);
            (
                c,
                400_000,
                Box::new(move |c, n| run_bigsets(c, &mut rng, n, 2 * BIG, &val)),
            )
        }
        "evict512" | "evict1k" | "evict1500" | "evict2k" | "evict4k" | "evict16k" => {
            let len = match name {
                "evict512" => 512,
                "evict1k" => 1 << 10,
                "evict1500" => 1500,
                "evict2k" => 2 << 10,
                "evict4k" => 4 << 10,
                _ => 16 << 10,
            };
            let cap = 512 << 20;
            let c = Cache::for_tests(cap, 1);
            let keys = 2 * (cap / len) as u64;
            let val = vec![7u8; len + (32 << 10)];
            let mut run = move |c: &Cache, n| run_values(c, &mut rng, n, keys, &val, len);
            run(&c, 3 * keys / 2);
            (c, 100_000, Box::new(run))
        }
        "evictmany" => {
            let c = Cache::for_tests(256 << 20, 1);
            run_bigsets(&c, &mut rng, 3_000_000, 2 * BIG, &val);
            (
                c,
                400_000,
                Box::new(move |c, n| run_evictmany(c, &mut rng, n, &val)),
            )
        }
        "midwarm" | "midevict" => {
            let c = Cache::for_tests(120 << 20, 1);
            let evict = name == "midevict";
            const WARM: u64 = 500_000;
            let keys = if evict { 1_000_000 } else { WARM };
            fill(&c, keys, 0);
            for _ in 0..60 {
                if evict {
                    run_bigsets(&c, &mut rng, 50_000, keys, &val);
                }
                turn(&c);
            }
            let run: Slice = if evict {
                Box::new(move |c, n| run_bigsets(c, &mut rng, n, keys, &val))
            } else {
                Box::new(move |c, n| run_bigwarm::<0, WARM>(c, &mut rng, n, &mut out))
            };
            (c, 1_000_000, run)
        }
        "drift" => {
            let c = Cache::for_tests(64 << 20, 1);
            let val = vec![7u8; 1100];
            let mut at = 0;
            run_drift(&c, &mut rng, &mut at, 2 * SWING, &val);
            (
                c,
                4_000_000,
                Box::new(move |c, n| run_drift(c, &mut rng, &mut at, n, &val)),
            )
        }
        "evictbatch" | "evictpipe" => {
            let c = Cache::for_tests(256 << 20, 1);
            run_bigsets(&c, &mut rng, 3_000_000, 2 * BIG, &val);
            let sets = if name == "evictbatch" { 16 } else { 8 };
            (
                c,
                400_000,
                Box::new(move |c, n| run_pipe(c, &mut rng, n, sets, &val, &mut out)),
            )
        }
        _ if name.starts_with("rare") => {
            let (rest, all) = match name.strip_suffix("-all") {
                Some(n) => (n, true),
                None => (name, false),
            };
            let gets = rest.starts_with("rareget");
            let every = rest.trim_start_matches(|c: char| !c.is_ascii_digit());
            let every = every.parse().expect("one operation in how many");
            let c = Cache::for_tests(256 << 20, 1);
            let mut next = 1 << 40;
            let warm = |every, gets| Rare {
                every,
                gets,
                all: true,
            };
            fill(&c, HOT, 0);
            run_rare(&c, &mut rng, &mut next, 4_000_000, warm(2, true), &val);
            run_rare(&c, &mut rng, &mut next, 1_000_000, warm(every, gets), &val);
            let how = Rare { every, gets, all };
            (
                c,
                4_000_000,
                Box::new(move |c, n| run_rare(c, &mut rng, &mut next, n, how, &val)),
            )
        }
        "varied" | "received" => {
            let received = name == "received";
            let c = Cache::for_tests(1 << 30, 1);
            let val = vec![7u8; 1001];
            for i in 0..VARIED {
                c.set_ex(varied_key(i, &mut [0; 72]), &val[..varied_len(i)], 0u64)
                    .unwrap();
            }
            (
                c,
                400_000,
                Box::new(move |c, n| match received {
                    true => run_received(c, &mut rng, n, &mut out, &val),
                    false => run_varied(c, &mut rng, n, &mut out, &val),
                }),
            )
        }
        _ => panic!("scenario"),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let name = args[1].as_str();
    let (c, ops, mut run) = scenario(name);
    let mut timed = |ops: u64| {
        let t0 = Instant::now();
        measured(&c, ops, &mut run);
        let all = t0.elapsed().as_nanos() as f64 / ops as f64;
        match LONE.take() {
            (_, 0) => all,
            (ns, n) => ns as f64 / n as f64,
        }
    };
    if args.get(2).is_some_and(|a| a == "serve") {
        println!("ready");
        for line in std::io::stdin().lock().lines() {
            let ops: u64 = line
                .unwrap()
                .trim()
                .parse()
                .expect("a number of operations");
            // The other build ran since: refill the caches first.
            timed(ops / 8);
            println!("{:.3}", timed(ops));
            std::io::stdout().flush().unwrap();
        }
        return;
    }
    let before = c.stats();
    let ns = timed(ops);
    let s = c.stats();
    println!(
        "{name}\tns/op={ns:.1}\tops={ops}\tevictions={}\texpired={}\titems={}\tused={}",
        s.evictions - before.evictions,
        s.expired - before.expired,
        s.items,
        s.used_bytes
    );
}

/// Callgrind's counts start over here: many scenarios warm up with the
/// `run_*` functions they are measured by.
#[inline(never)]
fn measured(c: &Cache, ops: u64, run: &mut Slice) {
    run(c, ops)
}

#[inline(never)]
fn warm_up(c: &Cache, mode: Mode, rng: &mut Rng, val: &[u8]) {
    sets(c, mode, rng, 200_000, val);
}
