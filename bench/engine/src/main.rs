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
//! Callgrind counts only the `run_*` functions
//! (`--toggle-collect=enginebench::run_*`).
use oxicache_core::Cache;
use std::hint::black_box;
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

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let scenario = args[1].as_str();
    let val = vec![7u8; 100];
    let c = Cache::for_tests(CAP, 1);
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let (ops, t0, before) = match scenario {
        "notl" | "longttl" | "churn" | "mixed" => {
            let mode = match scenario {
                "notl" => Mode::NoTtl,
                "longttl" => Mode::LongTtl,
                "churn" => Mode::Churn,
                _ => Mode::Mixed,
            };
            // Warm up: fill and reach a steady state of evictions.
            run_sets_warm(&c, mode, &mut rng, &val);
            let s = c.stats();
            let t0 = Instant::now();
            run_sets(&c, mode, &mut rng, OPS, &val);
            (OPS, t0, s)
        }
        "resident" => {
            for i in 0..20_000 {
                c.set_ex(&key(i), &val, 3_600_000u64).unwrap();
            }
            let s = c.stats();
            let t0 = Instant::now();
            run_resident(&c, &mut rng, 1_000_000, &val);
            (1_000_000, t0, s)
        }
        "gets" => {
            for i in 0..50_000 {
                c.set_ex(&key(i), &val, 3_600_000u64).unwrap();
            }
            let s = c.stats();
            let t0 = Instant::now();
            run_gets(&c, &mut rng, 1_000_000);
            (1_000_000, t0, s)
        }
        _ => panic!("scenario"),
    };
    let ns = t0.elapsed().as_nanos() as f64 / ops as f64;
    let s = c.stats();
    println!(
        "{scenario}\tns/op={ns:.1}\tops={ops}\tevictions={}\texpired={}\titems={}\tused={}",
        s.evictions - before.evictions,
        s.expired - before.expired,
        s.items,
        s.used_bytes
    );
}

#[inline(never)]
fn run_sets_warm(c: &Cache, mode: Mode, rng: &mut Rng, val: &[u8]) {
    sets(c, mode, rng, 200_000, val);
}
