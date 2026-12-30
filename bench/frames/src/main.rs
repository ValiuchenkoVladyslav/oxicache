//! The server between a received buffer and an answer buffer, in process:
//! `oxicache_server::Fed` is a worker's loop without its ring, so this runs
//! under callgrind, which io_uring does not, and its times have no kernel in
//! them. The input is what clients would send, made up front; each receive
//! is copied into a buffer first, as the kernel would.
//!
//! `framesbench <scenario>` prints one line: ns per request. A request is a
//! frame, an item of a batch, or an HTTP request. Scenarios (400k keys of 16
//! bytes with values of 256 in 2 GiB, 4 shards, a turn serving 16
//! connections; `hot-` before a name is 2,000 keys instead, which stay in
//! the CPU's caches, so what is left is instructions):
//!
//! - `get16`: 16 pipelined GETs a receive.
//! - `get1`: one GET a receive, of 32 connections a turn.
//! - `lone`: one GET, of one connection a turn.
//! - `miss16`: 16 pipelined GETs of absent keys.
//! - `mix16`: as `get16`, one in ten a SET.
//! - `set16`: 16 pipelined SETs of resident keys.
//! - `set1`: one SET a receive, of 32 connections a turn.
//! - `evict16`: half SETs, half GETs, of 2M keys in 64 MiB, one shard.
//! - `batch16`: 4 pipelined BATCHes of 16 GETs a receive.
//! - `len16`: as `get16`, values of 1 to 1000 bytes and keys of 9 to 72.
//! - `short16`, `shortset16`: as `get16` and `set16`, values of 1 to 64
//!   bytes.
//! - `http1`: one HTTP GET a receive, of 32 connections a turn.
//! - `httpid1`: as `http1`, with a trace id in the head, new in each request.
//! - `httpset1`: one HTTP SET a receive, of 32 connections a turn.
//! - `http16`: 16 pipelined HTTP GETs a receive.
//!
//! `framesbench <scenario> serve` runs a slice of the scenario for every
//! line on stdin (the number of requests) and answers with its ns per
//! request, for `bench/ab/pairs.py`. `framesbench <scenario> check` prints a
//! checksum of every byte answered: two builds must agree.
//!
//! Callgrind counts only `run_turn`
//! (`--toggle-collect=framesbench::run_*`).
use std::hint::black_box;
use std::io::{BufRead, Write};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use bytes::BytesMut;
use oxicache_core::Cache;
use oxicache_server::Fed;
use oxicache_wire::{self as wire, Op};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// What the clients send: every receive of every turn, one after another.
struct Input {
    bytes: Vec<u8>,
    /// Where each receive ends in `bytes`.
    ends: Vec<usize>,
    /// Receives a turn, one of each connection.
    conns: usize,
    /// Requests a receive.
    requests: u64,
}

struct Scenario {
    fed: Fed,
    input: Input,
    /// The next receive to serve, and where it starts.
    at: usize,
    from: usize,
    /// Where receives land: a buffer of the ring for each connection.
    bufs: Vec<Vec<u8>>,
}

const TOKEN: &[u8] = b"s3cret";
/// Requests made up front to `serve` slices of, again and again.
const REQUESTS: u64 = 1 << 19;
/// And of the other modes, which go through them once.
const FEW: u64 = 1 << 15;

/// How long keys and values are.
#[derive(Clone, Copy, PartialEq)]
enum Lengths {
    /// 16 bytes and 256.
    Same,
    /// 9 to 72 bytes and 1 to 1000, small ones the more common.
    Varied,
    /// 16 bytes and 1 to 64.
    Short,
}

/// Key `i`.
fn key(i: u64, lengths: Lengths) -> Vec<u8> {
    let mut k = if lengths == Lengths::Varied {
        vec![b'p'; 1 + (i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize]
    } else {
        b"bench:ab".to_vec()
    };
    k.extend_from_slice(format!("{i:08}").as_bytes());
    k
}

/// The length of its value.
fn len(i: u64, lengths: Lengths) -> usize {
    let r = i.wrapping_mul(0xd134_2543_de82_ef95) >> 40;
    match lengths {
        Lengths::Same => 256,
        Lengths::Varied => 1 + (r % 1000 * (r / 1000 % 1000) / 1000) as usize,
        Lengths::Short => 1 + (r % 64) as usize,
    }
}

fn frame(out: &mut Vec<u8>, op: Op, body: &[u8]) {
    out.extend_from_slice(&wire::encode_header(op as u8, body.len()));
    out.extend_from_slice(body);
}

/// A request as undici, the client of Node.js, sends it; `more` are header
/// lines of the application's.
fn http(out: &mut Vec<u8>, path: &str, more: &str, body: &[u8]) {
    let head = format!(
        "POST {path} HTTP/1.1\r\nhost: 127.0.0.1:4401\r\nconnection: keep-alive\r\n\
         authorization: Bearer s3cret\r\ncontent-type: application/octet-stream\r\n\
         accept: */*\r\naccept-language: *\r\nsec-fetch-mode: cors\r\nuser-agent: node\r\n\
         accept-encoding: gzip, deflate\r\n{more}content-length: {}\r\n\r\n",
        body.len()
    );
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(body);
}

fn scenario(name: &str, requests: u64) -> Scenario {
    let (hot, name) = match name.strip_prefix("hot-") {
        Some(n) => (true, n),
        None => (false, name),
    };
    // Connections a turn, frames a receive, SETs in 100.
    let (conns, frames, sets) = match name {
        "get16" | "miss16" | "len16" | "short16" => (16, 16, 0),
        "get1" => (32, 1, 0),
        "lone" => (1, 1, 0),
        "mix16" => (16, 16, 10),
        "set16" | "shortset16" => (16, 16, 100),
        "set1" => (32, 1, 100),
        "evict16" => (16, 16, 50),
        "batch16" => (16, 4, 0),
        "http1" | "httpid1" => (32, 1, 0),
        "httpset1" => (32, 1, 100),
        "http16" => (16, 16, 0),
        _ => panic!("no scenario {name}"),
    };
    let over_http = name.starts_with("http");
    let lengths = match name {
        "len16" => Lengths::Varied,
        "short16" | "shortset16" => Lengths::Short,
        _ => Lengths::Same,
    };
    let (capacity, shards, keys) = match (name, hot) {
        ("evict16", _) => (64 << 20, 1, 2_000_000),
        (_, true) => (64 << 20, 4, 2_000),
        (_, false) => (2 << 30, 4, 400_000),
    };
    let n = |n| NonZeroUsize::new(n).unwrap();
    let cache = Arc::new(Cache::with_hash_seed(n(capacity), n(shards), 7));
    let val = vec![b'x'; 1024];
    for i in 0..keys {
        cache
            .set(&key(i, lengths), &val[..len(i, lengths)])
            .expect("it fits");
    }

    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let items = if name == "batch16" { 16 } else { 1 };
    let each = frames * items;
    let (mut bytes, mut ends) = (Vec::new(), Vec::new());
    let base = if name == "miss16" { keys } else { 0 };
    let mut set = BytesMut::new();
    for _ in 0..requests / each / conns as u64 * conns as u64 {
        for _ in 0..frames {
            let r = rng.next();
            let i = base + r % keys;
            if items > 1 {
                let mut b = wire::BatchEncoder::new();
                for _ in 0..items {
                    b.get(&key(rng.next() % keys, lengths));
                }
                frame(&mut bytes, Op::Batch, &b.finish());
            } else if (r >> 32) % 100 < sets {
                set.clear();
                wire::put_set(&mut set, &key(i, lengths), &val[..len(i, lengths)]);
                if over_http {
                    http(&mut bytes, "/set", "", &set);
                } else {
                    frame(&mut bytes, Op::Set, &set);
                }
            } else if over_http {
                let id = format!("traceparent: 00-{:032x}-{r:016x}-01\r\n", !r);
                let more = if name == "httpid1" { &id } else { "" };
                http(&mut bytes, "/get", more, &key(i, lengths));
            } else {
                frame(&mut bytes, Op::Get, &key(i, lengths));
            }
        }
        ends.push(bytes.len());
    }

    let mut fed = Fed::new(cache, TOKEN, conns, over_http);
    if !over_http {
        let mut auth = Vec::new();
        frame(&mut auth, Op::Auth, TOKEN);
        fed.turn(&vec![&auth[..]; conns], &mut |_, _| {});
    }
    Scenario {
        fed,
        input: Input {
            bytes,
            ends,
            conns,
            requests: each,
        },
        at: 0,
        from: 0,
        bufs: vec![vec![0; 32 << 10]; conns],
    }
}

impl Scenario {
    /// At least `requests` more of them; `sent` is given the answers.
    /// Returns how many.
    fn run(&mut self, requests: u64, sent: &mut dyn FnMut(usize, &[u8])) -> u64 {
        let Input {
            bytes,
            ends,
            conns,
            requests: per,
        } = &self.input;
        let turns = requests.div_ceil(per * *conns as u64);
        for _ in 0..turns {
            let mut got: [&[u8]; 32] = [&[]; 32];
            for (g, buf) in got.iter_mut().zip(&mut self.bufs) {
                let data = &bytes[self.from..ends[self.at]];
                buf[..data.len()].copy_from_slice(data);
                *g = &buf[..data.len()];
                self.from = ends[self.at];
                self.at += 1;
            }
            if self.at == ends.len() {
                (self.at, self.from) = (0, 0);
            }
            run_turn(&mut self.fed, &got[..*conns], sent);
        }
        turns * per * *conns as u64
    }
}

/// Measured: callgrind collects only inside the `run_*` functions.
#[inline(never)]
fn run_turn(fed: &mut Fed, got: &[&[u8]], sent: &mut dyn FnMut(usize, &[u8])) {
    fed.turn(got, sent)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let name = args[1].as_str();
    let serve = args.get(2).is_some_and(|a| a == "serve");
    let mut s = scenario(name, if serve { REQUESTS } else { FEW });
    let mut ignore = |_: usize, b: &[u8]| {
        black_box((b.as_ptr(), b.len()));
    };
    let mut timed = |requests: u64| {
        let t0 = Instant::now();
        let n = s.run(requests, &mut ignore);
        (n, t0.elapsed().as_nanos() as f64 / n as f64)
    };
    match args.get(2).map(String::as_str) {
        Some("serve") => {
            timed(REQUESTS / 4);
            println!("ready");
            for line in std::io::stdin().lock().lines() {
                let n: u64 = line.unwrap().trim().parse().expect("a number of requests");
                // The other build ran since: refill the caches first.
                timed(n / 8);
                println!("{:.3}", timed(n).1);
                std::io::stdout().flush().unwrap();
            }
        }
        Some("check") => {
            let (mut sum, mut total) = (0xcbf2_9ce4_8422_2325u64, 0);
            s.run(FEW, &mut |conn, b| {
                total += b.len();
                for &b in b {
                    sum = (sum ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
                }
                sum ^= conn as u64;
            });
            println!("{name}\tbytes={total}\tsum={sum:016x}");
        }
        _ => {
            let (n, ns) = timed(FEW);
            println!("{name}\tns/op={ns:.1}\tops={n}");
        }
    }
}
