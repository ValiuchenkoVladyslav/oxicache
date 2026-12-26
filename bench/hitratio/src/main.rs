//! Look-aside hit-ratio benchmark: replays one deterministic key trace
//! against oxicache (over TCP, or its engine in-process), any server that
//! speaks memcached's text protocol or RESP, or an exact LRU. Each request is
//! a GET, and a miss is followed by a SET of that key. Over TCP, requests go
//! in batches of distinct keys, then the SETs for the misses, so every
//! backend sees the trace in its exact order (see [`trace`]); [`pace`] holds
//! the replay to a speed the server's own clocks can follow.
//!
//! `check` runs the in-process engine over every workload, and with
//! `large` or `traces` over large values or production traces, and fails if
//! its hit ratio is not the expected one (see [`check`]).
//!
//! `twitter`, `meta` and `wiki` replay a production trace from stdin
//! instead (see [`trace`] and [`format`]).

mod check;
mod format;
mod pace;
mod trace;

use std::collections::HashMap;
use tokio::io::BufReader;
use tokio::net::TcpStream;

const CHUNK: usize = 64;
const VALUE_LEN: usize = 200;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    fn f(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

struct Zipf {
    cdf: Vec<f64>,
}
impl Zipf {
    fn new(n: usize, alpha: f64) -> Self {
        let mut cdf = Vec::with_capacity(n);
        let mut s = 0.0;
        for i in 1..=n {
            s += 1.0 / (i as f64).powf(alpha);
            cdf.push(s);
        }
        for c in &mut cdf {
            *c /= s;
        }
        Self { cdf }
    }
    fn sample(&self, r: &mut Rng) -> u64 {
        let u = r.f();
        self.cdf.partition_point(|&c| c < u) as u64
    }
}

/// How long a workload's values are.
#[derive(Clone, Copy)]
enum Sizes {
    /// All alike.
    Same(usize),
    /// One key in a hundred has one of 64 KiB to 4 MiB, the others of 200 bytes.
    Few,
    /// 128 bytes to 1 MiB, each power of two as often as another.
    Mixed,
}

impl Sizes {
    /// What follows the `+` of a workload's name.
    fn named(name: &str) -> Option<Self> {
        match name {
            "few" => Some(Sizes::Few),
            "mixed" => Some(Sizes::Mixed),
            _ => None,
        }
    }

    /// The length of the value of key `id`, always the same. In whole numbers
    /// alone, so that every machine comes to the same one.
    fn of(self, id: u64) -> usize {
        let mut r = Rng(id ^ 0x5eed);
        let mut within = |from: u32, to: u32| {
            let least = 1u64 << (u64::from(from) + r.next() % u64::from(to - from));
            (least + r.next() % least) as usize
        };
        match self {
            Sizes::Same(len) => len,
            Sizes::Few if Rng(id ^ 0xfe3).next().is_multiple_of(100) => within(16, 22),
            Sizes::Few => VALUE_LEN,
            Sizes::Mixed => within(7, 20),
        }
    }
}

/// Key ids: keys drawn from a popularity curve are below this; keys new to
/// the trace are numbered from it, in the order they first appear.
const FRESH: u64 = 1 << 40;

fn trace(workload: &str, n: usize, seed: u64) -> Vec<u64> {
    let mut r = Rng(seed);
    let mut fresh = FRESH;
    let mut out = Vec::with_capacity(n);
    match workload {
        // Plain Zipf(0.99) over 1M keys: the classic CDN/KV popularity curve.
        // `lfu` is a flat curve over far more keys than fit, Zipf(0.7) over
        // 5M: only frequency tells the keys apart.
        "zipf" | "lfu" => {
            let z = if workload == "zipf" {
                Zipf::new(1_000_000, 0.99)
            } else {
                Zipf::new(5_000_000, 0.7)
            };
            for _ in 0..n {
                out.push(z.sample(&mut r));
            }
        }
        // A Zipf hot set polluted by one-hit wonders (crawlers, long tail,
        // unique ids), here 50% of requests.
        "onehit" => {
            let z = Zipf::new(200_000, 0.9);
            for _ in 0..n {
                if r.f() < 0.5 {
                    out.push(fresh);
                    fresh += 1;
                } else {
                    out.push(z.sample(&mut r));
                }
            }
        }
        // Zipf traffic interrupted by bulk scans (batch jobs, cache warmers
        // over cold data): every 200k requests, a scan of 150k keys. `scan`
        // reads new keys every time; `loop` the same ones, a periodic job
        // re-reading one table.
        "scan" | "loop" => {
            let z = Zipf::new(200_000, 0.9);
            let mut i = 0;
            while out.len() < n {
                out.push(z.sample(&mut r));
                i += 1;
                if i % 200_000 == 0 {
                    out.extend(fresh..fresh + 150_000);
                    if workload == "scan" {
                        fresh += 150_000;
                    }
                }
            }
            out.truncate(n);
        }
        // LRU's home turf: a working set that slides through the key space,
        // so recency matters and frequency history is stale.
        "shift" => {
            let z = Zipf::new(80_000, 0.8);
            for i in 0..n {
                let base = i as u64 / 4; // window slides 1 key per 4 requests
                out.push(base + z.sample(&mut r));
            }
        }
        // Popularity decay, the shape most clusters of the Twitter cache
        // study show: keys are born all the time (one per 8 requests), are
        // popular when new and fade (Zipf over age rank), and 20 % of
        // requests go to never-repeated keys.
        "decay" => {
            let z = Zipf::new(400_000, 1.0);
            for i in 0..n {
                if r.f() < 0.2 {
                    out.push(fresh);
                    fresh += 1;
                } else {
                    let newest = (1u64 << 30) + i as u64 / 8;
                    out.push(newest - z.sample(&mut r));
                }
            }
        }
        // A new key or a Zipf(0.9) key with equal odds, as in `onehit`, but
        // every new key is read again, and those reads come on top. In
        // `burst` and `burst2` it is read back right away, once or twice,
        // between the second and the ninth request after its write, or
        // later while an earlier key's read is still due (read-your-write,
        // a retry): reads that say nothing about later use. In `queue` it
        // is read once, 500-5000 requests later (produced, consumed, done).
        // `thrice` is `queue`, but one new key in ten is read once more, 50k
        // to 400k requests after its write: too few for what is read twice to
        // be worth a place that keys of the Zipf curve would have, and too
        // many for a cache that takes any later read as a sign that it is.
        // Meta's key-value traces are like that.
        "burst" | "burst2" | "queue" | "thrice" => {
            use std::cmp::Reverse;
            let (reads, soonest, spread, in_order) = match workload {
                "burst" => (1, 1, 8, true),
                "burst2" => (2, 1, 8, true),
                _ => (1, 500, 4500, false),
            };
            let z = Zipf::new(200_000, 0.9);
            let mut pending = std::collections::BinaryHeap::new();
            let mut last = 0;
            while out.len() < n {
                if pending
                    .peek()
                    .is_some_and(|&Reverse((at, _))| at <= out.len())
                {
                    let Reverse((_, id)) = pending.pop().unwrap();
                    out.push(id);
                } else if r.f() < 0.5 {
                    out.push(fresh);
                    for _ in 0..reads {
                        let mut at = out.len() + soonest + (r.next() % spread) as usize;
                        if in_order {
                            at = at.max(last);
                            last = at;
                        }
                        pending.push(Reverse((at, fresh)));
                    }
                    if workload == "thrice" && r.f() < 0.1 {
                        let at = out.len() + 50_000 + (r.next() % 350_000) as usize;
                        pending.push(Reverse((at, fresh)));
                    }
                    fresh += 1;
                } else {
                    out.push(z.sample(&mut r));
                }
            }
        }
        "turn" | "busy" => {
            // The working set turns over: Zipf, then a set of keys never
            // seen before, read in a cycle; a different size each time.
            // `busy`: the Zipf requests go on while the set is read, one
            // before each key of the cycle.
            let z = Zipf::new(1_000_000, 0.99);
            for size in [4_500, 18_000, 52_000, 90_000, 216_000].into_iter().cycle() {
                if out.len() >= n {
                    break;
                }
                for _ in 0..300_000 {
                    out.push(z.sample(&mut r));
                }
                for _ in 0..8 {
                    for id in fresh..fresh + size {
                        if workload == "busy" {
                            out.push(z.sample(&mut r));
                        }
                        out.push(id);
                    }
                }
                fresh += size;
            }
            out.truncate(n);
        }
        other => panic!("unknown workload {other}"),
    }
    out
}

fn key(id: u64) -> String {
    format!("k:{id:x}")
}

enum Backend {
    Oxi(oxicache_client::Cluster),
    /// memcached's text protocol: memcached, Pogocache, Pelikan.
    Mc(BufReader<TcpStream>),
    /// RESP: Valkey.
    Resp(BufReader<TcpStream>),
    Lru(Lru),
    LruBytes(trace::LruBytes),
    Lib(oxicache_core::Cache),
}

struct Lru {
    cap: usize,
    // id -> tick of last access; plus ordered map tick -> id
    last: HashMap<u64, u64>,
    order: std::collections::BTreeMap<u64, u64>,
    tick: u64,
}
impl Lru {
    fn access(&mut self, id: u64) -> bool {
        self.tick += 1;
        let hit = if let Some(t) = self.last.insert(id, self.tick) {
            self.order.remove(&t);
            true
        } else {
            false
        };
        self.order.insert(self.tick, id);
        if self.last.len() > self.cap {
            let (_, old) = self.order.pop_first().unwrap();
            self.last.remove(&old);
        }
        hit
    }
}

impl Backend {
    /// GET each id, one at a time; SET the misses. Returns the number of hits.
    fn chunk(&mut self, ids: &[u64], value: &str) -> usize {
        match self {
            Backend::Lru(l) => ids.iter().filter(|&&i| l.access(i)).count(),
            Backend::LruBytes(_) => panic!("`lrub` replays traces only (`trace`)"),
            Backend::Lib(c) => {
                // oxicache's engine in-process; values encoded as the client would.
                let v = rmp_serde::to_vec(value).unwrap();
                let mut hits = 0;
                for &i in ids {
                    let k = key(i);
                    if c.get(k.as_bytes()).is_some() {
                        hits += 1;
                    } else {
                        c.set(k.as_bytes(), &v).unwrap();
                    }
                    trace::maint(c);
                }
                hits
            }
            Backend::Oxi(_) | Backend::Mc(_) | Backend::Resp(_) => {
                unreachable!("servers are driven by `trace_chunk`")
            }
        }
    }

    fn is_server(&self) -> bool {
        matches!(self, Backend::Oxi(_) | Backend::Mc(_) | Backend::Resp(_))
    }
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    if a.get(1).map(String::as_str) == Some("footprint") {
        let Some(format) = a.get(2) else {
            eprintln!("usage: hitratio footprint <twitter|meta|wiki|oracle> [lines]");
            std::process::exit(2);
        };
        let limit = a.get(3).map_or(usize::MAX, |s| s.parse().unwrap());
        return trace::footprint(format, limit);
    }
    if a.get(1).map(String::as_str) == Some("from-oracle") {
        let limit = a.get(2).map_or(usize::MAX, |s| s.parse().unwrap());
        return format::from_oracle(limit);
    }
    if a.get(1).map(String::as_str) == Some("check") {
        let mut list = check::List::Small;
        let mut update = false;
        for arg in &a[2..] {
            match arg.as_str() {
                "large" => list = check::List::Large,
                "traces" => list = check::List::Traces,
                "update" => update = true,
                _ => {
                    eprintln!("usage: hitratio check [large|traces] [update]");
                    std::process::exit(2);
                }
            }
        }
        std::process::exit(if check::check(list, update) { 0 } else { 1 });
    }
    if a.len() < 5 {
        eprintln!(
            "usage: hitratio <oxi|mc|resp|lru|lrub|lib> <addr|items|bytes|bytes/shards> <workload[+few|+mixed]|fill|twitter|meta|wiki|oracle> <requests> [warmup]\n       hitratio footprint <twitter|meta|wiki|oracle> [lines]   (trace on stdin)\n       hitratio from-oracle [requests]   (libCacheSim's oracleGeneral on stdin, `oracle` on stdout)\n       hitratio check [large|traces] [update]"
        );
        std::process::exit(2);
    }
    let n: usize = a[4].parse().unwrap();
    let warm: usize = a.get(5).map(|s| s.parse().unwrap()).unwrap_or(n / 5);
    let vlen = std::env::var("VALUE_LEN").map_or(VALUE_LEN, |v| v.parse().unwrap());
    let value = "v".repeat(vlen);
    let mut be = match a[1].as_str() {
        "oxi" => Backend::Oxi(
            oxicache_client::Cluster::connect([&a[2]], "t")
                .await
                .unwrap(),
        ),
        "mc" | "resp" => {
            let s = TcpStream::connect(&a[2]).await.unwrap();
            s.set_nodelay(true).unwrap();
            let s = BufReader::with_capacity(1 << 20, s);
            if a[1] == "mc" {
                Backend::Mc(s)
            } else {
                Backend::Resp(s)
            }
        }
        "lru" => Backend::Lru(Lru {
            cap: a[2].parse().unwrap(),
            last: HashMap::new(),
            order: Default::default(),
            tick: 0,
        }),
        "lrub" => Backend::LruBytes(trace::LruBytes::new(a[2].parse().unwrap())),
        "lib" => {
            let (cap, shards) = a[2].split_once('/').unwrap();
            let seed = std::env::var("HASH_SEED").map_or(1, |v| v.parse().expect("HASH_SEED"));
            Backend::Lib(oxicache_core::Cache::with_hash_seed(
                cap.parse().unwrap(),
                shards.parse().unwrap(),
                seed,
            ))
        }
        _ => panic!("backend"),
    };
    if format::Format::NAMES.contains(&a[3].as_str()) {
        return trace::replay(be, &a[1], &a[3], n, warm).await;
    }
    let (workload, sizes) = match a[3].split_once('+') {
        Some((w, s)) => (w, Sizes::named(s).expect("sizes: few or mixed")),
        None => (a[3].as_str(), Sizes::Same(vlen)),
    };
    let ids = if workload == "fill" {
        (FRESH..FRESH + n as u64).collect()
    } else {
        trace(workload, n + warm, 42)
    };
    let t = std::time::Instant::now();
    let (mut hits, mut total) = (0usize, 0usize);
    let (mut hit_bytes, mut bytes) = (0usize, 0usize);
    let mut vals = trace::Values::default();
    let mut pace = pace::Pace::from_env();
    for (ci, c) in ids.chunks(CHUNK).enumerate() {
        // The hits, their bytes and all bytes.
        let (h, hb, b) = if be.is_server() || !matches!(sizes, Sizes::Same(_)) {
            let read = |&i: &u64| trace::Op::read(key(i), sizes.of(i));
            let ops: Vec<_> = c.iter().map(read).collect();
            pace.before(ops.len()).await;
            let hit = be.trace_chunk(&ops, &mut vals).await;
            let (mut h, mut hb, mut b) = (0, 0, 0);
            for (&i, hit) in c.iter().zip(hit) {
                let len = sizes.of(i);
                b += len;
                if hit {
                    h += 1;
                    hb += len;
                }
            }
            pace.wrote(b - hb);
            (h, hb, b)
        } else {
            let h = be.chunk(c, &value);
            (h, h * vlen, c.len() * vlen)
        };
        if ci * CHUNK >= warm {
            hits += h;
            total += c.len();
            hit_bytes += hb;
            bytes += b;
        }
    }
    trace::report_refused(&a[1]);
    println!(
        "{} {} miss_ratio={:.4} hits={} total={} hit_bytes={} bytes={} secs={:.1}",
        a[1],
        a[3],
        1.0 - hits as f64 / total.max(1) as f64,
        hits,
        total,
        hit_bytes,
        bytes,
        t.elapsed().as_secs_f64()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A key's value has the same length every time, and the lengths are spread as
    /// [`Sizes`] says.
    #[test]
    fn sizes_are_a_keys_own_and_spread_out() {
        let of = |s: Sizes| (0..100_000).map(|id| s.of(id)).collect::<Vec<_>>();
        let few = of(Sizes::Few);
        assert_eq!(few, of(Sizes::Few));
        let large: Vec<_> = few.iter().filter(|&&l| l != VALUE_LEN).collect();
        assert!((900..1100).contains(&large.len()), "{}", large.len());
        assert!(large.iter().all(|&&l| (64 << 10..4 << 20).contains(&l)));
        let mixed = of(Sizes::Mixed);
        assert!(mixed.iter().all(|l| (128..1 << 20).contains(l)));
        let below = mixed.iter().filter(|&&l| l < 1 << 13).count();
        assert!((45_000..48_000).contains(&below), "{below}, not 6 in 13");
    }
}
