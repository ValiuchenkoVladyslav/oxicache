//! Look-aside hit-ratio benchmark: replays one deterministic key trace
//! against oxicache (over TCP, or its engine in-process), memcached, an exact
//! LRU or a textbook S3-FIFO. Each request is a GET; a miss is followed by a SET of that key (the usual cache-aside
//! pattern). Requests go in chunks of `CHUNK`: one batched GET, then SETs for
//! the misses, so both servers see the same, slightly reordered, stream.

use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

const CHUNK: usize = 64;
const VALUE_LEN: usize = 200;

// ---------- deterministic RNG + Zipf ----------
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

/// Key ids: hot-set ids are < 1<<40; one-off ids are >= 1<<40, never reused.
const ONEOFF: u64 = 1 << 40;

fn trace(workload: &str, n: usize, seed: u64) -> Vec<u64> {
    let mut r = Rng(seed);
    let mut fresh = ONEOFF;
    let mut out = Vec::with_capacity(n);
    match workload {
        // Plain Zipf(0.99) over 1M keys: the classic CDN/KV popularity curve.
        "zipf" => {
            let z = Zipf::new(1_000_000, 0.99);
            for _ in 0..n {
                out.push(z.sample(&mut r));
            }
        }
        // S3-FIFO's target: a Zipf hot set polluted by one-hit wonders
        // (crawlers, long tail, unique ids) - here 50% of requests.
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
        // over cold data): every 200k requests, a 150k-key one-off scan.
        "scan" => {
            let z = Zipf::new(200_000, 0.9);
            let mut i = 0;
            while out.len() < n {
                out.push(z.sample(&mut r));
                i += 1;
                if i % 200_000 == 0 {
                    for _ in 0..150_000 {
                        out.push(fresh);
                        fresh += 1;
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
        other => panic!("unknown workload {other}"),
    }
    out
}

fn key(id: u64) -> String {
    format!("k:{id:x}")
}

// ---------- backends ----------
enum Backend {
    Oxi(oxicache_client::Client),
    Mc(BufReader<TcpStream>),
    Lru(Lru),
    S3(S3),
    Lib(oxicache_server::Cache),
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

/// Textbook S3-FIFO (Yang et al., SOSP'23) counted in items: small = 10%,
/// main = 90%, ghost holds as many ids as main, 2-bit frequency, promote
/// from small on freq > 1 (as oxicache does), reinsert in main on freq > 0.
struct S3 {
    small_cap: usize,
    main_cap: usize,
    small: std::collections::VecDeque<u64>,
    main: std::collections::VecDeque<u64>,
    freq: HashMap<u64, u8>, // resident ids
    ghost: std::collections::VecDeque<u64>,
    ghost_set: std::collections::HashSet<u64>,
}
impl S3 {
    fn new(cap: usize) -> Self {
        Self {
            small_cap: cap / 10,
            main_cap: cap - cap / 10,
            small: Default::default(),
            main: Default::default(),
            freq: HashMap::new(),
            ghost: Default::default(),
            ghost_set: Default::default(),
        }
    }
    fn access(&mut self, id: u64) -> bool {
        if let Some(f) = self.freq.get_mut(&id) {
            *f = (*f + 1).min(3);
            return true;
        }
        while self.small.len() + self.main.len() >= self.small_cap + self.main_cap {
            if self.small.len() >= self.small_cap || self.main.is_empty() {
                self.evict_small()
            } else {
                self.evict_main()
            }
        }
        self.freq.insert(id, 0);
        if self.ghost_set.remove(&id) {
            self.main.push_back(id)
        } else {
            self.small.push_back(id)
        }
        false
    }
    fn evict_small(&mut self) {
        let Some(id) = self.small.pop_front() else {
            return self.evict_main();
        };
        if self.freq[&id] > 1 {
            self.freq.insert(id, 0);
            self.main.push_back(id);
        } else {
            self.freq.remove(&id);
            if self.ghost_set.insert(id) {
                self.ghost.push_back(id)
            }
            while self.ghost.len() > self.main_cap {
                let o = self.ghost.pop_front().unwrap();
                self.ghost_set.remove(&o);
            }
        }
    }
    fn evict_main(&mut self) {
        while let Some(id) = self.main.pop_front() {
            let f = self.freq.get_mut(&id).unwrap();
            if *f > 0 {
                *f -= 1;
                self.main.push_back(id)
            } else {
                self.freq.remove(&id);
                return;
            }
        }
    }
}

impl Backend {
    /// GET each id; SET the misses. Returns the number of hits.
    async fn chunk(&mut self, ids: &[u64], value: &str) -> usize {
        match self {
            Backend::Lru(l) => ids.iter().filter(|&&i| l.access(i)).count(),
            Backend::S3(l) => ids.iter().filter(|&&i| l.access(i)).count(),
            Backend::Lib(c) => {
                // oxicache's engine in-process; values encoded as the client would.
                let v = rmp_serde::to_vec(value).unwrap();
                let miss: Vec<u64> = ids
                    .iter()
                    .copied()
                    .filter(|&i| c.get(key(i).as_bytes()).is_none())
                    .collect();
                for &i in &miss {
                    c.set(key(i).as_bytes(), &v).unwrap();
                }
                ids.len() - miss.len()
            }
            Backend::Oxi(c) => {
                let mut b = oxicache_client::Batch::new();
                let slots: Vec<_> = ids.iter().map(|&i| b.get::<String>(key(i))).collect();
                let out = c.batch(b).await.unwrap();
                let mut miss = Vec::new();
                for (s, &i) in slots.into_iter().zip(ids) {
                    if out.get(s).unwrap().is_none() {
                        miss.push(i);
                    }
                }
                if !miss.is_empty() {
                    let mut b = oxicache_client::Batch::new();
                    for &i in &miss {
                        b.set(key(i), value).unwrap();
                    }
                    c.batch(b).await.unwrap();
                }
                ids.len() - miss.len()
            }
            Backend::Mc(s) => {
                let mut req = String::from("get");
                for &i in ids {
                    req.push(' ');
                    req.push_str(&key(i));
                }
                req.push_str("\r\n");
                s.get_mut().write_all(req.as_bytes()).await.unwrap();
                let mut hit = std::collections::HashSet::new();
                let mut line = String::new();
                loop {
                    line.clear();
                    s.read_line(&mut line).await.unwrap();
                    if line == "END\r\n" {
                        break;
                    }
                    let mut p = line.split_whitespace();
                    assert_eq!(p.next(), Some("VALUE"), "{line}");
                    let k = p.next().unwrap().to_owned();
                    let len: usize = p.nth(1).unwrap().parse().unwrap();
                    let mut buf = vec![0; len + 2];
                    s.read_exact(&mut buf).await.unwrap();
                    hit.insert(k);
                }
                // A key repeated in one multiget is returned once per mention;
                // count hits per request position.
                let mut hits = 0;
                let mut req = String::new();
                for &i in ids {
                    let k = key(i);
                    if hit.contains(&k) {
                        hits += 1;
                    } else {
                        req.push_str(&format!(
                            "set {k} 0 0 {} noreply\r\n{value}\r\n",
                            value.len()
                        ));
                    }
                }
                if !req.is_empty() {
                    s.get_mut().write_all(req.as_bytes()).await.unwrap();
                }
                hits
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 5 {
        eprintln!(
            "usage: hitratio <oxi|mc|lru|s3|lib> <addr|items|bytes/shards> <workload|fill> <requests> [warmup]"
        );
        std::process::exit(2);
    }
    let n: usize = a[4].parse().unwrap();
    let warm: usize = a.get(5).map(|s| s.parse().unwrap()).unwrap_or(n / 5);
    let value = "v".repeat(VALUE_LEN);
    let mut be = match a[1].as_str() {
        "oxi" => Backend::Oxi(
            oxicache_client::Client::connect(a[2].parse::<SocketAddr>().unwrap(), "t")
                .await
                .unwrap(),
        ),
        "mc" => {
            let s = TcpStream::connect(&a[2]).await.unwrap();
            s.set_nodelay(true).unwrap();
            Backend::Mc(BufReader::with_capacity(1 << 20, s))
        }
        "lru" => Backend::Lru(Lru {
            cap: a[2].parse().unwrap(),
            last: HashMap::new(),
            order: Default::default(),
            tick: 0,
        }),
        "lib" => {
            let (cap, shards) = a[2].split_once('/').unwrap();
            Backend::Lib(oxicache_server::Cache::new(
                cap.parse().unwrap(),
                shards.parse().unwrap(),
            ))
        }
        "s3" => Backend::S3(S3::new(a[2].parse().unwrap())),
        _ => panic!("backend"),
    };
    let ids = if a[3] == "fill" {
        (ONEOFF..ONEOFF + n as u64).collect()
    } else {
        trace(&a[3], n + warm, 42)
    };
    let t = std::time::Instant::now();
    let (mut hits, mut total) = (0usize, 0usize);
    for (ci, c) in ids.chunks(CHUNK).enumerate() {
        let h = be.chunk(c, &value).await;
        if ci * CHUNK >= warm {
            hits += h;
            total += c.len();
        }
    }
    // Drain memcached's noreply SETs before exiting.
    if let Backend::Mc(s) = &mut be {
        s.get_mut().write_all(b"version\r\n").await.unwrap();
        let mut l = String::new();
        s.read_line(&mut l).await.unwrap();
    }
    if let Backend::Lib(c) = &be {
        eprintln!("{:?}", c.stats());
    }
    println!(
        "{} {} miss_ratio={:.4} hits={} total={} secs={:.1}",
        a[1],
        a[3],
        1.0 - hits as f64 / total.max(1) as f64,
        hits,
        total,
        t.elapsed().as_secs_f64()
    );
}
