//! Replay of a production cache trace (`twitter`, `meta` or `wiki`; the
//! formats are in [`crate::format`]) read from stdin, so a trace many
//! gigabytes long is never held in memory.
//!
//! Requests map onto the cache as a look-aside client would:
//!
//! - A GET that misses is followed by a SET of the key with the value size
//!   the trace records for it, as the application that missed would fill it
//!   (`FILL=0` turns this off and applies only the trace's own writes). A
//!   GET whose recorded value size is 0 missed in production too and is not
//!   filled.
//! - The trace's SETs and DELs are applied as they are.
//! - A line that stands for several requests (Meta's `op_count`) is
//!   replayed as that many.
//! - `MAX_VALUE=<bytes>` makes every backend refuse larger values, as
//!   memcached refuses items over its `-I` (1 MiB by default): a GET of one
//!   is not filled, and a SET of one deletes the key, which is what
//!   memcached does with it.
//! - TTLs (Twitter's and Meta's; Wikimedia's trace has none) are applied
//!   by the in-process backends, `lib` and `lrub`, on a clock the trace
//!   drives: before each request the clock is moved to the request's time
//!   (from the first request's), so an entry expires when the trace says,
//!   however fast the replay runs. A write takes the TTL it records; a fill
//!   after a miss takes the TTL of the key's last recorded write, as the
//!   application would give it its usual one (none if no write of it was
//!   seen). Over TCP the servers keep their own clocks, which a replay
//!   cannot drive, so TTLs are not sent to them. `TTL=0` ignores TTLs in
//!   every backend.
//!
//! Over TCP, requests go in chunks, each cut into runs that are sent as one
//! batch: GETs of distinct keys (then the fills for their misses), or a run
//! of writes, which a batch applies in order. A key is never read in the
//! same run that wrote or read it before, so every backend sees the trace's
//! order exactly, as the in-process ones do.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::BufRead;
use std::ops::Range;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

use crate::Backend;
use crate::format::{Format, Kind};

const CHUNK: usize = 64;

struct Op {
    kind: Kind,
    key: String,
    vsize: usize,
    /// When it is made: milliseconds since the trace's first request.
    at: u64,
    /// What a SET or fill gives the entry: milliseconds, 0 for none.
    ttl: u64,
    /// A GET that, on a miss, is filled.
    fill: bool,
    /// Past the warm-up: counted.
    measured: bool,
}

/// The trace on stdin, its format read from `name` and, for the formats
/// that have one, the header line.
fn open(name: &str) -> (Format, impl Iterator<Item = String>) {
    let mut lines = std::io::stdin()
        .lock()
        .lines()
        .map(|l| l.expect("reading the trace from stdin"))
        .peekable();
    let first = lines.peek().cloned().unwrap_or_default();
    let f = Format::open(name, &first).unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2)
    });
    if f.has_header() {
        lines.next();
    }
    (f, lines)
}

/// FNV-1a: the byte LRU and `footprint` keep keys as 64-bit hashes, so a
/// trace with hundreds of millions of keys fits in memory.
fn fnv(key: &[u8]) -> u64 {
    key.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// An exact LRU bounded by bytes (key + value of every resident object, no
/// metadata): the reference line, given the servers' budget with none of
/// their overhead.
///
/// Entries with a TTL expire on the trace's clock ([`LruBytes::now`]): a GET
/// of one misses, and expired entries are dropped before any live one is
/// evicted.
pub struct LruBytes {
    cap: usize,
    used: usize,
    tick: u64,
    /// hash -> (tick of last access, bytes charged, deadline or 0)
    last: HashMap<u64, (u64, usize, u64)>,
    order: BTreeMap<u64, u64>,
    /// (deadline, hash) of every entry with a TTL.
    deadlines: BTreeSet<(u64, u64)>,
    /// The trace's clock, in milliseconds.
    pub now: u64,
    /// Entries dropped because they expired.
    pub expired: u64,
}

impl LruBytes {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            used: 0,
            tick: 0,
            last: HashMap::new(),
            order: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            now: 0,
            expired: 0,
        }
    }

    fn get(&mut self, h: u64) -> bool {
        self.tick += 1;
        if let Some(&(_, _, d)) = self.last.get(&h)
            && d != 0
            && d <= self.now
        {
            self.del(h);
            self.expired += 1;
            return false;
        }
        let Some((t, _, _)) = self.last.get_mut(&h) else {
            return false;
        };
        self.order.remove(t);
        *t = self.tick;
        self.order.insert(self.tick, h);
        true
    }

    /// Store `charge` bytes under `h`, expiring `ttl` ms from now (0: never).
    fn set(&mut self, h: u64, charge: usize, ttl: u64) {
        self.del(h);
        if charge > self.cap {
            return;
        }
        self.tick += 1;
        let deadline = if ttl == 0 { 0 } else { self.now + ttl };
        self.last.insert(h, (self.tick, charge, deadline));
        self.order.insert(self.tick, h);
        if deadline != 0 {
            self.deadlines.insert((deadline, h));
        }
        self.used += charge;
        while self.used > self.cap {
            if let Some(&(d, old)) = self.deadlines.first()
                && d <= self.now
            {
                self.del(old);
                self.expired += 1;
                continue;
            }
            let old = *self
                .order
                .first_key_value()
                .expect("used > 0 means entries")
                .1;
            self.del(old);
        }
    }

    fn del(&mut self, h: u64) {
        if let Some((t, c, d)) = self.last.remove(&h) {
            self.order.remove(&t);
            if d != 0 {
                self.deadlines.remove(&(d, h));
            }
            self.used -= c;
        }
    }
}

/// The in-process cache's clock, driven by the trace: [`Clock::sync`] moves
/// it to a request's time before the request is applied.
struct Clock {
    start: std::time::Instant,
    /// What has been added to the cache's own clock so far.
    added: u64,
}

impl Clock {
    fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
            added: 0,
        }
    }

    /// Make `c`'s clock read the replay's start plus `at` ms: real time
    /// passes too, so only what it has not covered is added. Where the
    /// replay runs slower than the trace (it never does for long), the
    /// cache's clock is ahead of the trace's until the trace catches up.
    fn sync(&mut self, c: &oxicache_core::Cache, at: u64) {
        let real = self.start.elapsed().as_millis() as u64;
        let want = at.saturating_sub(real);
        if want > self.added {
            c.advance(want - self.added);
            self.added = want;
        }
    }
}

/// Value bytes: `'v'` repeated, sliced to each request's size.
#[derive(Default)]
struct Values(String);

impl Values {
    fn reserve(&mut self, n: usize) {
        if self.0.len() < n {
            self.0 = "v".repeat(n.next_power_of_two());
        }
    }

    fn raw(&self, n: usize) -> &str {
        &self.0[..n]
    }

    /// A string whose MessagePack encoding (what oxicache stores) is about
    /// `n` bytes long: the str header is 1, 2, 3 or 5 bytes.
    fn msgpack(&self, n: usize) -> &str {
        let len = match n {
            0..=32 => n.saturating_sub(1),
            33..=257 => n - 2,
            258..=65_538 => n - 3,
            _ => n - 5,
        };
        &self.0[..len]
    }
}

/// Cut a chunk into runs sent as one batch each: GETs of distinct keys, or
/// writes (SET/DEL), which a batch applies in order.
fn runs(ops: &[Op]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut keys: HashSet<&str> = HashSet::new();
    for (i, op) in ops.iter().enumerate() {
        let first = &ops[start];
        let same = match (first.kind, op.kind) {
            (Kind::Get, Kind::Get) => !keys.contains(op.key.as_str()),
            (Kind::Get, _) | (_, Kind::Get) => false,
            _ => true,
        };
        if i > start && !same {
            out.push(start..i);
            start = i;
            keys.clear();
        }
        if op.kind == Kind::Get {
            keys.insert(&op.key);
        }
    }
    if start < ops.len() {
        out.push(start..ops.len());
    }
    out
}

impl Backend {
    /// Apply `ops` in order; `hit[i]` says whether GET `i` hit.
    async fn trace_chunk(&mut self, ops: &[Op], vals: &mut Values, clock: &mut Clock) -> Vec<bool> {
        vals.reserve(ops.iter().map(|o| o.vsize).max().unwrap_or(0));
        let vals = &*vals;
        let mut hit = vec![false; ops.len()];
        match self {
            Backend::Lib(c) => {
                for (op, h) in ops.iter().zip(&mut hit) {
                    maint(c);
                    clock.sync(c, op.at);
                    let k = op.key.as_bytes();
                    let v = vals.raw(op.vsize).as_bytes();
                    match op.kind {
                        Kind::Get => {
                            *h = c.get(k).is_some();
                            if !*h && op.fill {
                                let _ = c.set_ex(k, v, op.ttl);
                            }
                        }
                        Kind::Set => {
                            let _ = c.set_ex(k, v, op.ttl);
                        }
                        Kind::Del => {
                            c.del(k);
                        }
                    }
                }
            }
            Backend::LruBytes(l) => {
                for (op, h) in ops.iter().zip(&mut hit) {
                    l.now = l.now.max(op.at);
                    let k = fnv(op.key.as_bytes());
                    let charge = op.key.len() + op.vsize;
                    match op.kind {
                        Kind::Get => {
                            *h = l.get(k);
                            if !*h && op.fill {
                                l.set(k, charge, op.ttl);
                            }
                        }
                        Kind::Set => l.set(k, charge, op.ttl),
                        Kind::Del => l.del(k),
                    }
                }
            }
            Backend::Oxi(c) => {
                for r in runs(ops) {
                    let run = &ops[r.clone()];
                    let mut b = oxicache_client::Batch::new();
                    if run[0].kind == Kind::Get {
                        let slots: Vec<_> = run.iter().map(|o| b.get::<String>(&o.key)).collect();
                        let out = c.batch(b).await.unwrap();
                        let mut fills = oxicache_client::Batch::new();
                        let mut any = false;
                        for ((s, op), h) in slots.into_iter().zip(run).zip(&mut hit[r]) {
                            // A refused item (it cannot be, for a GET) counts
                            // as a miss.
                            *h = matches!(out.get(s), Ok(Some(_)));
                            if !*h && op.fill {
                                fills.set(&op.key, vals.msgpack(op.vsize)).unwrap();
                                any = true;
                            }
                        }
                        if any {
                            // Values too large for the cache are refused per
                            // item, which is what a client would see.
                            c.batch(fills).await.unwrap();
                        }
                    } else {
                        for op in run {
                            match op.kind {
                                Kind::Set => {
                                    b.set(&op.key, vals.msgpack(op.vsize)).unwrap();
                                }
                                _ => {
                                    b.del(&op.key);
                                }
                            }
                        }
                        c.batch(b).await.unwrap();
                    }
                }
            }
            Backend::Mc(s) => {
                let mut sets = Vec::new();
                for r in runs(ops) {
                    let run = &ops[r.clone()];
                    sets.clear();
                    if run[0].kind == Kind::Get {
                        let mut req = String::from("get");
                        for op in run {
                            req.push(' ');
                            req.push_str(&op.key);
                        }
                        req.push_str("\r\n");
                        s.get_mut().write_all(req.as_bytes()).await.unwrap();
                        let found = read_values(s).await;
                        for (op, h) in run.iter().zip(&mut hit[r]) {
                            *h = found.contains(&op.key);
                            if !*h && op.fill {
                                mc_set(&mut sets, &op.key, vals.raw(op.vsize));
                            }
                        }
                    } else {
                        for op in run {
                            match op.kind {
                                Kind::Set => mc_set(&mut sets, &op.key, vals.raw(op.vsize)),
                                _ => {
                                    sets.extend_from_slice(b"delete ");
                                    sets.extend_from_slice(op.key.as_bytes());
                                    sets.extend_from_slice(b" noreply\r\n");
                                }
                            }
                        }
                    }
                    if !sets.is_empty() {
                        s.get_mut().write_all(&sets).await.unwrap();
                    }
                }
            }
            Backend::Lru(_) => panic!("the trace replay takes `lrub <bytes>`, not `lru <items>`"),
        }
        hit
    }
}

fn mc_set(buf: &mut Vec<u8>, key: &str, value: &str) {
    buf.extend_from_slice(format!("set {key} 0 0 {} noreply\r\n", value.len()).as_bytes());
    buf.extend_from_slice(value.as_bytes());
    buf.extend_from_slice(b"\r\n");
}

/// Read a multiget's answer up to `END`: the keys that were found.
async fn read_values(s: &mut tokio::io::BufReader<tokio::net::TcpStream>) -> HashSet<String> {
    let mut found = HashSet::new();
    let mut line = String::new();
    loop {
        line.clear();
        s.read_line(&mut line).await.unwrap();
        if line == "END\r\n" {
            return found;
        }
        let mut p = line.split_whitespace();
        assert_eq!(p.next(), Some("VALUE"), "{line}");
        let k = p.next().unwrap().to_owned();
        let len: usize = p.nth(1).unwrap().parse().unwrap();
        let mut buf = vec![0; len + 2];
        s.read_exact(&mut buf).await.unwrap();
        found.insert(k);
    }
}

#[derive(Default)]
struct Tally {
    gets: u64,
    hits: u64,
    get_bytes: u64,
    hit_bytes: u64,
    sets: u64,
    dels: u64,
    skipped: u64,
}

/// With `MAINT=<n>`, run the server's background maintenance every `n`
/// requests of the in-process replay.
fn maint(c: &oxicache_core::Cache) {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    static EVERY: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    static N: AtomicUsize = AtomicUsize::new(0);
    let every = *EVERY
        .get_or_init(|| std::env::var("MAINT").map_or(0, |v| v.parse().expect("MAINT: requests")));
    if every == 0 {
        return;
    }
    let n = N.fetch_add(1, Relaxed) + 1;
    // The server's thread fits memory to the capacity every quarter of a
    // second, and moves entries and gives memory back as it goes.
    if n.is_multiple_of(every) {
        c.rebalance();
    }
    if n.is_multiple_of((every / 16).max(1)) {
        c.relocate();
        oxicache_core::epoch::pin().flush();
        oxicache_core::flush_thread_cache();
        c.settle();
    }
}

/// `MAX_VALUE`, the largest value any backend is given; none by default.
fn max_value() -> usize {
    std::env::var("MAX_VALUE").map_or(usize::MAX, |v| v.parse().expect("MAX_VALUE: bytes"))
}

/// Replay the first `warm + n` lines of the trace on stdin, in format
/// `format`, against `be`; only the requests of the last `n` are counted.
pub async fn replay(mut be: Backend, name: &str, format: &str, n: usize, warm: usize) {
    let fill = std::env::var("FILL").map_or(true, |v| v != "0");
    let ttls = std::env::var("TTL").map_or(true, |v| v != "0");
    let max = max_value();
    let mut clock = Clock::new();
    // The trace's time of its first request, in seconds.
    let mut first: Option<u64> = None;
    // The TTL (seconds) of each key's last recorded write, for its fills.
    let mut key_ttl: HashMap<u64, u64> = HashMap::new();
    let t = std::time::Instant::now();
    let (format, mut lines) = open(format);
    let mut vals = Values::default();
    let mut tally = Tally::default();
    let mut chunk: Vec<Op> = Vec::with_capacity(CHUNK);
    let mut seen = 0usize;
    let mut done = false;
    while !done {
        chunk.clear();
        while chunk.len() < CHUNK {
            if seen >= warm + n {
                done = true;
                break;
            }
            let Some(line) = lines.next() else {
                done = true;
                break;
            };
            let measured = seen >= warm;
            seen += 1;
            let Some(req) = format.parse(&line) else {
                tally.skipped += u64::from(measured);
                continue;
            };
            let kind = match req.kind {
                Kind::Set if req.vsize > max => Kind::Del,
                k => k,
            };
            let at = req.time.saturating_sub(*first.get_or_insert(req.time)) * 1000;
            let ttl = if !ttls {
                0
            } else if kind == Kind::Set {
                let h = fnv(req.key.as_bytes());
                if req.ttl == 0 {
                    key_ttl.remove(&h);
                } else {
                    key_ttl.insert(h, req.ttl);
                }
                req.ttl
            } else if kind == Kind::Get && !key_ttl.is_empty() {
                key_ttl.get(&fnv(req.key.as_bytes())).copied().unwrap_or(0)
            } else {
                0
            } * 1000;
            for _ in 0..req.count {
                chunk.push(Op {
                    kind,
                    key: req.key.clone().into_owned(),
                    vsize: req.vsize,
                    at,
                    ttl,
                    fill: kind == Kind::Get && fill && req.vsize > 0 && req.vsize <= max,
                    measured,
                });
            }
        }
        let hit = be.trace_chunk(&chunk, &mut vals, &mut clock).await;
        for (op, h) in chunk.iter().zip(hit) {
            if !op.measured {
                continue;
            }
            match op.kind {
                Kind::Get => {
                    tally.gets += 1;
                    tally.get_bytes += op.vsize as u64;
                    if h {
                        tally.hits += 1;
                        tally.hit_bytes += op.vsize as u64;
                    }
                }
                Kind::Set => tally.sets += 1,
                Kind::Del => tally.dels += 1,
            }
        }
    }
    // Drain memcached's noreply writes before exiting.
    if let Backend::Mc(s) = &mut be {
        s.get_mut().write_all(b"version\r\n").await.unwrap();
        let mut l = String::new();
        s.read_line(&mut l).await.unwrap();
    }
    if seen < warm + n {
        eprintln!(
            "{name}: the trace ended after {seen} of {} requests",
            warm + n
        );
    }
    let ratio = |a: u64, b: u64| {
        if b == 0 {
            0.0
        } else {
            1.0 - a as f64 / b as f64
        }
    };
    // What became of the entries that left, where the backend can tell.
    let left = match &be {
        Backend::Lib(c) => {
            let s = c.stats();
            format!(" evictions={} expired={}", s.evictions, s.expired)
        }
        Backend::LruBytes(l) => format!(" expired={}", l.expired),
        _ => String::new(),
    };
    println!(
        "{name} {} miss_ratio={:.4} byte_miss_ratio={:.4} gets={} hits={} sets={} dels={} skipped={}{left} ttls={} secs={:.1}",
        format.name(),
        ratio(tally.hits, tally.gets),
        ratio(tally.hit_bytes, tally.get_bytes),
        tally.gets,
        tally.hits,
        tally.sets,
        tally.dels,
        tally.skipped,
        if ttls { "on" } else { "off" },
        t.elapsed().as_secs_f64()
    );
}

/// What a cache size should be judged against: requests, distinct keys,
/// their bytes (key + largest recorded value), and the miss ratio of an
/// infinite look-aside cache (each key's first GET, unless a write came
/// first, and GETs that are never filled: they missed in production, or
/// their value is over `MAX_VALUE`). Where the trace records it, also the
/// miss ratio its requests saw in production.
pub fn footprint(format: &str, limit: usize) {
    let max = max_value();
    let (format, lines) = open(format);
    let mut sizes: HashMap<u64, usize> = HashMap::new();
    let (mut nlines, mut reqs, mut gets, mut cold, mut skipped) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut prod_gets, mut prod_hits) = (0u64, 0u64);
    for line in lines.take(limit) {
        nlines += 1;
        let Some(req) = format.parse(&line) else {
            skipped += 1;
            continue;
        };
        let count = req.count as u64;
        reqs += count;
        let h = fnv(req.key.as_bytes());
        let charge = req.key.len() + req.vsize;
        match req.kind {
            Kind::Get => {
                gets += count;
                if let Some(p) = req.prod_hits {
                    prod_gets += count;
                    prod_hits += p as u64;
                }
                match sizes.get_mut(&h) {
                    Some(c) => *c = (*c).max(charge),
                    None if req.vsize > 0 && req.vsize <= max => {
                        cold += 1;
                        sizes.insert(h, charge);
                    }
                    None => cold += count,
                }
            }
            Kind::Set if req.vsize <= max => {
                let c = sizes.entry(h).or_insert(0);
                *c = (*c).max(charge);
            }
            Kind::Set | Kind::Del => {}
        }
    }
    let bytes: usize = sizes.values().sum();
    let prod = if prod_gets > 0 {
        format!(
            " production_miss_ratio={:.4}",
            1.0 - prod_hits as f64 / prod_gets as f64
        )
    } else {
        String::new()
    };
    println!(
        "lines={nlines} requests={reqs} gets={gets} skipped={skipped} keys={} footprint_mib={:.1} mean_object_b={:.0} compulsory_miss_ratio={:.4}{prod}",
        sizes.len(),
        bytes as f64 / 1048576.0,
        bytes as f64 / sizes.len().max(1) as f64,
        cold as f64 / gets.max(1) as f64
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(kind: Kind, key: &str) -> Op {
        Op {
            kind,
            key: key.to_owned(),
            vsize: 1,
            at: 0,
            ttl: 0,
            fill: kind == Kind::Get,
            measured: true,
        }
    }

    #[test]
    fn runs_keep_the_trace_order() {
        use Kind::*;
        let ops = [
            op(Get, "a"),
            op(Get, "b"),
            op(Get, "a"),
            op(Set, "a"),
            op(Del, "b"),
            op(Get, "b"),
        ];
        assert_eq!(runs(&ops), vec![0..2, 2..3, 3..5, 5..6]);
        assert!(runs(&[]).is_empty());
    }

    #[test]
    fn lru_is_bounded_by_bytes() {
        let mut l = LruBytes::new(10);
        l.set(1, 4, 0);
        l.set(2, 4, 0);
        assert!(l.get(1));
        l.set(3, 4, 0);
        assert!(!l.get(2), "least recently used goes first");
        assert!(l.get(1) && l.get(3));
        l.set(4, 11, 0);
        assert!(!l.get(4), "larger than the whole budget");
        l.del(1);
        assert_eq!(l.used, 4);
    }

    #[test]
    fn lru_expires_on_the_trace_clock_and_drops_expired_first() {
        let mut l = LruBytes::new(10);
        l.set(1, 4, 100);
        l.set(2, 4, 0);
        l.now = 99;
        assert!(l.get(1), "live until its deadline");
        assert!(l.get(2));
        l.now = 100;
        // 1 is the most recently used, but expired: it goes, not 2.
        l.set(3, 4, 0);
        assert_eq!(l.expired, 1);
        assert!(l.get(2) && l.get(3));
        l.del(2);
        l.set(4, 4, 50);
        l.now = 150;
        assert!(!l.get(4), "a GET of an expired entry misses");
        assert_eq!((l.expired, l.used), (2, 4));
    }
}
