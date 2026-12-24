//! Which keys get the most requests: a sampled report of the last minute or
//! two, served at `GET /hotkeys`. In a cluster each key lives on one server,
//! so a single hot key can load one server while the others idle, and
//! nothing in the counters says which key it is.
//!
//! Always on, and built to cost next to nothing: about 2 ns a receive
//! (docs/performance.md, round 50). A worker counts down once per receive it serves (`due`: a
//! thread-local decrement and a branch), however many requests that receive
//! carried, and nothing at all is added per request or in the cache. About
//! one receive in `EVERY`, at random gaps so that connections served in
//! turn are not sampled in step, takes the cold path: one of the keys its
//! requests named is picked at random and counted for all of them.
//!
//! What is counted is kept in a Space-Saving summary (Metwally, Agrawal and
//! El Abbadi, ICDT 2005): `KEYS` counters, whatever the number of keys. A
//! key not among them takes the place of the smallest. What a key was
//! counted for since it took its place is a lower bound on its share of the
//! samples, and no key with more than 1 in `KEYS` of them is missed.

use std::cell::Cell;
use std::fmt::Write;
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant};

use oxicache_wire::{self as wire, HEADER_LEN, Op};
use parking_lot::Mutex;

/// Receives per sample, on average.
const EVERY: u32 = 128;
/// Counters per window.
const KEYS: usize = 256;
/// Bytes kept of a key: longer ones are told apart by their hash and
/// reported by this much of them. Bounds the summary to 2 x 64 KiB of keys.
const KEY_KEPT: usize = 256;
/// How long samples are counted into one window. A report covers the
/// current window and the one before.
const WINDOW: Duration = Duration::from_secs(60);
/// Keys in a report, at most.
const TOP: usize = 20;
/// Samples a key needs to be in a report: fewer are chance.
const MIN_SAMPLES: u32 = 4;

thread_local! {
    /// Receives this thread serves before the next sample.
    static LEFT: Cell<u32> = const { Cell::new(0) };
    /// State of the generator the gaps and picks are drawn from; 0 is
    /// unseeded.
    static RNG: Cell<u64> = const { Cell::new(0) };
}

/// Whether the receive just served is to be sampled.
#[inline(always)]
pub(crate) fn due() -> bool {
    LEFT.with(|l| {
        let left = l.get();
        if left == 0 {
            l.set(gap());
            return true;
        }
        l.set(left - 1);
        false
    })
}

/// Receives to let pass before the next sample: uniform over
/// 0..=2 * (EVERY - 1), so that one in EVERY is sampled.
#[cold]
#[inline(never)]
fn gap() -> u32 {
    below(2 * EVERY as usize - 1) as u32
}

/// A random number below `n`, which must not be 0 (xorshift64*).
fn below(n: usize) -> usize {
    RNG.with(|r| {
        let mut x = r.get();
        while x == 0 {
            x = RandomState::new().hash_one(0u8);
        }
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        r.set(x);
        let hi = x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 32;
        ((hi * n as u64) >> 32) as usize
    })
}

/// Call `f` with the key of each request in `(op, body)`: none, one, or one
/// per item of a BATCH or bucket of a TAKE. The ops with a key are listed: the body of an AUTH
/// is the server's token.
fn each_key<'a>(op: u8, body: &'a [u8], f: &mut dyn FnMut(&'a [u8])) {
    let has_key = |op| {
        !matches!(
            Op::from_u8(op),
            None | Some(Op::Auth | Op::Ping | Op::Batch)
        )
    };
    if op == Op::Batch as u8 {
        for (op, body) in wire::frames(body).into_iter().flatten() {
            if has_key(op) {
                f(wire::key_of(op, body));
            }
        }
    } else if op == Op::Take as u8 {
        if let Ok((buckets, n)) = wire::take_body(body) {
            buckets[..n].iter().for_each(|b| f(b.key));
        }
    } else if has_key(op) {
        f(wire::key_of(op, body));
    }
}

#[derive(Clone)]
struct Counter {
    /// Requests and samples counted since the key took it over.
    requests: u64,
    samples: u32,
    /// The key's length, and the first [`KEY_KEPT`] bytes of it.
    len: usize,
    key: Vec<u8>,
}

/// The samples of one [`WINDOW`].
struct Window {
    start: Instant,
    /// Requests the samples stood for, and samples.
    requests: u64,
    samples: u64,
    /// The counters' keys by hash, and the summary's estimates (what a key
    /// was counted for, and what the counter held when it took it over).
    /// Apart from the counters, so that looking for a key, or for the
    /// smallest counter, reads 2 KiB.
    hashes: Vec<u64>,
    counts: Vec<u64>,
    counters: Vec<Counter>,
}

impl Window {
    fn new(start: Instant) -> Self {
        Self {
            start,
            requests: 0,
            samples: 0,
            hashes: Vec::new(),
            counts: Vec::new(),
            counters: Vec::new(),
        }
    }

    fn add(&mut self, hash: u64, key: &[u8], requests: u64) {
        self.requests += requests;
        self.samples += 1;
        if let Some(i) = self.hashes.iter().position(|h| *h == hash) {
            self.counts[i] += requests;
            let c = &mut self.counters[i];
            c.requests += requests;
            c.samples += 1;
            return;
        }
        let i = if self.counters.len() < KEYS {
            self.hashes.push(hash);
            self.counts.push(0);
            self.counters.push(Counter {
                requests: 0,
                samples: 0,
                len: 0,
                key: Vec::new(),
            });
            self.counters.len() - 1
        } else {
            let least = self.counts.iter().min().expect("KEYS counters");
            let at = self.counts.iter().position(|c| c == least);
            at.expect("the least is one of them")
        };
        self.hashes[i] = hash;
        self.counts[i] += requests;
        let c = &mut self.counters[i];
        c.requests = requests;
        c.samples = 1;
        c.len = key.len();
        c.key.clear();
        c.key.extend_from_slice(&key[..key.len().min(KEY_KEPT)]);
    }
}

/// The samples of a server's workers.
#[derive(Default)]
pub struct HotKeys {
    hasher: RandomState,
    /// The current window, then the one before it.
    windows: Mutex<[Option<Window>; 2]>,
}

/// Move on to a new window if the current one is over, and forget what is
/// too old to report.
fn rotate(w: &mut [Option<Window>; 2], now: Instant) {
    let age = |w: &Option<Window>| w.as_ref().map(|w| now.saturating_duration_since(w.start));
    if age(&w[0]).is_some_and(|a| a >= WINDOW) {
        w[1] = w[0].take();
    }
    if age(&w[1]).is_some_and(|a| a >= 2 * WINDOW) {
        w[1] = None;
    }
}

impl HotKeys {
    /// Sample the frames in `input`, all complete and served.
    #[cold]
    #[inline(never)]
    pub(crate) fn sample_frames(&self, input: &[u8]) {
        self.sample(|f| {
            let mut rest = input;
            while let Some((h, r)) = rest.split_first_chunk::<HEADER_LEN>() {
                let (op, len) = wire::decode_header(h);
                let Some((body, r)) = r.split_at_checked(len) else {
                    break;
                };
                each_key(op, body, f);
                rest = r;
            }
        });
    }

    /// Sample one request.
    #[cold]
    #[inline(never)]
    pub(crate) fn sample_request(&self, op: u8, body: &[u8]) {
        self.sample(|f| each_key(op, body, f));
    }

    /// Sample a request for `key`.
    #[cold]
    #[inline(never)]
    pub(crate) fn sample_key(&self, key: &[u8]) {
        self.sample(|f| f(key));
    }

    /// Count one of the keys `keys` names, drawn at random, for all of them.
    fn sample<'a>(&self, keys: impl Fn(&mut dyn FnMut(&'a [u8]))) {
        let mut n = 0;
        keys(&mut |_| n += 1);
        if n == 0 {
            return;
        }
        let (pick, mut i, mut key) = (below(n), 0, &[][..]);
        keys(&mut |k| {
            if i == pick {
                key = k;
            }
            i += 1;
        });
        self.add(key, n as u64, Instant::now());
    }

    fn add(&self, key: &[u8], requests: u64, now: Instant) {
        let hash = self.hasher.hash_one(key);
        // A worker never waits here: if another is counting a sample, or a
        // report is being read, this sample is dropped.
        let Some(mut w) = self.windows.try_lock() else {
            return;
        };
        rotate(&mut w, now);
        w[0].get_or_insert_with(|| Window::new(now))
            .add(hash, key, requests);
    }

    /// The hottest keys of the last one to two minutes, as text: a comment
    /// that says what was sampled, one that names the columns, then a line
    /// of tab-separated columns per key, hottest first.
    pub fn render(&self) -> String {
        self.render_at(Instant::now())
    }

    fn render_at(&self, now: Instant) -> String {
        let (mut requests, mut samples, mut start) = (0, 0, now);
        let mut keys: Vec<(u64, Counter)> = Vec::new();
        {
            let mut w = self.windows.lock();
            rotate(&mut w, now);
            for w in w.iter().flatten() {
                requests += w.requests;
                samples += w.samples;
                start = start.min(w.start);
                keys.extend(w.hashes.iter().copied().zip(w.counters.iter().cloned()));
            }
        }
        // A key both windows have is one key.
        keys.sort_unstable_by_key(|(hash, _)| *hash);
        keys.dedup_by(|(hash_b, b), (hash_a, a)| {
            let same = hash_a == hash_b;
            if same {
                a.requests += b.requests;
                a.samples += b.samples;
            }
            same
        });
        keys.retain(|(_, k)| k.samples >= MIN_SAMPLES);
        keys.sort_unstable_by(|(_, a), (_, b)| (b.requests, &a.key).cmp(&(a.requests, &b.key)));
        keys.truncate(TOP);

        let secs = now.saturating_duration_since(start).as_secs_f64().max(1.0);
        let rate = |sampled: u64| (sampled as f64 * f64::from(EVERY) / secs) as u64;
        let mut out = String::with_capacity(4 << 10);
        let _ = writeln!(
            out,
            "# {samples} samples over {secs:.0} s, about {} requests/s",
            rate(requests)
        );
        out.push_str("# share_percent\trequests_per_second\tsamples\tkey_bytes\tkey\n");
        for (_, k) in &keys {
            let _ = writeln!(
                out,
                "{:.2}\t{}\t{}\t{}\t{}{}",
                100.0 * k.requests as f64 / requests as f64,
                rate(k.requests),
                k.samples,
                k.len,
                k.key.escape_ascii(),
                if k.len > k.key.len() { "..." } else { "" },
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A report's rows, split into columns.
    fn rows(text: &str) -> Vec<Vec<&str>> {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .map(|l| l.split('\t').collect())
            .collect()
    }

    #[test]
    fn finds_the_hot_keys_among_many() {
        let h = HotKeys::default();
        let now = Instant::now();
        // 10 % one key, 3 % another, the rest never repeated.
        for i in 0..20_000u32 {
            match i % 100 {
                0..10 => h.add(b"hot", 1, now),
                10..13 => h.add(b"warm", 1, now),
                _ => h.add(format!("cold:{i}").as_bytes(), 1, now),
            }
        }
        let text = h.render_at(now + Duration::from_secs(10));
        let rows = rows(&text);
        assert_eq!(rows.len(), 2, "{text}");
        assert_eq!((rows[0][4], rows[1][4]), ("hot", "warm"), "{text}");
        // A lower bound, and a close one.
        let share = |r: &[&str]| r[0].parse::<f64>().unwrap();
        assert!((9.5..=10.0).contains(&share(&rows[0])), "{text}");
        assert!((2.5..=3.0).contains(&share(&rows[1])), "{text}");
        assert!(
            text.starts_with("# 20000 samples over 10 s, about 256000 requests/s\n"),
            "{text}"
        );
        let w = h.windows.lock();
        assert_eq!(w[0].as_ref().unwrap().counters.len(), KEYS);
    }

    /// Just short of two seconds are not one, which would double the rate.
    #[test]
    fn a_rate_is_over_all_of_the_time() {
        let h = HotKeys::default();
        let now = Instant::now();
        for _ in 0..19 {
            h.add(b"k", 1, now);
        }
        let text = h.render_at(now + Duration::from_millis(1900));
        assert!(
            text.starts_with("# 19 samples over 2 s, about 1280 requests/s\n"),
            "{text}"
        );
        assert_eq!(rows(&text)[0][1], "1280", "{text}");
    }

    #[test]
    fn windows_merge_then_age_out() {
        let h = HotKeys::default();
        let t = Instant::now();
        let at = |s| t + Duration::from_secs(s);
        for _ in 0..10 {
            h.add(b"a", 1, t);
            h.add(b"b", 1, t);
        }
        for _ in 0..10 {
            h.add(b"a", 1, at(70));
        }
        let text = h.render_at(at(80));
        assert_eq!(rows(&text)[0][2..], ["20", "1", "a"], "{text}");
        assert_eq!(rows(&text)[1][2..], ["10", "1", "b"], "{text}");
        // The first window began over two windows ago: only the second is left.
        let text = h.render_at(at(125));
        assert_eq!(rows(&text).len(), 1, "{text}");
        assert_eq!(rows(&text)[0][2..], ["10", "1", "a"], "{text}");
        assert!(rows(&h.render_at(at(300))).is_empty());
    }

    #[test]
    fn keys_are_escaped_and_long_ones_cut() {
        let h = HotKeys::default();
        let now = Instant::now();
        let long = vec![b'x'; 1000];
        let mut other = long.clone();
        other[999] = b'y';
        for _ in 0..5 {
            h.add(b"a\tb\n\xff", 2, now);
            h.add(&long, 1, now);
        }
        h.add(&other, 1, now);
        let text = h.render_at(now);
        let rows = rows(&text);
        assert_eq!(rows.len(), 2, "one sample is not reported: {text}");
        assert_eq!(rows[0][3..], ["5", r"a\tb\n\xff"]);
        assert_eq!(rows[1][3], "1000");
        assert_eq!(rows[1][4], format!("{}...", "x".repeat(KEY_KEPT)));
        assert_eq!(rows[1][2], "5", "keys that share a prefix are apart");
    }

    #[test]
    fn every_op_with_a_key_and_no_other() {
        let mut batch = wire::BatchEncoder::new();
        batch.get(b"k");
        batch.set(b"k", b"value");
        batch.expire(b"k", 5);
        let bucket = wire::Bucket {
            key: b"k",
            capacity: 1,
            refill_us: 1,
        };
        for (op, body, n) in [
            (Op::Take, wire::encode_take([bucket; 2]), 2),
            (Op::Take, b"junk"[..].into(), 0),
            (Op::Get, b"k"[..].into(), 1),
            (Op::Del, b"k"[..].into(), 1),
            (Op::GetDel, b"k"[..].into(), 1),
            (Op::Persist, b"k"[..].into(), 1),
            (Op::Ttl, b"k"[..].into(), 1),
            (Op::Set, wire::encode_set(b"k", b"v"), 1),
            (Op::SetEx, wire::encode_set_ex(b"k", b"v", 1), 1),
            (Op::SetXf, wire::encode_set_xf(b"k", b"v", 9, 1), 1),
            (Op::Add, wire::encode_set_xf(b"k", b"v", 9, 1), 1),
            (Op::Expire, wire::encode_expire(b"k", 1), 1),
            (Op::Incr, wire::encode_incr(b"k", 1, 1), 1),
            (Op::Decr, wire::encode_incr(b"k", 1, 1), 1),
            (Op::LeaseGet, wire::encode_lease_get(b"k", 1), 1),
            (Op::LeaseSet, wire::encode_lease_set(b"k", b"v", 1, 2, 3), 1),
            (Op::Batch, batch.finish(), 3),
            (Op::Batch, b"junk"[..].into(), 0),
            // Its body is the token.
            (Op::Auth, b"k"[..].into(), 0),
            (Op::Ping, b"k"[..].into(), 0),
        ] {
            let mut keys = Vec::new();
            each_key(op as u8, &body, &mut |k| keys.push(k));
            assert_eq!(keys, vec![b"k"; n], "{op:?}");
        }
        each_key(250, b"k", &mut |_| panic!("an unknown op has no key"));
    }

    #[test]
    fn a_receive_in_every_so_many_is_due() {
        let h = HotKeys::default();
        let n = 1_000_000;
        let samples = (0..n)
            .filter(|_| due())
            .inspect(|_| h.sample_key(b"k"))
            .count();
        let expected = n / EVERY as usize;
        // The spread is about 52 of 7812.
        assert!(samples.abs_diff(expected) < 500, "{samples}");
    }

    /// Pipelined frames: a sample stands for all of them, and which one is
    /// picked follows how often each key is in there.
    #[test]
    fn frames_are_picked_evenly() {
        let mut input = Vec::new();
        for key in [&b"a"[..], b"a", b"a", b"b"] {
            input.extend_from_slice(&wire::encode_header(Op::Get as u8, key.len()));
            input.extend_from_slice(key);
        }
        let h = HotKeys::default();
        for _ in 0..4000 {
            h.sample_frames(&input);
        }
        let text = h.render();
        let rows = rows(&text);
        assert_eq!((rows[0][4], rows[1][4]), ("a", "b"));
        let share: f64 = rows[0][0].parse().unwrap();
        assert!((70.0..80.0).contains(&share), "{text}");
        assert_eq!(h.windows.lock()[0].as_ref().unwrap().requests, 16_000);
    }
}
