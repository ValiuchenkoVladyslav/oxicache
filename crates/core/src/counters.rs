//! GET and DEL counters, striped by thread.
//!
//! Every lookup counts itself, so a counter shared by the threads that read
//! a shard is a cache line every one of them writes: under a hot key all
//! readers hit one shard and take turns owning its line, and with keys
//! spread evenly the line a GET increments was usually last written by
//! another thread. Each thread instead counts on a line of its own, chosen
//! once per thread, and [`Cache::stats`](super::Cache::stats) adds the
//! lines up. Threads beyond the stripe count share lines; the counts stay
//! exact, since the adds are atomic.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

/// Most stripes a cache keeps: 128 bytes each.
const MAX_STRIPES: usize = 1024;

#[derive(Default)]
#[repr(align(128))]
struct Stripe {
    get_hits: AtomicU64,
    get_misses: AtomicU64,
    del_hits: AtomicU64,
    del_misses: AtomicU64,
}

pub(crate) struct Counters {
    stripes: Box<[Stripe]>,
    mask: usize,
}

/// Totals of all stripes.
#[derive(Clone, Copy, Default)]
pub(crate) struct Totals {
    pub get_hits: u64,
    pub get_misses: u64,
    pub del_hits: u64,
    pub del_misses: u64,
}

static NEXT_THREAD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's number, `usize::MAX` until it first counts.
    static THREAD: Cell<usize> = const { Cell::new(usize::MAX) };
}

#[inline]
fn thread_number() -> usize {
    THREAD.with(|t| {
        let n = t.get();
        if n != usize::MAX {
            return n;
        }
        let n = NEXT_THREAD.fetch_add(1, Relaxed) & (usize::MAX >> 1);
        t.set(n);
        n
    })
}

/// Add `n` to `counter`; zero skips the line.
#[inline]
fn add_nonzero(counter: &AtomicU64, n: u64) {
    if n > 0 {
        counter.fetch_add(n, Relaxed);
    }
}

impl Counters {
    /// Enough stripes for `threads` threads to count on lines of their own.
    pub fn new(threads: usize) -> Self {
        let n = threads.clamp(1, MAX_STRIPES).next_power_of_two();
        Self {
            stripes: (0..n).map(|_| Stripe::default()).collect(),
            mask: n - 1,
        }
    }

    #[inline]
    fn mine(&self) -> &Stripe {
        // SAFETY: `mask = stripes.len() - 1` and the length is a power of two.
        unsafe { self.stripes.get_unchecked(thread_number() & self.mask) }
    }

    #[inline]
    pub fn gets(&self, hits: u64, misses: u64) {
        let s = self.mine();
        add_nonzero(&s.get_hits, hits);
        add_nonzero(&s.get_misses, misses);
    }

    #[inline]
    pub fn dels(&self, hits: u64, misses: u64) {
        let s = self.mine();
        add_nonzero(&s.del_hits, hits);
        add_nonzero(&s.del_misses, misses);
    }

    /// Sum every stripe. Point-in-time, not a snapshot.
    pub fn totals(&self) -> Totals {
        let mut t = Totals::default();
        for s in &self.stripes {
            t.get_hits += s.get_hits.load(Relaxed);
            t.get_misses += s.get_misses.load(Relaxed);
            t.del_hits += s.del_hits.load(Relaxed);
            t.del_misses += s.del_misses.load(Relaxed);
        }
        t
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threads_count_into_one_total() {
        let c = std::sync::Arc::new(Counters::new(2));
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let c = c.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        c.gets(1, 2);
                        c.dels(0, 1);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let t = c.totals();
        assert_eq!(
            (t.get_hits, t.get_misses, t.del_hits, t.del_misses),
            (8000, 16000, 0, 8000)
        );
    }
}
