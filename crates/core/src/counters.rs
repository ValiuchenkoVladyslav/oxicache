//! GET and DEL counters, striped by thread.
//!
//! Every lookup counts itself, so a counter shared by the threads that read
//! a shard is a cache line every one of them writes: under a hot key all
//! readers hit one shard and take turns owning its line, and with keys
//! spread evenly the line a GET increments was usually last written by
//! another thread. Each thread instead counts on a line of its own, and
//! [`Cache::stats`](super::Cache::stats) adds the lines up.
//!
//! The line is picked by the caller's epoch participant
//! ([`Guard::participant`]), which no other live thread shares. A line
//! only its thread writes needs no locked add: a load and a store do. A
//! locked add is a full barrier on x86, and one per lookup kept the misses
//! of consecutive lookups from overlapping (docs/performance.md, round 34).
//! Participants beyond the owned lines share the rest, with atomic adds,
//! so the counts stay exact.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use super::Stats;
use super::epoch::Guard;

/// Most stripes of each kind a cache keeps: 128 bytes each.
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
    /// One line per participant below its length, written by that
    /// participant alone.
    owned: Box<[Stripe]>,
    /// Lines the participants past `owned` share, by their number under
    /// `mask`.
    shared: Box<[Stripe]>,
    mask: usize,
}

/// Add `n` to a count no other thread writes: a load and a store, without
/// a locked add's full barrier. Zero leaves the line alone.
#[inline(always)]
pub(crate) fn add_unshared(count: &AtomicU64, n: u64) {
    if n > 0 {
        count.store(count.load(Relaxed).wrapping_add(n), Relaxed);
    }
}

impl Counters {
    /// Lines for `threads` threads, with room for as many again that pin
    /// for other reasons (a server's main thread, its crawler, threads that
    /// came and went).
    pub fn new(threads: usize) -> Self {
        let n = threads.clamp(1, MAX_STRIPES).next_power_of_two();
        Self {
            owned: (0..(2 * n).min(MAX_STRIPES))
                .map(|_| Stripe::default())
                .collect(),
            shared: (0..n).map(|_| Stripe::default()).collect(),
            mask: n - 1,
        }
    }

    /// Add to `guard`'s thread's line: `owned`, or one it shares.
    #[inline(always)]
    fn add(&self, guard: &Guard, f: impl Fn(&Stripe) -> [(&AtomicU64, u64); 2]) {
        let i = guard.participant();
        if let Some(s) = self.owned.get(i) {
            for (c, n) in f(s) {
                add_unshared(c, n);
            }
        } else {
            // SAFETY: `mask` is `shared.len() - 1`, a power of two less one.
            let s = unsafe { self.shared.get_unchecked(i & self.mask) };
            for (c, n) in f(s) {
                if n > 0 {
                    c.fetch_add(n, Relaxed);
                }
            }
        }
    }

    #[inline]
    pub fn gets(&self, guard: &Guard, hits: u64, misses: u64) {
        self.add(guard, |s| [(&s.get_hits, hits), (&s.get_misses, misses)]);
    }

    #[inline]
    pub fn dels(&self, guard: &Guard, hits: u64, misses: u64) {
        self.add(guard, |s| [(&s.del_hits, hits), (&s.del_misses, misses)]);
    }

    /// Add every line's counts to `s`. Point-in-time, not a snapshot.
    pub fn add_to(&self, s: &mut Stats) {
        for t in self.owned.iter().chain(self.shared.iter()) {
            s.get_hits += t.get_hits.load(Relaxed);
            s.get_misses += t.get_misses.load(Relaxed);
            s.del_hits += t.del_hits.load(Relaxed);
            s.del_misses += t.del_misses.load(Relaxed);
        }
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
                        let g = crate::epoch::pin();
                        c.gets(&g, 1, 2);
                        c.dels(&g, 0, 1);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let mut t = Stats::default();
        c.add_to(&mut t);
        assert_eq!(
            (t.get_hits, t.get_misses, t.del_hits, t.del_misses),
            (8000, 16000, 0, 8000)
        );
    }
}
