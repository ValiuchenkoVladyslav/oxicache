//! A full cache whose values keep changing in length holds on to its
//! capacity: what is freed at one length is there for the next. Alone in its
//! binary: the slab is the process's.

use std::num::NonZeroUsize;

use oxicache_core::{Cache, epoch, flush_thread_cache, slab_usage};

const MIB: usize = 1 << 20;
/// Large enough for the slab to take memory a huge page at a time, which it
/// gives back least readily.
const CAPACITY: usize = 130 * MIB;

#[test]
fn a_full_cache_stays_full_while_lengths_drift() {
    const WRITES: u32 = 1_600_000;
    /// Writes for the lengths to go up and back down.
    const SWING: u32 = 1_600_000;
    let n = |n| NonZeroUsize::new(n).unwrap();
    let c = Cache::new(n(CAPACITY), n(1));
    let value = [7u8; 1100];
    let (mut least, mut most) = (usize::MAX, 0);
    let mut x = 1u64;
    for i in 1..=WRITES {
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let phase = i % SWING;
        let up = phase.min(SWING - phase) as usize / (SWING as usize / 1200);
        let len = 20 + up + (x >> 40) as usize % 400;
        c.set(&(x >> 34).to_be_bytes(), &value[..len]).unwrap();
        c.tidy();
        // The background thread's work, a few times for each time the cache
        // is written anew.
        if i % 20_000 == 0 {
            c.rebalance();
            c.relocate();
            epoch::pin().flush();
            flush_thread_cache();
            c.settle();
            most = most.max(slab_usage().mapped);
            if i > WRITES / 4 {
                least = least.min(c.stats().used_bytes);
            }
        }
    }
    assert!(least > CAPACITY / 100 * 85, "down to {least} bytes in use");
    assert!(most <= CAPACITY, "up to {most} bytes resident");
}
