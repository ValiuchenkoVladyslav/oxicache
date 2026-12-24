//! What is left in a cache that was full comes to rest. Alone in its binary: the
//! slab is the process's.

use std::num::NonZeroUsize;
use std::sync::Barrier;

use oxicache_core::{Cache, epoch, flush_thread_cache, slab_usage};

/// A few entries are left, in units that are otherwise empty but for chunks that
/// a thread at rest has cached. Those units cannot be given back, and the
/// entries are not moved on from one unit to the next because of it.
#[test]
fn the_last_entries_are_not_moved_again_and_again() {
    const ENTRIES: u32 = 200_000;
    let n = |n| NonZeroUsize::new(n).unwrap();
    let c = Cache::new(n(256 << 20), n(1));
    let value = [7u8; 1000];
    for i in 0..ENTRIES {
        c.set(&i.to_le_bytes(), &value).unwrap();
    }
    let stay = |i: u32| i.is_multiple_of(50_000);
    let cached = |i: u32| i % 10_000 == 5000;
    let (rests, over) = (Barrier::new(2), Barrier::new(2));
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in (0..ENTRIES).filter(|&i| cached(i)) {
                assert!(c.del(&i.to_le_bytes()));
            }
            (0..4).for_each(|_| epoch::pin().flush());
            rests.wait();
            over.wait();
        });
        rests.wait();
        for i in (0..ENTRIES).filter(|&i| !stay(i) && !cached(i)) {
            assert!(c.del(&i.to_le_bytes()));
        }
        let tick = || {
            epoch::pin().flush();
            flush_thread_cache();
            c.rebalance();
            c.relocate();
        };
        let before = slab_usage().moved;
        (0..200).for_each(|_| tick());
        let moved = slab_usage().moved - before;
        over.wait();
        // Once would do. They may be moved with others that are deleted later.
        assert!(moved < 100 * value.len(), "{moved} bytes moved");
    });
    assert_eq!(c.len(), (0..ENTRIES).filter(|&i| stay(i)).count());
}
