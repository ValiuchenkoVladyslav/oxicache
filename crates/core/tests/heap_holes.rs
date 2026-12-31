//! What the allocator holds free between what is in use does not take the process
//! over its capacity. Alone in its binary: the memory is the process's.
#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::num::NonZeroUsize;
use std::sync::Arc;

use oxicache_core::{Cache, measure, spawn_crawler};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 64 * MIB;

fn resident() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize
}

#[test]
fn free_pages_of_the_allocator_go_before_the_ceiling_does() {
    let n = |n| NonZeroUsize::new(n).unwrap();
    let base = resident();
    let c = Arc::new(Cache::new(n(CAPACITY), n(4)));
    let crawler = spawn_crawler(&c).unwrap();
    let (mut ends, mut last, mut peak) = (Vec::new(), Vec::new(), 0);
    // Each is longer than what the ones before it have left free, so it goes behind
    // them: four times the capacity in all, with next to nothing in use.
    for len in (32 << 10..100 << 10).step_by(16) {
        let mut end = std::mem::replace(&mut last, vec![1u8; len]);
        end.truncate(16);
        end.shrink_to_fit();
        ends.push(end);
        measure();
        c.set(&len.to_be_bytes(), &[1; 100]).unwrap();
        peak = peak.max(resident());
    }
    let peak = peak - base;
    assert!(peak < CAPACITY + 8 * MIB, "{} MiB", peak / MIB);
    drop(c);
    crawler.join().unwrap();
}
