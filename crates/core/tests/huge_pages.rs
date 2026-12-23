//! A small cache's memory comes to be on huge pages without the process
//! growing, and still goes back to the kernel in small parts. Alone in its
//! binary: it reads the process's memory, and the slab decides how it takes
//! memory from the first cache made.
#![cfg(target_os = "linux")]

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use oxicache_core::{Cache, epoch, flush_thread_cache, slab_usage};

const MIB: usize = 1 << 20;

/// `field` of the whole process's memory, in bytes.
fn memory(field: &str) -> usize {
    let s = std::fs::read_to_string("/proc/self/smaps_rollup").unwrap();
    let line = s.lines().find(|l| l.starts_with(field)).unwrap();
    let kb: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb << 10
}

/// Whether the kernel makes huge pages of small ones when asked.
fn kernel_can() -> bool {
    let len = 4 * MIB;
    // SAFETY: a fresh mapping, written within its bounds and unmapped.
    unsafe {
        let p = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        );
        assert_ne!(p, libc::MAP_FAILED);
        let at = (p as usize).next_multiple_of(2 * MIB) as *mut libc::c_void;
        std::ptr::write_bytes(at.cast::<u8>(), 1, 2 * MIB);
        let can = libc::madvise(at, 2 * MIB, libc::MADV_COLLAPSE) == 0;
        libc::munmap(p, len);
        can
    }
}

/// The background thread's work, `n` turns of it.
fn turns(c: &Cache, n: usize) {
    for _ in 0..n {
        c.rebalance();
        c.relocate();
        for _ in 0..3 {
            epoch::pin().flush();
        }
        flush_thread_cache();
        c.settle();
    }
}

#[test]
fn small_units_join_and_part() {
    let n = |n| NonZeroUsize::new(n).unwrap();
    let c = Cache::new(n(100 * MIB), n(2));
    let value = |i: u32| [i as u8; 200];
    const KEYS: u32 = 200_000;
    for i in 0..KEYS {
        c.set(&i.to_be_bytes(), &value(i)).unwrap();
    }
    let before = memory("Rss:");
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        // Whoever reads meanwhile finds everything as it was.
        s.spawn(|| {
            while !done.load(Relaxed) {
                for i in (0..KEYS).step_by(100) {
                    assert_eq!(c.get(&i.to_be_bytes()).unwrap().value(), value(i));
                }
            }
        });
        turns(&c, 20);
        done.store(true, Relaxed);
    });
    let mapped = slab_usage().mapped;
    assert!(mapped > 40 * MIB);
    if kernel_can() {
        let huge = memory("AnonHugePages:");
        assert!(huge > mapped - 8 * MIB, "{huge} of {mapped} on huge pages");
    }
    let after = memory("Rss:");
    assert!(after < before + 2 * MIB, "{before} -> {after}");

    // Most of it goes, and with it nearly all of the memory.
    for i in (0..KEYS).filter(|i| !i.is_multiple_of(20)) {
        c.del(&i.to_be_bytes());
    }
    turns(&c, 60);
    let left = memory("Rss:");
    assert!(left < after / 2, "{after} -> {left}");
    for i in (0..KEYS).step_by(20) {
        assert_eq!(c.get(&i.to_be_bytes()).unwrap().value(), value(i));
    }
}
