//! Two caches in one process: neither gives up its entries for the other's, and
//! the one that is left is kept within its capacity. Alone in its binary: the
//! memory is the process's.
#![cfg(target_os = "linux")]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use oxicache_core::{Cache, spawn_crawler};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 48 * MIB;

fn cache() -> Arc<Cache> {
    let n = |n| NonZeroUsize::new(n).unwrap();
    Arc::new(Cache::new(n(CAPACITY), n(2)))
}

fn resident() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize
}

fn fill(c: &Cache, bytes: usize, len: usize) {
    let value = vec![7; len];
    for i in 0..(bytes / len) as u32 {
        c.set(&i.to_le_bytes(), &value).unwrap();
    }
}

/// The most the process has resident while `write` runs.
fn peak(write: impl FnOnce()) -> usize {
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        let watch = s.spawn(|| {
            let mut most = 0;
            while !done.load(Relaxed) {
                most = most.max(resident());
                std::thread::sleep(Duration::from_micros(200));
            }
            most
        });
        write();
        done.store(true, Relaxed);
        watch.join().unwrap()
    })
}

#[test]
fn each_keeps_its_entries_and_the_last_its_capacity() {
    let base = resident();
    let first = cache();
    spawn_crawler(&first).unwrap();
    // Without a crawler: that it is there is enough.
    let second = cache();
    for c in [&first, &second, &first] {
        fill(c, CAPACITY * 7 / 8, 1000);
    }
    std::thread::sleep(Duration::from_millis(600));
    for c in [&first, &second] {
        let used = c.used_bytes();
        assert!(used > CAPACITY * 3 / 8, "{} MiB left", used / MIB);
    }

    // Replaced as a program does that reads new settings: the new cache is
    // there before the old one is gone.
    spawn_crawler(&second).unwrap();
    drop(first);
    // Once its crawler has seen to it that it is alone, whenever that runs.
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        std::thread::sleep(Duration::from_millis(600));
        // Small values give way to large ones, at once.
        let most = peak(|| {
            fill(&second, CAPACITY / 2, 40);
            fill(&second, 2 * CAPACITY, 512 << 10);
        });
        let over = most.saturating_sub(base + CAPACITY);
        if over < 8 * MIB {
            break;
        }
        assert!(Instant::now() < end, "{} MiB over", over / MIB);
    }
}
