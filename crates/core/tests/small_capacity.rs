//! A cache of a few MiB keeps a good part of them for entries, though the
//! threads that use it take as much themselves. Alone in its binary: the memory
//! is the process's.
#![cfg(target_os = "linux")]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use oxicache_core::{Cache, spawn_crawler};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 4 * MIB;

#[test]
fn a_small_cache_keeps_entries() {
    let n = |n| NonZeroUsize::new(n).unwrap();
    let c = Arc::new(Cache::new(n(CAPACITY), n(4)));
    let crawler = spawn_crawler(&c).unwrap();
    // What a server's threads and connections come to.
    let own = vec![1u8; 3 * MIB];
    // Long enough for the background thread to see to the budget a few times.
    for round in 0..8u64 {
        for i in 0..20_000u64 {
            c.set(&(round << 32 | i).to_be_bytes(), &[7; 500]).unwrap();
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(c.used_bytes() > CAPACITY / 4, "{}", c.used_bytes());
    drop(own);
    drop(c);
    crawler.join().unwrap();
}
