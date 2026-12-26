//! The process of a cache with its background thread stays within the capacity,
//! but for a few MiB, at every moment and whatever is written; and it goes on if
//! that cannot be. Alone in its binary: the memory is the process's.
#![cfg(target_os = "linux")]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use oxicache_core::{Cache, Leased, epoch, make_room, pressed, spawn_crawler};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 96 * MIB;
const WRITERS: usize = 4;
/// What may come on top: each writer may have a value under way when the ceiling
/// is reached, and there are the threads themselves.
const FEW: usize = (WRITERS + 4) * MIB;

fn resident() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize
}

type Write = fn(&Cache, &[u8], &[u8]);

/// The calls that store a value.
const WRITES: [Write; 3] = [
    |c, k, v| c.set(k, v).unwrap(),
    |c, k, v| {
        c.add(k, v, 0).unwrap();
    },
    |c, k, v| {
        let guard = epoch::pin();
        let won = match c.lease_get_in(k, 10_000, &guard) {
            Leased::Won(token) => Some(token),
            _ => None,
        };
        drop(guard);
        if let Some(token) = won {
            c.lease_set(token, k, v, 0).unwrap();
        }
    },
];

/// Each thread writes the cache anew a few times, with values that are all tiny
/// and then all large, and back.
fn flip(c: &Cache, value: &[u8], write: Write) {
    std::thread::scope(|s| {
        for t in 0..WRITERS as u64 {
            s.spawn(move || {
                let mut x = t + 1;
                for (writes, lo, hi) in [
                    (100_000, 1, 32),
                    (300, 64 << 10, MIB),
                    (20_000, 500, 5000),
                    (300, 64 << 10, MIB),
                    (100_000, 1, 32),
                ] {
                    for _ in 0..writes {
                        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        let len = lo + (x >> 40) as usize % (hi - lo);
                        write(c, &(x >> 44).to_be_bytes(), &value[..len]);
                    }
                }
            });
        }
    });
}

#[test]
fn the_process_stays_within_the_capacity() {
    let n = |n| NonZeroUsize::new(n).unwrap();
    let value = vec![7u8; MIB];
    let base = resident();
    let c = Arc::new(Cache::new(n(CAPACITY), n(4)));
    let crawler = spawn_crawler(&c).unwrap();

    let (peak, done) = (AtomicUsize::new(0), AtomicBool::new(false));
    std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(Relaxed) {
                peak.fetch_max(resident(), Relaxed);
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        for write in WRITES {
            flip(&c, &value, write);
        }
        done.store(true, Relaxed);
    });
    let peak = peak.into_inner() - base;
    assert!(peak > CAPACITY / 2, "it was not full: {peak}");
    assert!(peak <= CAPACITY + FEW, "{peak} bytes at its peak");

    // A value of most of the capacity takes their place as it comes in, and stays
    // once it is there, whatever small ones are written beside it. But for one in
    // hundreds, if what gave way to it is not freed yet and there is a little too
    // much for a moment: then it may be next in turn.
    let parts = CAPACITY / 4 * 3 / MIB;
    let mut gone = Vec::new();
    for round in 0..5 {
        let mut v = c.vacant(b"big", parts * MIB, 0).unwrap();
        for _ in 0..parts {
            v.extend(&value);
            // As the server does between two receives.
            if pressed() {
                make_room();
            }
        }
        c.insert(v).unwrap();
        for i in 0..100u64 {
            for j in 0..50 {
                c.set(&(i * 50 + j).to_be_bytes(), &value[..100]).unwrap();
            }
            if c.get(b"big").is_none() {
                gone.push((round, i));
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let taken = resident() - base;
        assert!(taken <= CAPACITY + FEW, "{taken} in round {round}");
    }
    assert!(gone.len() < 2, "gone in these rounds, after: {gone:?}");

    // Something else takes more than all of it: the entries give way, and then
    // writes do not wait for what cannot be, nor are they refused.
    let other = vec![1u8; CAPACITY / 4 * 5];
    std::thread::sleep(Duration::from_millis(600));
    let start = Instant::now();
    for i in 0..5000u64 {
        c.set(&i.to_be_bytes(), &value[..100]).unwrap();
    }
    c.set(b"large", &value).unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    assert!(c.used_bytes() < CAPACITY / 8, "{}", c.used_bytes());

    // And they have it back once that is gone.
    assert_eq!(std::hint::black_box(&other)[MIB], 1);
    drop(other);
    let start = Instant::now();
    let mut i = 0u64;
    while c.used_bytes() < CAPACITY / 4 * 3 {
        c.set(&i.to_be_bytes(), &value[..1000]).unwrap();
        i += 1;
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{}",
            c.used_bytes()
        );
    }
    drop(c);
    crawler.join().unwrap();
}
