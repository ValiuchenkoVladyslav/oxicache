//! A process that is given little address space (`ulimit -v`) can use it for small
//! entries and for large ones, and does not run out of it for values that are
//! announced and never come. Alone in its binary: the limit is the process's, and
//! so is what is announced.
#![cfg(all(target_os = "linux", not(miri)))]

use std::num::NonZeroUsize;

use oxicache_core::{Cache, Vacant};

const MIB: usize = 1 << 20;
const CAPACITY: usize = 128 * MIB;

/// Let this process have `more` bytes of address space than it has.
fn limit(more: usize) {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().next().unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    let most = (pages * page + more) as libc::rlim_t;
    let l = libc::rlimit {
        rlim_cur: most,
        rlim_max: most,
    };
    // SAFETY: a live rlimit.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &l) }, 0);
}

#[test]
fn little_address_space_serves_every_size() {
    limit(1200 * MIB);
    let cache = Cache::new(
        NonZeroUsize::new(CAPACITY).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    );
    // As small entries come first, so does the slab's part.
    for i in 0..200_000u32 {
        cache.set(&i.to_le_bytes(), &[1; 1000]).unwrap();
    }
    for i in 0..500u32 {
        cache.set(&i.to_le_bytes(), &vec![2; MIB]).unwrap();
    }

    // As many as there is room for, and not one more.
    let len = 32 * MIB;
    let announced: Vec<Vacant> = (0..1000)
        .map_while(|_| cache.vacant(b"announced", len, 0).ok())
        .collect();
    assert!((1..1000).contains(&announced.len()));
    let value = vec![3; len];
    cache.set(b"whole", &value).unwrap();
    assert!(cache.get(b"whole").unwrap().value() == value[..]);

    drop(announced);
    let mut v = cache.vacant(b"announced", len, 0).unwrap();
    v.extend(&value);
    cache.insert(v).unwrap();
    assert!(cache.get(b"announced").unwrap().value() == value[..]);
}
