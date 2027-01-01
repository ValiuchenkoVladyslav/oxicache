//! What the tests of the process's memory look at it with.
#![allow(dead_code)] // each uses some of it

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// Bytes the process has resident.
pub fn resident() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    // SAFETY: takes no pointers.
    pages * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize
}

/// The most that `taken` returned while `f` ran.
pub fn peak(taken: impl Fn() -> usize + Sync, f: impl FnOnce()) -> usize {
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        let watch = s.spawn(|| {
            let mut most = 0;
            while !done.load(Relaxed) {
                most = most.max(taken());
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
            most
        });
        f();
        done.store(true, Relaxed);
        watch.join().unwrap()
    })
}
