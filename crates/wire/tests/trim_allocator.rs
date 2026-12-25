//! What a thread's buffers took of the allocator goes back to the kernel, also
//! what lies above all that the thread still has. Alone in its binary: the
//! memory is the process's.
#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::time::{Duration, Instant};

use oxicache_wire::io::{trim_allocator, tune_allocator};

fn resident_mib() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    let kb: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb >> 10
}

#[test]
fn what_a_thread_freed_goes_back() {
    tune_allocator();
    // Not on the first thread, whose arena is of another kind.
    let thread = std::thread::spawn(|| {
        let buffers: Vec<_> = (0..40).map(|_| vec![1u8; 1 << 20]).collect();
        let full = resident_mib();
        assert!(full >= 40, "{full} MiB");
        drop(buffers);
        let start = Instant::now();
        while !trim_allocator() {
            assert!(start.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(50));
        }
        let left = resident_mib();
        assert!(left < full - 30, "{left} of {full} MiB");
    });
    thread.join().unwrap();
}
