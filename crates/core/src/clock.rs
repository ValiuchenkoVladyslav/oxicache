//! The coarse millisecond clock entry deadlines are measured against.
//!
//! It is read only where a deadline is involved — a write with a TTL, a hit
//! on an entry that has one, a queue walk in a shard that holds some — so a
//! cache that never uses TTLs never reads it. On Linux it is
//! `CLOCK_MONOTONIC_COARSE`, which the vDSO serves from a page the kernel
//! updates every tick: about 3.5 ns a read, against 23 ns for
//! `CLOCK_MONOTONIC`, and no thread of ours ticking. The price is
//! resolution: a deadline is honoured to within one kernel tick (1–4 ms on
//! common `HZ` settings, 10 ms at `HZ=100`), which is what a cache TTL
//! needs.
//!
//! A reading is milliseconds since boot (since first use elsewhere), plus
//! one, so that zero is never a time and can stand for "no deadline".

/// Milliseconds on the coarse monotonic clock, plus one; never zero.
#[inline]
pub fn now() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `ts` is a valid, writable timespec; the coarse monotonic
        // clock exists on every Linux this builds for.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut ts) };
        ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000 + 1
    }
    #[cfg(not(target_os = "linux"))]
    {
        use std::sync::OnceLock;
        use std::time::Instant;
        static ORIGIN: OnceLock<Instant> = OnceLock::new();
        ORIGIN.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn advances_in_milliseconds() {
        let a = now();
        assert!(a >= 1);
        std::thread::sleep(Duration::from_millis(50));
        let b = now();
        // One coarse tick of slack at either end.
        assert!((40..1000).contains(&(b - a)), "{a} -> {b}");
    }
}
