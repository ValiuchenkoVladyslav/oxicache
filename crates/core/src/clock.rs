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
        origin().elapsed().as_millis() as u64 + 1
    }
}

/// [`now`] in microseconds, on the precise clock: never behind it, and
/// ahead by a tick at most. For rate limits, whose buckets may refill
/// several times in a tick; about 23 ns a read.
pub fn now_us() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: as in `now`.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
        (ts.tv_sec as u64 * 1000 + 1) * 1000 + ts.tv_nsec as u64 / 1000
    }
    #[cfg(not(target_os = "linux"))]
    {
        origin().elapsed().as_micros() as u64 + 1000
    }
}

/// What the clocks count from where there is no coarse one.
#[cfg(not(target_os = "linux"))]
fn origin() -> std::time::Instant {
    use std::sync::OnceLock;
    use std::time::Instant;
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    *ORIGIN.get_or_init(Instant::now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// The two clocks are one: a deadline made from the precise reading
    /// means the same moment to a reader of the coarse one.
    #[test]
    fn the_precise_clock_is_the_coarse_one_and_a_tick() {
        for _ in 0..1000 {
            let (coarse, us, after) = (now(), now_us(), now());
            assert!(us / 1000 >= coarse, "{us} us behind {coarse} ms");
            // 10 ms at the longest tick there is, and one of slack.
            assert!(us / 1000 <= after + 11, "{us} us past {after} ms");
        }
    }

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
