//! Probabilistic early refresh (XFetch: Vattani, Chierichetti and Lowenstein,
//! "Optimal Probabilistic Cache Stampede Prevention", VLDB 2015).
//!
//! A write may ask for it with a window `w` (XFetch's δ·β: about how long
//! the value takes to recompute). A reader that finds such an entry `r`
//! milliseconds before its deadline is answered a miss with probability
//! `exp(-r / w)`, each reader drawing for itself; the one that draws it
//! recomputes and rewrites the key while the others still hit, so the key
//! is refreshed a little before it would expire, at a random time, and a
//! hot key's readers do not all miss together when it does.
//!
//! The window lives in the entry header's spare bits as one byte (see
//! [`code`]), so asking for it costs no memory. Readers of entries without
//! it pay nothing more than they did; those with it draw a random number
//! only within 37 windows of the deadline, beyond which `exp(-r / w)` is
//! below what a draw can resolve.

use std::cell::Cell;

/// The longest window a code holds, about 46.6 days, in milliseconds.
pub const MAX_WINDOW_MS: u64 = window(u8::MAX);

/// The one-byte code of a window of `ms` milliseconds: a float with five
/// bits of exponent and three of mantissa, so a window is kept to within
/// 1/8 below what was asked for, from 1 ms to [`MAX_WINDOW_MS`] (longer is
/// that). 0 is no early refresh, and so is a window of 0.
#[inline]
pub const fn code(ms: u64) -> u8 {
    if ms == 0 {
        return 0;
    }
    let ms = if ms > MAX_WINDOW_MS {
        MAX_WINDOW_MS
    } else {
        ms
    };
    let e = 63 - ms.leading_zeros();
    let m = if e >= 3 {
        (ms >> (e - 3)) & 7
    } else {
        (ms << (3 - e)) & 7
    };
    let c = (e << 3) as u64 | m;
    // A window under 2 ms codes as 0 or 1 by its mantissa: both are 1 ms.
    if c == 0 { 1 } else { c as u8 }
}

/// The window, in milliseconds, of a code other than 0.
#[inline]
pub const fn window(code: u8) -> u64 {
    ((8 | (code as u64 & 7)) << (code >> 3)) >> 3
}

/// Whether a reader `remaining` milliseconds (at least 1) before an entry's
/// deadline is to refresh it, for an entry whose window has `code` (not 0).
#[inline(always)]
pub fn refresh(remaining: u64, code: u8) -> bool {
    let w = window(code);
    // `-ln u` of a draw is at most 53 ln 2 < 37: no draw picks this reader.
    if remaining >= w.saturating_mul(37) {
        return false;
    }
    draw(remaining, w)
}

/// XFetch's test: `remaining <= w * -ln(u)`, `u` uniform in (0, 1]: here
/// `u = x / 2^53` for `x` uniform in `1..=2^53`.
#[cold]
#[inline(never)]
fn draw(remaining: u64, w: u64) -> bool {
    let x = (next() >> 11) + 1;
    remaining as f64 <= w as f64 * (53.0 * LN_2 - ln(x))
}

const LN_2: f64 = std::f64::consts::LN_2;

/// `ln(x)` for `x >= 1`, to within 1e-6: not `f64::ln`, which would link
/// `libm`, whose pages a process maps at start (some 300 KiB resident) for
/// this alone. `x = 2^e * m` with `m` in [1, 2), and `ln m` from the series
/// of `2 atanh(t)`, `t = (m - 1) / (m + 1)` below 1/3.
#[inline]
fn ln(x: u64) -> f64 {
    let e = 63 - x.leading_zeros();
    // Exact: dividing by a power of two.
    let m = x as f64 / (1u64 << e) as f64;
    let t = (m - 1.0) / (m + 1.0);
    let t2 = t * t;
    let series =
        t * (2.0 + t2 * (2.0 / 3.0 + t2 * (2.0 / 5.0 + t2 * (2.0 / 7.0 + t2 * (2.0 / 9.0)))));
    f64::from(e) * LN_2 + series
}

thread_local! {
    /// xorshift64* state; 0 until the thread's first draw seeds it.
    static RNG: Cell<u64> = const { Cell::new(0) };
}

/// The next number of this thread's generator.
#[inline]
fn next() -> u64 {
    RNG.with(|s| {
        let mut x = s.get();
        if x == 0 {
            // Threads start apart: the state's address differs per thread,
            // the clock per process.
            let seed = (s as *const Cell<u64> as u64) ^ super::clock::now().rotate_left(32);
            // 2^64 over the golden ratio: odd, and without a pattern in its bits.
            x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        }
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        s.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_keep_windows_to_an_eighth() {
        assert_eq!(code(0), 0);
        assert_eq!(window(code(1)), 1);
        for ms in (1..100_000).chain([1 << 20, 3_600_000, 86_400_000, MAX_WINDOW_MS]) {
            let w = window(code(ms));
            assert!(w <= ms && w * 9 >= ms * 8, "{ms} -> {w}");
        }
        assert_eq!(code(u64::MAX), u8::MAX);
        assert_eq!(MAX_WINDOW_MS, 15 << 28);
        // Every code above 0 is a window of at least 1 ms, rising.
        for c in 1..u8::MAX {
            assert!(window(c) >= 1 && window(c) <= window(c + 1));
        }
    }

    #[test]
    fn ln_is_close_enough() {
        let mut x = 1u64;
        while x <= 1 << 53 {
            for y in [x, x + x / 3, x + x / 2, x + x / 3 * 2] {
                let err = (ln(y) - (y as f64).ln()).abs();
                assert!(err < 1e-6, "ln {y}: {err}");
            }
            x *= 2;
        }
        assert_eq!(ln(1), 0.0);
    }

    #[test]
    fn refreshes_more_often_nearer_the_deadline() {
        let c = code(1000);
        let w = window(c) as f64;
        let rate = |r: u64| (0..20_000).filter(|_| refresh(r, c)).count() as f64 / 20_000.0;
        for r in [1, 500, 1000, 3000] {
            let want = (-(r as f64) / w).exp();
            assert!(
                (rate(r) - want).abs() < 0.02,
                "at {r}: {} vs {want}",
                rate(r)
            );
        }
        assert_eq!(rate(37 * window(c)), 0.0);
        assert_eq!(rate(u64::MAX), 0.0);
    }
}
