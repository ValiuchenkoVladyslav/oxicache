//! Bytes compared and fetched by hand: a key with an entry's, without a
//! call, and a line about to be written.
//!
//! `==` on slices calls libc's `bcmp`, which finds out what the length is
//! by a branch per size class. On keys of mixed lengths those branches miss
//! (~20 cycles each), and a call makes the lookup around it save its
//! registers. Keys are short and their length is known by then, so a few
//! loads that overlap in the middle do, whatever the length in the class:
//! the way ARM's optimized routines and wyhash read their short inputs.

/// A global on cache lines of its own: what one thread writes to a line
/// takes all of it out of the other CPUs' caches, whatever else is there.
/// 128 bytes, since Intel's prefetcher fetches lines in pairs. For the few
/// globals there are, not for what a cache has many of.
#[repr(align(128))]
pub(super) struct Apart<T>(pub T);

impl<T> std::ops::Deref for Apart<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        &self.0
    }
}

/// Hint the CPU to fetch the line at `p` and to own it, as for a store.
#[inline(always)]
pub(super) fn prefetch_write(p: *const u8) {
    // Written out because the compiler only makes it a `prefetchw` where it
    // may assume the CPU has one (it does with `x86-64-v4` or a CPU named),
    // and a prefetch for reading otherwise. CPUs without it, Intel's before
    // Broadwell, take it for a no-op.
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    // SAFETY: a prefetch is a hint: it neither faults nor changes memory,
    // registers or flags.
    unsafe {
        std::arch::asm!("prefetchw [{}]", in(reg) p, options(nostack, preserves_flags, readonly));
    }
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    // SAFETY: as above.
    unsafe {
        std::arch::asm!(
            "prfm pstl1keep, [{}]",
            in(reg) p,
            options(nostack, preserves_flags, readonly),
        );
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    let _ = p;
}

/// Hint the CPU to fetch the lines of `p` that bytes `at`, `at + 64` and so
/// on up to `end` are in.
///
/// Most often two or three. As a range of steps the compiler counts them up
/// front, to do eight at a time, which costs more than they do; it leaves a
/// loop around assembly as it is.
#[inline(always)]
pub(super) fn prefetch_run(p: *const u8, mut at: usize, end: usize) {
    while at < end {
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        // SAFETY: as in `prefetch_write`.
        unsafe {
            std::arch::asm!(
                "prefetcht0 [{} + {}]",
                in(reg) p,
                in(reg) at,
                options(nostack, preserves_flags, readonly),
            );
        }
        #[cfg(not(all(target_arch = "x86_64", not(miri))))]
        super::table::prefetch_addr(p.wrapping_add(at));
        at += 64;
    }
}

/// Where four 16-byte runs begin that cover `len` bytes, 17 to 64: one at
/// each end, and up to 32 bytes the other two repeat them.
#[inline(always)]
const fn quarters(len: usize) -> [usize; 4] {
    // 0 up to 32 bytes, else 16.
    let second = ((len - 1) & 32) >> 1;
    [0, second, len - 16 - second, len - 16]
}

/// Whether the four 16-byte runs at `at` from `a` and from `b` are the same.
///
/// # Safety
/// Both must be valid for reads of 16 bytes at each of `at`.
#[inline(always)]
unsafe fn same_quarters(a: *const u8, b: *const u8, at: [usize; 4]) -> bool {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: SSE2 is part of the x86_64 baseline; the reads are the
    // caller's contract.
    unsafe {
        use std::arch::x86_64::*;
        let [w, x, y, z] = at.map(|at| {
            let (a, b) = (a.add(at).cast(), b.add(at).cast());
            _mm_cmpeq_epi8(_mm_loadu_si128(a), _mm_loadu_si128(b))
        });
        let all = _mm_and_si128(_mm_and_si128(w, x), _mm_and_si128(y, z));
        _mm_movemask_epi8(all) == 0xffff
    }
    #[cfg(not(target_arch = "x86_64"))]
    // SAFETY: the caller's contract.
    unsafe {
        let [w, x, y, z] = at.map(|at| {
            let (a, b) = (a.add(at).cast::<u128>(), b.add(at).cast::<u128>());
            a.read_unaligned() ^ b.read_unaligned()
        });
        w | x | y | z == 0
    }
}

/// Whether the `b.len()` bytes at `a` are `b`.
///
/// # Safety
/// `a` must be valid for reads of `b.len()` bytes.
#[inline(always)]
pub(super) unsafe fn eq(a: *const u8, b: &[u8]) -> bool {
    let (len, b) = (b.len(), b.as_ptr());
    // Whether the words at the two ends of the bytes are the same.
    macro_rules! same_ends {
        ($word:ty) => {{
            let end = len - size_of::<$word>();
            // SAFETY: each use below is for a `len` of a word at least.
            let [first, last] = [0, end].map(|at| unsafe {
                a.add(at).cast::<$word>().read_unaligned()
                    ^ b.add(at).cast::<$word>().read_unaligned()
            });
            first | last == 0
        }};
    }
    match len {
        8..=16 => same_ends!(u64),
        // SAFETY: the quarters are within the `len` bytes.
        17..=64 => unsafe { same_quarters(a, b, quarters(len)) },
        65.. => {
            // Whole blocks of 64 bytes, and the last 64 bytes.
            let mut at = 0;
            loop {
                let from = at.min(len - 64);
                // SAFETY: the block is within the `len` bytes.
                if !unsafe { same_quarters(a, b, [0, 16, 32, 48].map(|q| from + q)) } {
                    return false;
                }
                at += 64;
                if at >= len {
                    return true;
                }
            }
        }
        4..=7 => same_ends!(u32),
        2..=3 => same_ends!(u16),
        // SAFETY: there is a byte.
        1 => unsafe { *a == *b },
        0 => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Equal runs are equal, and one bit off anywhere is seen, at every
    /// length each way of comparing serves; the bytes around a run are not
    /// looked at.
    #[test]
    fn eq_sees_every_byte_and_no_other() {
        for len in 0..=200 {
            let a: Vec<u8> = (0..len + 2).map(|i| i as u8 ^ 0x5a).collect();
            let mut b = a.clone();
            (b[0], b[len + 1]) = (0, 0xff);
            let same = |a: &[u8], b: &[u8]| {
                // SAFETY: `len` bytes from 1 on are in both.
                unsafe { eq(a[1..].as_ptr(), &b[1..=len]) }
            };
            assert!(same(&a, &b), "{len}");
            for i in 1..=len {
                b[i] ^= 1 << (i % 8);
                assert!(!same(&a, &b), "{len}: byte {i}");
                b[i] ^= 1 << (i % 8);
            }
        }
    }
}
