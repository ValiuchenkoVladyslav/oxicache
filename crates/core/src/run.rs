//! Which shard each key of a run is in, to go through a run shard by shard.
//!
//! The shards of the keys are random, so a branch on whether a key is in the
//! one at hand is taken or not at random too, and the CPU guesses it wrong
//! for about one key a pass. The numbers of the shards are compared all at
//! once here, and what is walked is a mask of those that are the same.

/// Keys a [`Shards`] has room for.
pub(super) const MAX: usize = u32::BITS as usize;

/// The number of the shard of each key of a run of up to [`MAX`]. A cache
/// has 65536 shards at most.
#[repr(align(16))]
pub(super) struct Shards([u16; MAX]);

impl Shards {
    #[inline(always)]
    pub(super) const fn new() -> Self {
        Self([0; MAX])
    }

    /// Key `i` is in `shard`.
    #[inline(always)]
    pub(super) fn set(&mut self, i: usize, shard: usize) {
        debug_assert!(shard <= u16::MAX as usize);
        self.0[i] = shard as u16;
    }

    /// The shard of key `i`.
    #[inline(always)]
    pub(super) fn of(&self, i: usize) -> usize {
        self.0[i].into()
    }

    /// Take, of the keys `left`, those in the shard of the first of them:
    /// the shard's number and the keys.
    #[inline(always)]
    pub(super) fn take(&self, left: &mut Keys) -> Option<(usize, Keys)> {
        let shard = self.0[left.clone().next()?];
        let same = left.0 & self.all_in(shard);
        left.0 ^= same;
        Some((shard.into(), Keys(same)))
    }

    /// The keys in `shard`, a bit each.
    #[inline(always)]
    fn all_in(&self, shard: u16) -> u32 {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: SSE2 is part of the x86_64 baseline; the four loads are
        // within the array and aligned as it is.
        unsafe {
            use std::arch::x86_64::*;
            let at = self.0.as_ptr().cast::<__m128i>();
            let want = _mm_set1_epi16(shard.cast_signed());
            // A byte of ones for each key of 16 that is in the shard.
            let same = |i| {
                let [a, b] = [i, i + 1].map(|i| _mm_cmpeq_epi16(_mm_load_si128(at.add(i)), want));
                _mm_movemask_epi8(_mm_packs_epi16(a, b)).cast_unsigned()
            };
            same(0) | same(2) << 16
        }
        #[cfg(not(target_arch = "x86_64"))]
        self.0
            .iter()
            .rev()
            .fold(0, |m, &s| m << 1 | u32::from(s == shard))
    }
}

/// Keys of a run by position, in order.
#[derive(Clone)]
pub(super) struct Keys(u32);

impl Keys {
    /// The first `n`, up to [`MAX`].
    #[inline(always)]
    pub(super) const fn first(n: usize) -> Self {
        debug_assert!(n <= MAX);
        Self(((1u64 << n) - 1) as u32)
    }

    /// Those of them whose bits in `mask` are set.
    #[inline(always)]
    pub(super) const fn and(self, mask: u32) -> Self {
        Self(self.0 & mask)
    }

    /// Those whose bits in `mask` are set.
    #[inline(always)]
    pub(super) const fn of(mask: u32) -> Self {
        Self(mask)
    }
}

impl Iterator for Keys {
    type Item = usize;

    #[inline(always)]
    fn next(&mut self) -> Option<usize> {
        if self.0 == 0 {
            return None;
        }
        let i = self.0.trailing_zeros() as usize;
        self.0 &= self.0 - 1;
        Some(i)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run is gone through in full, each shard once, its keys in order.
    #[test]
    fn a_run_falls_into_its_shards() {
        for (n, shards) in [
            (0, 1),
            (1, 1),
            (16, 1),
            (16, 4),
            (31, 3),
            (32, 7),
            (32, 65536),
        ] {
            let mut at = Shards::new();
            let shard = |i: usize| (i + 1) * 40503 % 65536 % shards;
            for i in 0..n {
                at.set(i, shard(i));
                assert_eq!(at.of(i), shard(i));
            }
            let (mut left, mut seen) = (Keys::first(n), Vec::new());
            let mut was = Vec::new();
            while let Some((s, keys)) = at.take(&mut left) {
                assert!(!was.contains(&s), "shard {s} twice");
                was.push(s);
                let keys: Vec<_> = keys.collect();
                assert!(keys.is_sorted() && !keys.is_empty());
                assert!(keys.iter().all(|&i| shard(i) == s));
                seen.extend(keys);
            }
            seen.sort_unstable();
            assert!(seen.into_iter().eq(0..n), "{n} keys in {shards} shards");
        }
    }

    #[test]
    fn keys_are_the_bits_set() {
        assert!(Keys::of(0).next().is_none());
        assert!(Keys::of(1 << 31 | 0b1010).eq([1, 3, 31]));
        assert!(Keys::first(MAX).eq(0..MAX));
    }
}
