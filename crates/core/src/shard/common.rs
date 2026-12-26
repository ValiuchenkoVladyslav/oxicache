//! What the shards of a cache have in common: how much of the budget each has,
//! and the entries that are too large for that.
//!
//! The budget is split evenly, and a shard keeps within its slice by itself: no
//! write waits for another shard, nor counts on a line that all of them write.
//! On its own that would leave no room for an entry larger than a slice,
//! however much the cache has, and one of nearly a slice would push out all else
//! in its shard. So an entry that is large for its shard is *wide*: it is in one
//! shard's index and queues like any other, but charged to all shards alike, an
//! equal [part](Common::part) each. A shard has its slice less its parts of the
//! wide entries there are:
//!
//! - one that is stored has all shards make room for their parts
//!   (`Cache::share_out`), each by evicting what is next in its turn;
//! - one that leaves gives every shard its part back, which each finds out once
//!   it would have to evict something.
//!
//! So a wide entry stays as long as the small ones around it do, as if there were
//! one shard. What it costs is a visit to every shard, by the writes of wide
//! entries alone: next to the copy of a value that long, nothing.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// The share of its shard's bytes that an entry takes at most without being wide
/// (1/8).
pub(super) const WIDE_SHARE: usize = 8;
/// Nor is one whose part would be smaller than this, as long as its shard has space
/// for it: visiting every shard would cost more than the entry.
const MIN_PART: usize = 256;

/// On lines of its own: writes that evict read it, and only those of wide entries
/// and changes of the budget write it.
#[repr(align(128))]
pub(crate) struct Common {
    /// Each shard's part of the budget.
    slice: AtomicUsize,
    /// The parts of all wide entries, summed: what they take off every slice.
    wide: AtomicUsize,
    /// How many shards there are.
    shards: usize,
    /// Where the next [round](Self::round) starts.
    next: AtomicUsize,
}

impl Common {
    /// Of `shards` shards, a power of two, with `slice` bytes each.
    pub fn new(slice: usize, shards: usize) -> Self {
        debug_assert!(shards.is_power_of_two());
        Self {
            slice: AtomicUsize::new(slice),
            wide: AtomicUsize::new(0),
            shards,
            next: AtomicUsize::new(0),
        }
    }

    /// Give each shard `slice` bytes. They go by it once they have
    /// [looked](super::Shard::refit).
    pub fn set_slice(&self, slice: usize) {
        self.slice.store(slice, Relaxed);
    }

    /// What each shard has if there are no wide entries.
    #[inline]
    pub(super) fn slice(&self) -> usize {
        self.slice.load(Relaxed)
    }

    /// What the wide entries take off every slice.
    #[inline]
    pub fn wide(&self) -> usize {
        self.wide.load(Relaxed)
    }

    /// Whether the wide entries alone are over the budget.
    pub fn overflows(&self) -> bool {
        self.wide() > self.slice()
    }

    /// What a shard may be charged, `own` of it the parts of its own wide
    /// entries: its slice less the others'.
    #[inline]
    pub(super) fn room(&self, own: usize) -> usize {
        (self.slice() + own).saturating_sub(self.wide())
    }

    /// What each shard is charged for a wide entry of `cost` bytes.
    #[inline]
    pub(super) fn part(&self, cost: usize) -> usize {
        cost.div_ceil(self.shards)
    }

    /// Whether an entry of `cost` bytes is worth a visit to every shard.
    pub(super) fn worth(&self, cost: usize) -> bool {
        self.part(cost) >= MIN_PART
    }

    /// Whether there is one shard only, which has nothing to share.
    pub(super) fn alone(&self) -> bool {
        self.shards == 1
    }

    /// A wide entry whose part is `part` has joined.
    pub(super) fn join(&self, part: usize) {
        self.wide.fetch_add(part, Relaxed);
    }

    /// One has left.
    pub(super) fn leave(&self, part: usize) {
        self.wide.fetch_sub(part, Relaxed);
    }

    /// Every shard's number once, from another one on each time, so that none is
    /// always the first to give way.
    pub fn round(&self) -> impl Iterator<Item = usize> + use<> {
        let (n, first) = (self.shards, self.next.fetch_add(1, Relaxed));
        (0..n).map(move |i| first.wrapping_add(i) & (n - 1))
    }
}
