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
//!   (`Cache::share_out`): the shard whose entries cost most evicts what is next in
//!   its turn, which if that is wide too makes the room for all;
//! - one that leaves gives every shard its part back, which each finds out once
//!   it would have to evict something.
//!
//! So a wide entry stays as long as the small ones around it do, as if there were
//! one shard. What it costs is a visit to every shard, by the writes of wide
//! entries alone: next to the copy of a value that long, nothing.
//!
//! # Large entries nobody has read
//!
//! As long as the small ones is too long for most. An entry that costs as much as
//! a thousand others has to be read as often as all of them to be worth its place,
//! and until it is read nothing says that it will be: let in like any other, those
//! read once or never keep out many that are read all the time. So the
//! [*large*](Common::large) entries of RECENT, wide or not, have a [limit](Unread)
//! for all of them together. One that is stored while they are over it takes the
//! place of the oldest of them, not of small ones. If that was too soon, it comes
//! back while its ghost lasts, with one read to its name.
//!
//! What the limit should be depends on the traffic: where nearly every large value
//! is asked for again, but later than that, it does harm. So it is learned, from
//! what becomes of those that were evicted unread. (One that was read, if too little
//! to stay, does not count: its place was put to use.) It goes up by what one costs
//! that comes back, and down by a part of that for each evicted, so it settles where
//! as many come back as make up for that, or at either end: all of the budget, which
//! is no limit and what it starts from, or 1/10 of it. How many it takes goes by how
//! many others each has the place of ([`RETURN_ODDS`]). That is fewer than it would be
//! for the most hits: one large value that is read is worth more bytes than a small
//! one. Where all values are large, as in a CDN, none has the place of many, and there
//! is hardly a limit.
//!
//! What it takes to stay is more for a wide one all along, if it has the place of
//! many: only [sometimes](Common::stays) does one read do for it to go round again
//! when its turn has come to make room for another, or for FREQUENT rather than
//! RECENT when it is back after it was evicted unread.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// The share of its shard's bytes that an entry takes at most without being wide
/// (1/8).
pub(super) const WIDE_SHARE: usize = 8;
/// Nor is one whose part would be smaller than this, up to half of them: visiting
/// every shard would cost more than the entry.
const MIN_PART: usize = 2048;

/// An entry that costs more than this share of the budget is large (1/2048), or if
/// that is less than [`LARGE_MIN`] one that costs more than that; and one that is
/// more than [`WIDE_SHARE`] of a slice.
const LARGE_SHARE: usize = 2048;
/// Of large entries that are evicted unread, one in so many should come back for
/// each other that one has the place of ([`unread_evicted`](Common::unread_evicted));
/// but no more than every second one. For one it is one in 2048, for a hundred one
/// in 20, and from 1024 on every second one.
const RETURN_ODDS: usize = 2048;
/// The same for wide ones, which are more in the way: every shard makes room.
const WIDE_RETURN_ODDS: usize = 512;
/// A wide entry that was read has another turn each time if it has the place of no
/// more than this many others ([`stays`](Common::stays)).
const STAY_ODDS: usize = 64;
/// No large entry costs less: a few pages of memory are not worth a list.
pub(super) const LARGE_MIN: usize = 4096;
/// The least that the large entries nobody has read may take of the budget (1/10).
const UNREAD_LEAST: usize = 10;

/// The share of the capacity from which on one entry has the budget raised
/// (`Cache::admit`) if it is lower than that takes (1/8).
pub const ADMIT_SHARE: usize = 8;
/// The share of the budget that one for which it is not raised may take (1/4).
const LEFT_SHARE: usize = 4;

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
    /// What the budget is at the most.
    capacity: usize,
    /// Where the next [round](Self::round) starts; and counts who may have
    /// [stayed](Self::stays).
    next: AtomicUsize,
    unread: Unread,
}

/// The [large](Common::large) entries in RECENT, over all shards: each has a list of
/// its own. On lines of their own, which only the writes of large entries touch.
#[repr(align(128))]
struct Unread {
    /// What they cost.
    cost: AtomicUsize,
    /// What they may.
    limit: AtomicUsize,
}

impl Common {
    /// Of `shards` shards, a power of two, with `slice` bytes each, for now and at
    /// the most.
    pub fn new(slice: usize, shards: usize) -> Self {
        debug_assert!(shards.is_power_of_two());
        Self {
            slice: AtomicUsize::new(slice),
            wide: AtomicUsize::new(0),
            shards,
            capacity: slice * shards,
            next: AtomicUsize::new(0),
            unread: Unread {
                cost: AtomicUsize::new(0),
                limit: AtomicUsize::new(slice * shards),
            },
        }
    }

    /// Give each shard `slice` bytes. They go by it once they have
    /// [looked](super::Shard::refit).
    pub fn set_slice(&self, slice: usize) {
        let was = self.slice.swap(slice, Relaxed).max(1);
        // As large a share of the budget as before.
        let limit = self.unread.limit.load(Relaxed) as u128 * slice as u128 / was as u128;
        self.unread.limit.store(limit as usize, Relaxed);
    }

    /// The budget: what all shards have.
    fn budget(&self) -> usize {
        self.slice() * self.shards
    }

    /// Whether an entry of `cost` bytes is large: worth so many others that it is to
    /// be read before it takes the place of any.
    pub(super) fn large(&self, cost: usize) -> bool {
        let least = (self.budget() / LARGE_SHARE).min(self.slice() / WIDE_SHARE);
        cost > least.max(LARGE_MIN)
    }

    /// Whether a wide entry of `cost` bytes would not be kept: if it is little of the
    /// capacity but more than a [quarter](LEFT_SHARE) of the budget. That is so low
    /// because others hold the memory, values that clients are slow to send or to
    /// read, and it would take the place of nearly all there is. And for clients that
    /// ask for it and do not read it, it would be held after it has left, on top of
    /// all there is, once for each time it is stored.
    pub(super) fn passes(&self, cost: usize) -> bool {
        cost < self.capacity / ADMIT_SHARE && cost > self.budget() / LEFT_SHARE
    }

    /// Whether the large entries nobody has read are over their limit with `more`
    /// bytes.
    pub fn unread_over(&self, more: usize) -> bool {
        self.unread.cost.load(Relaxed) + more > self.unread.limit.load(Relaxed)
    }

    /// A large entry of `cost` bytes has joined those nobody has read.
    pub(super) fn unread_joins(&self, cost: usize) {
        self.unread.cost.fetch_add(cost, Relaxed);
    }

    /// One is there no longer.
    pub(super) fn unread_leaves(&self, cost: usize) {
        self.unread.cost.fetch_sub(cost, Relaxed);
    }

    /// One was evicted, which cost `cost` where the average is `mean`: or was it too
    /// soon?
    pub(super) fn unread_evicted(&self, cost: usize, wide: bool, mean: usize) {
        let odds = if wide { WIDE_RETURN_ODDS } else { RETURN_ODDS };
        let others = (cost / mean).min(odds / 2);
        let down = cost as u128 * others as u128 / odds as u128;
        self.move_limit(|limit| limit.saturating_sub(down as usize));
    }

    /// Whether a wide entry that costs `cost` stays where the average is `mean`, though
    /// it is its turn to make room for another: always if it does not cost more than
    /// [`STAY_ODDS`] others, and one time in ten if it costs ten times that. What decides
    /// is no more than spread evenly.
    pub(super) fn stays(&self, cost: usize, mean: usize) -> bool {
        let nth = self.next.fetch_add(1, Relaxed) as u64;
        // In 1/2^32: the multiples of the golden ratio.
        let at = nth.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        u128::from(at) * (cost as u128) < (mean as u128 * STAY_ODDS as u128) << 32
    }

    /// It was: it is back.
    pub(super) fn unread_returned(&self, cost: usize) {
        self.move_limit(|limit| limit.saturating_add(cost));
    }

    /// Two at once may come to one of them: it is an estimate.
    fn move_limit(&self, to: impl FnOnce(usize) -> usize) {
        let (limit, budget) = (&self.unread.limit, self.budget());
        let to = to(limit.load(Relaxed)).clamp(budget / UNREAD_LEAST, budget);
        limit.store(to, Relaxed);
    }

    /// What the large entries nobody has read cost, and may.
    #[cfg(test)]
    pub fn unread(&self) -> (usize, usize) {
        let Unread { cost, limit } = &self.unread;
        (cost.load(Relaxed), limit.load(Relaxed))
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

    /// Whether an entry of `cost` bytes in a shard that has `room` is not wide.
    pub(super) fn stays_with_one(&self, cost: usize, room: usize) -> bool {
        self.shards == 1
            || cost <= room / WIDE_SHARE
            || cost <= room / 2 && self.part(cost) < MIN_PART
    }

    /// A wide entry whose part is `part` has joined.
    pub(super) fn join(&self, part: usize) {
        self.wide.fetch_add(part, Relaxed);
    }

    /// One has left.
    pub(super) fn leave(&self, part: usize) {
        self.wide.fetch_sub(part, Relaxed);
    }

    /// How many shards there are.
    pub(super) fn shards(&self) -> usize {
        self.shards
    }

    /// Every shard's number once, from another one on each time, so that none is
    /// always the first to give way.
    pub fn round(&self) -> impl Iterator<Item = usize> + use<> {
        let (n, first) = (self.shards, self.next.fetch_add(1, Relaxed));
        (0..n).map(move |i| first.wrapping_add(i) & (n - 1))
    }
}
