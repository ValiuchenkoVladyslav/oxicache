//! One shard of the cache: the cuckoo [`Index`] for a slice of the key space
//! plus the two queues that decide what stays in it, guarded with the
//! index's single writer by one mutex.
//!
//! The policy is CAR (Bansal & Modha, FAST '04): ARC's adaptive split
//! between recency and frequency, on CLOCK queues, so a hit only sets a
//! bit. On top of it, how much a first hit is worth is learned.
//!
//! - A new key enters RECENT. When room is needed a tail (the next entry to
//!   leave a queue) that was hit moves to the back of FREQUENT and one that
//!   was not is evicted. The tail comes from RECENT while RECENT holds its
//!   target share of the bytes or more, else from FREQUENT.
//! - An eviction leaves a ghost in the index (see [`table`](super::table)).
//!   A key written again while its ghost lasts ([`ghost_life`]) enters
//!   FREQUENT and moves the target: a ghost from RECENT raises it, one from
//!   FREQUENT lowers it.
//! - Two hits move an entry to FREQUENT. Hits in the first [`YOUTH`] writes
//!   after the entry's own count as one between them, so a key read back
//!   by the request that wrote it has one hit however often that happens.
//! - One hit moves it while that has been paying off: the shard tallies
//!   what became of one-hit entries, and admits them while at least one in
//!   [`ONCE_ODDS`] proves wanted ([`Queues::judge`]).
//! - A working set of new keys read in a cycle longer than a ghost lasts is
//!   found by remembering a few of the keys RECENT evicts, by hash
//!   ([`Queues::witness_return`]).
//!
//! Reads never take the mutex: they hit the index and set a hit flag with
//! a relaxed store. Every queue is a plain FIFO; all moves happen at the
//! tails, inside a write.
//!
//! Entries are immutable once created apart from their flags. An entry
//! knows its queue slot: removing one empties the slot, so its memory is
//! free as soon as readers are done with it, and an overwrite puts the new
//! entry in the old one's slot. A queue is compacted only when deletes
//! have left most of its slots empty, and then a few hundred slots at a time.
//!
//! An entry may carry a deadline (milliseconds on the
//! [`clock`](super::clock), in its header, which is 32 bytes with or
//! without, so a TTL costs no memory). Readers treat an entry past it as
//! absent. It is reclaimed — removed from the index, its budget released,
//! counted as expired rather than evicted — wherever the shard next meets
//! it: at the tail of either queue, in a purge of both queues before a live
//! entry is evicted while one may have expired ([`Queues::purge`]), when a
//! reader finds it and the mutex is free, or when the crawler
//! ([`Shard::crawl`]) walks past.

pub(super) mod common;
pub(super) mod gcra;
pub(super) mod incr;
#[cfg(unix)]
pub(super) mod snapshot;

use std::collections::VecDeque;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::num::NonZeroU64;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU8, AtomicU16, AtomicU32, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

use crate::epoch::Guard;
use crate::heap;
use parking_lot::{Mutex, MutexGuard};

use super::counters::add_unshared;
use super::lease::{Grant, Leases};
use super::table::{
    Candidate, EntryRef, Index, Inserted, WARM_LINES, Writer, prefetch_addr, retire_both,
};
use super::{Taken, Ttl, Verdict, early, large, mem, slab};
use common::{Common, LARGE_MIN, WIDE_SHARE};

/// Where RECENT's target starts, as a share of the shard's bytes. ARC
/// starts at none; from the middle the target reaches either extreme in
/// half the ghost hits, which is what keeps a cache much larger than a
/// sliding working set from evicting new keys while it learns.
const START_PCT: usize = 50;
/// Entries' worth of bytes a ghost hit moves the target by, at least. ARC
/// moves one; four follows a workload change four times sooner and costs
/// nothing measurable on stable ones (docs/performance.md, round 23).
const ADAPT: usize = 4;
/// Referenced tails one replacement moves on before it evicts the next tail
/// whatever its bit says, which bounds the mutex hold of the write that
/// follows a long run of reads.
const SWEEP_MAX: usize = 256;
/// Queue slots a [purge](Queues::purge) may walk per write since the last
/// one: what bounds its cost, amortised, when deadlines keep passing.
const PURGE_RATIO: usize = 4;

/// Writes into RECENT for which a new entry stays young, or a quarter of
/// RECENT's length if that is less. Short on purpose: it has to cover a
/// request reading back its own write, not a key that is popular from
/// birth, and the entry it ends on must still be in the CPU cache.
const YOUTH: usize = 64;
/// One-hit entries move to FREQUENT while at least one in this many is
/// wanted again. Low, because the others only hold a FREQUENT slot for one
/// pass (round 23).
const ONCE_ODDS: u32 = 17;
/// The tally of one-hit entries at which a decision is taken; each
/// decision halves the tallies.
const JUDGE_AT: u32 = 256;
/// Keys evicted from RECENT that the shard remembers at a time (see
/// [`Queues::witness_return`]), and how many must come back from the same
/// distance, one after the other, before that distance is taken for the
/// length of a cycle.
const WITNESSES: usize = 4;
const CYCLE_RETURNS: u32 = 3;
/// Evictions from RECENT between one witness and the next, so that they
/// are not keys that were written together and will be again.
const WITNESS_GAP: u64 = 64;

/// `Header::flags`: what readers record of hits (see [`Entry::touch`]) and
/// the writer resets. An entry with this one stays when it reaches a tail:
/// a hit sets it on an entry that has [`HALF`].
const REFERENCED: u8 = 1;
/// One hit short of [`REFERENCED`]. A first hit sets it, and so does the
/// writer on an entry it puts in FREQUENT, where one hit therefore keeps it.
const HALF: u8 = 2;

/// `Header::state` above the queue, written only under the mutex; its bits
/// are clear of the hit flags' so that the two bytes can be shown as one.
/// A new entry's bit until [`YOUTH`] writes later.
const YOUNG: u8 = 4;
/// Moved to FREQUENT on one hit, and not seen at its tail since.
const ADMITTED_ONCE: u8 = 8;
/// The bits of [`Entry::stage`].
const STAGE: u8 = YOUNG | ADMITTED_ONCE;
/// The entry is a counter ([`Entry::counter`]): set when it is built and
/// never changed.
const COUNTER: u8 = 16;
/// The same of a rate limit's bucket ([`Entry::bucket`]).
const BUCKET: u8 = 32;
/// The entry is charged to all shards ([`common`]): set before it joins a queue
/// ([`Queues::weigh`]) and never changed.
const WIDE: u8 = 64;
/// The entry is on the shard's list of the large ones in RECENT
/// ([`Large::unread`]).
const UNREAD: u8 = 128;

/// A ghost's note, two bits. The queue its entry left: the index counts
/// ghosts by this one.
const FROM_FREQUENT: u8 = 1;
/// The entry left RECENT with one hit.
const HIT_ONCE: u8 = 2;

/// Queue an entry is in (the low bits of `Header::state`), also its index
/// into `Queues::fifo`; `DEAD` once it left the index.
const RECENT: u8 = 0;
const FREQUENT: u8 = 1;
const DEAD: u8 = 2;
const QUEUE_MASK: u8 = 3;

/// Evictions a ghost counts for, in a shard of `len` entries: three
/// quarters as many. The index can keep a ghost for longer than the shard
/// takes to turn over, and a key that old coming back says nothing the
/// cache can use: a scan that repeats would be mistaken for a working set.
#[inline]
fn ghost_life(len: usize) -> u64 {
    (len - len / 4) as u64
}

/// An entry whose cost exceeds what the cache takes for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("entry of {cost} bytes exceeds the limit of {capacity} bytes for one")]
pub struct TooLarge {
    pub cost: usize,
    /// The most one may cost: the cache's capacity.
    pub capacity: usize,
}

/// What a write handed to the epoch collector, split by size class because
/// the cache flushes small retirements eagerly and batches large ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Retired {
    /// Entries whose key and value are shorter than [`NT_MIN`].
    pub small: u32,
    /// The longer ones, and their total cost.
    pub large: u32,
    pub large_bytes: usize,
    /// Where the last entry is that was stored and is charged to all shards, 0 if
    /// none was: the shards are yet to make room for it (`Cache::share_out`).
    pub wide: usize,
}

impl Retired {
    #[inline]
    fn one(e: &Entry) -> Self {
        // Not the value alone: a key can be megabytes.
        if e.klen() + e.value_len() < NT_MIN {
            Self {
                small: 1,
                ..Self::default()
            }
        } else {
            Self {
                large: 1,
                large_bytes: e.cost(),
                ..Self::default()
            }
        }
    }
}

impl std::ops::AddAssign for Retired {
    #[inline]
    fn add_assign(&mut self, o: Self) {
        self.small += o.small;
        self.large += o.large;
        self.large_bytes += o.large_bytes;
        if o.wide != 0 {
            self.wide = o.wide;
        }
    }
}

/// Allocation header of an entry. The key bytes follow it, then the value
/// bytes, all in one slab chunk: no fixed-size key slot, no second
/// allocation for long keys. 32 bytes: within one cache line in a chunk
/// that starts on a 32-byte boundary, across two in one that starts 16
/// bytes before a line's end.
#[repr(C)]
struct Header {
    rc: AtomicU32,
    /// Value length; frames cap keys and values far below `u32::MAX`. A
    /// counter's or a bucket's is that of the bytes it keeps, not of its value.
    len: u32,
    /// Atomic only so that the compactor may read it from a chunk that is
    /// being reused while it looks (see [`Shard::relocate`]).
    hash: AtomicU64,
    /// Key length in the low [`KEY_BITS`] bits; above them the code of the
    /// entry's early refresh window ([`early::code`]), 0 for none. Neither
    /// ever changes; read through [`Entry::klen`] and [`Entry::early`].
    klen: u32,
    /// [`REFERENCED`] and [`HALF`].
    flags: AtomicU8,
    /// What only the writer changes, under the mutex: the queue in the low
    /// two bits ([`RECENT`], [`FREQUENT`] or [`DEAD`]), and [`YOUNG`] and
    /// [`ADMITTED_ONCE`]; and [`COUNTER`] or [`BUCKET`], and [`WIDE`], which
    /// never change. Apart from `flags` so that a reader's store of a hit can
    /// never put back a bit the writer has just cleared.
    state: AtomicU8,
    /// Slab class of the allocation, which is its size, or [`LARGE_CLASS`]
    /// for an entry too large for the slab, so `Drop` knows where to return
    /// it. Atomic because the slab reads it from a chunk at any time, to
    /// know the chunk's size ([`slab::CLASS_AT`]); it never changes.
    class: AtomicU16,
    /// The deadline above [`SLOT_BITS`] bits of the entry's queue slot. The
    /// deadline is a clock reading up to [`MAX_DEADLINE`], zero for none;
    /// both are written under the mutex, the deadline only by
    /// [`Shard::expire`]. One word, so the check every lookup makes is one
    /// load and a shift, and a reader racing a change of the deadline sees
    /// the old one or the new.
    when: AtomicU64,
}

const HEADER: usize = std::mem::size_of::<Header>();
const _: () = assert!(HEADER == 32, "entry header must stay 32 bytes");
// The slab reads these two from a chunk it has handed out.
const _: () = assert!(std::mem::offset_of!(Header, class) == slab::CLASS_AT);
const _: () = assert!(std::mem::offset_of!(Header, rc) == slab::RC_AT);
/// Latest deadline an entry is given: 2^40 ms is about 34 years of uptime,
/// so a later one is as good as none.
pub const MAX_DEADLINE: u64 = (1 << 40) - 1;
/// The deadline of an entry given `ttl_ms` at clock reading `now`: 0, no
/// deadline, for a `ttl_ms` of 0, without reading the clock.
#[inline]
pub(super) fn deadline(ttl_ms: u64, now: impl FnOnce() -> u64) -> u64 {
    match ttl_ms {
        0 => 0,
        ms => now().saturating_add(ms).min(MAX_DEADLINE),
    }
}

/// Low bits of a queue slot's sequence number an entry keeps, so the shard
/// finds the slot of an entry it is handed without walking the queue. A
/// queue longer than this many slots has several candidates; the pointer in
/// the slot tells them apart.
const SLOT_BITS: u32 = 24;
const SLOT_MASK: u64 = (1 << SLOT_BITS) - 1;
/// Bits of [`Header::klen`] that hold the key's length; the byte above
/// holds the early refresh code.
const KEY_BITS: u32 = 24;
/// Longest key an entry takes: 16 MiB less a byte.
pub const MAX_KEY: usize = (1 << KEY_BITS) - 1;
/// Values at least this long are copied with non-temporal stores: their
/// destination is a cold, recycled chunk, and streaming past the cache
/// avoids a read-for-ownership per line (2-3x faster on 1-4 KiB copies).
const NT_MIN: usize = 1024;

/// Values from this length on are not prefetched past an entry's first lines
/// ([`Entry::prefetch_rest`]): the server hands those on by reference
/// without reading them, and copies the shorter ones.
const WARM_MAX: usize = 1536;

/// Bytes an entry holds outside its own allocation: its index slot (8 bytes
/// at a load factor between 7/16 and 7/8 after doubling, ~12 on average)
/// and its queue slot (8 bytes in a [`Fifo`] block), rounded up for the
/// partly filled blocks and the old table a resize keeps until the epoch
/// frees it.
const SLOT_OVERHEAD: usize = 24;

/// What an entry of `size` bytes in slab `class` (or [`LARGE_CLASS`]) is
/// charged against the byte budget: everything it makes resident (its
/// chunk, or its pages), so the budget bounds the process's memory, not
/// just payloads.
#[inline]
fn charge(size: usize, class: u16) -> usize {
    let alloc = if class == LARGE_CLASS {
        large::round(size)
    } else {
        slab::class_size(class as usize)
    };
    alloc.saturating_add(SLOT_OVERHEAD)
}

/// [`charge`] for an entry not built yet. Saturating: a length from a
/// caller of [`Cache::vacant`](crate::Cache::vacant) can be anything.
#[inline]
pub(super) fn cost_of(klen: usize, vlen: usize) -> usize {
    let size = HEADER.saturating_add(klen).saturating_add(vlen);
    charge(size, slab::class_of(size).map_or(LARGE_CLASS, |c| c as u16))
}

/// Longest value of an entry with a [cell](Entry::cell): the widest word,
/// and up to 7 bytes to align it.
const MAX_CELL: usize = 15;

/// The word a counter or a rate limit's bucket keeps its number in. Those
/// narrower than 64 bits hold no number below 0.
#[derive(Clone, Copy)]
enum Cell<'a> {
    U8(&'a AtomicU8),
    U16(&'a AtomicU16),
    U32(&'a AtomicU32),
    U64(&'a AtomicU64),
}

impl Cell<'_> {
    #[inline(always)]
    fn load(self) -> i64 {
        match self {
            Self::U8(a) => a.load(Acquire).into(),
            Self::U16(a) => a.load(Acquire).into(),
            Self::U32(a) => a.load(Acquire).into(),
            Self::U64(a) => a.load(Acquire) as i64,
        }
    }

    /// `false`, with nothing changed, if `n` does not fit.
    #[inline(always)]
    fn store(self, n: i64) -> bool {
        match self {
            Self::U8(a) => u8::try_from(n).map(|n| a.store(n, Release)).is_ok(),
            Self::U16(a) => u16::try_from(n).map(|n| a.store(n, Release)).is_ok(),
            Self::U32(a) => u32::try_from(n).map(|n| a.store(n, Release)).is_ok(),
            Self::U64(a) => {
                a.store(n as u64, Release);
                true
            }
        }
    }
}

/// A cached item: refcount, metadata, key and value live in one allocation
/// so a hit touches one or two adjacent cache lines. Thin (one pointer) so
/// an index slot can hold it, atomically refcounted. Key and value are
/// immutable once built, but for the number in a cell (a counter's or a bucket's).
pub struct Entry(NonNull<Header>);

// SAFETY: the allocation is immutable after construction apart from atomics.
unsafe impl Send for Entry {}
// SAFETY: as for `Send`: shared access only reads or touches atomics.
unsafe impl Sync for Entry {}

/// An entry's value ([`Entry::value`]): the bytes it holds, or those of the
/// number a counter or a rate limit's bucket had when it was read.
#[derive(Clone, Copy)]
pub enum Value<'a> {
    Bytes(&'a [u8]),
    Number(incr::Encoded),
}

impl std::ops::Deref for Value<'_> {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            Self::Bytes(b) => b,
            Self::Number(n) => n,
        }
    }
}

impl std::fmt::Debug for Value<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(f)
    }
}

impl<T: AsRef<[u8]> + ?Sized> PartialEq<T> for Value<'_> {
    fn eq(&self, other: &T) -> bool {
        **self == *other.as_ref()
    }
}

impl Clone for Entry {
    #[inline]
    fn clone(&self) -> Self {
        let old = self.header().rc.fetch_add(1, Relaxed);
        if old > i32::MAX as u32 {
            std::process::abort();
        }
        Self(self.0)
    }
}

impl Drop for Entry {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: this handle is one count, and goes with it.
        unsafe { self.release(1) };
    }
}

/// The shard's two handles to one entry, the index's and its queue's, given
/// up together: one count of two rather than two of one.
pub(super) struct Both(std::mem::ManuallyDrop<Entry>);

impl Both {
    #[inline]
    pub(super) fn new(a: Entry, b: Entry) -> Self {
        debug_assert!(Entry::ptr_eq(&a, &b));
        std::mem::forget(b);
        Self(std::mem::ManuallyDrop::new(a))
    }
}

impl Drop for Both {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `new` was given two handles and dropped neither.
        unsafe { self.0.release(2) };
    }
}

/// What a reader makes of an entry it found ([`Entry::lapse_by`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lapse {
    /// A hit.
    Live,
    /// Past its deadline: a miss, and the entry is to be reclaimed.
    Expired,
    /// Live, but this read is picked to refresh it early: a miss for this
    /// reader alone, and the entry stays.
    Early,
}

/// [`Header::class`] value of an entry on pages of its own
/// ([`large`]) because it is larger than the slab serves
/// ([`slab::MAX_SLAB`]).
const LARGE_CLASS: u16 = u16::MAX;

/// An entry whose value arrives a part at a time: the key is in place, and
/// the value is written in order straight where it stays, then
/// [`Cache::insert`](crate::Cache::insert) stores it. A large value so
/// never has to be held whole somewhere else first and then copied.
/// Dropped unfilled, it is freed.
pub struct Vacant {
    entry: std::mem::ManuallyDrop<Entry>,
    filled: usize,
    /// For an entry on pages of its own: how many of its bytes, from the
    /// header on, are resident (see [`large::commit`]). Its pages are asked
    /// for as the value arrives, not when it is announced: a client that
    /// names a length and sends nothing must not cost that much memory.
    resident: usize,
    pub(super) ttl: Ttl,
}

/// Bytes of a [`Vacant`]'s value whose pages are asked for ahead of the
/// writer: at first, and at most. In between, as many as have come already.
const VACANT_AHEAD: usize = 64 << 10;
const VACANT_AHEAD_MAX: usize = 256 << 10;

impl Vacant {
    /// Its hash is set when it is [finished](Self::finish), by the cache
    /// that stores it.
    pub(super) fn new(key: &[u8], len: usize, ttl: Ttl) -> Self {
        let (entry, resident) = Entry::alloc(key, len, 0, 0, ttl.early_code(), true);
        Self {
            entry: std::mem::ManuallyDrop::new(entry),
            filled: 0,
            resident,
            ttl,
        }
    }

    /// The entry's whole size, for one on pages of its own.
    fn size(&self) -> usize {
        self.entry.size()
    }

    /// Have the pages of the value's first `upto` bytes resident.
    #[inline]
    fn commit(&mut self, upto: usize) {
        if self.entry.class() == LARGE_CLASS {
            let before = HEADER + self.entry.klen();
            self.resident = large::commit(
                self.entry.0.cast(),
                self.size(),
                self.resident,
                before + upto,
            );
        }
    }

    pub fn key(&self) -> &[u8] {
        self.entry.key()
    }

    /// The value's length, written or not.
    pub(super) fn value_len(&self) -> usize {
        self.entry.value_len()
    }

    /// Bytes of the value still to be written.
    pub fn remaining(&self) -> usize {
        self.value_len() - self.filled
    }

    /// Write the next `data.len()` bytes of the value.
    ///
    /// # Panics
    ///
    /// If that is more than [`remaining`](Self::remaining).
    pub fn extend(&mut self, data: &[u8]) {
        assert!(data.len() <= self.remaining(), "more than the value");
        self.commit(self.filled + data.len());
        // SAFETY: `remaining` bytes from `spare_ptr` are the value's, and
        // only this handle can reach them.
        unsafe { copy_value(self.entry.value_ptr().add(self.filled), data) };
        self.filled += data.len();
    }

    /// Where the next bytes of the value go, and how many the writer may put
    /// there: at least one, if any [remain](Self::remaining). It does not move
    /// until the `Vacant` is dropped or inserted.
    ///
    /// That is not all that remain of a large value, only those whose memory is
    /// there and counted. The kernel, given the rest to receive into, would
    /// make it resident behind the cache's back: with many clients at it, as
    /// much as all of their values together.
    pub fn spare(&mut self) -> (*mut u8, usize) {
        let ahead = self.filled.clamp(VACANT_AHEAD, VACANT_AHEAD_MAX);
        self.commit(self.filled + self.remaining().min(ahead));
        let room = match self.entry.class() {
            LARGE_CLASS => self.resident - HEADER - self.entry.klen() - self.filled,
            _ => usize::MAX,
        };
        let room = room.min(self.remaining());
        // SAFETY: `filled` is at most the value's length.
        (unsafe { self.entry.value_ptr().add(self.filled) }, room)
    }

    /// Count `n` more bytes of the value as written.
    ///
    /// # Safety
    ///
    /// The `n` bytes at [`spare`](Self::spare) must have been written, and
    /// `n` must be at most what it said may be.
    pub unsafe fn added(&mut self, n: usize) {
        debug_assert!(n <= self.remaining());
        self.filled += n;
    }

    /// The entry, with `hash`, the storing cache's hash of its key, and
    /// `deadline` (0 for none).
    ///
    /// # Panics
    ///
    /// If the value is not all written.
    pub(super) fn finish(mut self, hash: u64, deadline: u64) -> Entry {
        assert_eq!(self.remaining(), 0, "the value is not all written");
        debug_assert!(deadline <= MAX_DEADLINE);
        // All of it is resident and counted, as an entry's is (a value of
        // no bytes was never written to).
        self.commit(self.filled);
        // Not published yet: this is the only handle. The hash with an
        // atomic store, as the compactor may read it (see `Entry::alloc`).
        let h = self.entry.header();
        h.hash.store(hash, Relaxed);
        h.when.store(deadline << SLOT_BITS, Relaxed);
        // SAFETY: `self` is forgotten next, so the entry is taken once.
        let entry = unsafe { std::mem::ManuallyDrop::take(&mut self.entry) };
        std::mem::forget(self);
        entry
    }
}

impl Drop for Vacant {
    fn drop(&mut self) {
        if self.entry.class() == LARGE_CLASS {
            // Not every page of it may be resident, which `Entry`'s drop
            // takes for granted.
            // SAFETY: the only handle to the entry, which is used no more.
            unsafe { large::free_reserved(self.entry.0.cast(), self.size(), self.resident) };
        } else {
            // SAFETY: dropped once, here.
            unsafe { std::mem::ManuallyDrop::drop(&mut self.entry) };
        }
    }
}

impl std::fmt::Debug for Vacant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vacant")
            .field("len", &self.entry.header().len)
            .field("filled", &self.filled)
            .finish_non_exhaustive()
    }
}

/// Whether an entry for `key` and a value of `len` bytes costs no more than
/// `capacity` bytes. The header holds the value's length as `u32` and the
/// key's in [`KEY_BITS`], so no cache takes an entry costlier than a 4 GiB
/// value, nor a key over [`MAX_KEY`] bytes.
#[inline(always)]
pub fn check_fits(key: &[u8], len: usize, capacity: usize) -> Result<(), TooLarge> {
    // Most are far from any limit, which takes no exact cost to see: a chunk
    // is less than `STEP` longer than what is in it, or than the shortest.
    const { assert!(slab::MAX_SLAB <= MAX_KEY && slab::MAX_SLAB <= u32::MAX as usize) };
    let size = key.len().saturating_add(len);
    if size <= slab::MAX_SLAB - HEADER && size + SLACK <= capacity {
        return Ok(());
    }
    check_cost(key, len, capacity)
}

/// More than an entry in the slab is charged over its key and its value.
const SLACK: usize = HEADER + slab::MIN_CHUNK + slab::STEP + SLOT_OVERHEAD;

/// [`check_fits`] by what the entry would cost.
#[cold]
#[inline(never)]
fn check_cost(key: &[u8], len: usize, capacity: usize) -> Result<(), TooLarge> {
    // Not `cost_of` a `u32::MAX` value: that is rounded up to a page, and
    // so is the cost of a value a little longer.
    let capacity = capacity.min(HEADER + u32::MAX as usize + SLOT_OVERHEAD);
    let cost = cost_of(key.len(), len);
    if cost > capacity {
        return Err(TooLarge { cost, capacity });
    }
    if key.len() > MAX_KEY {
        // Too long for the header whatever the capacity: as large as the
        // longest key's entry allows.
        let capacity = cost_of(MAX_KEY, 0).min(cost - 1);
        return Err(TooLarge { cost, capacity });
    }
    Ok(())
}

impl Entry {
    /// `deadline` is a [`clock`](super::clock) reading up to
    /// [`MAX_DEADLINE`], or 0 for none.
    #[cfg(test)]
    pub(super) fn new(key: &[u8], value: &[u8], hash: u64, deadline: u64) -> Self {
        Self::with_early(key, value, hash, deadline, 0)
    }

    /// [`new`](Self::new), with the [`early::code`] of the entry's early
    /// refresh window (0 for none; ignored without a deadline).
    pub(super) fn with_early(
        key: &[u8],
        value: &[u8],
        hash: u64,
        deadline: u64,
        early: u8,
    ) -> Self {
        let (e, _) = Self::alloc(key, value.len(), hash, deadline, early, false);
        // SAFETY: `alloc` left room for exactly `value.len()` bytes there.
        unsafe { copy_value(e.value_ptr(), value) };
        e
    }

    /// An entry whose value is the integer `n`, in a [cell](Self::cell).
    pub(super) fn counter(key: &[u8], n: i64, hash: u64, deadline: u64, early: u8) -> Self {
        Self::with_cell(key, (n, incr::encode(n)), hash, deadline, early, COUNTER)
    }

    /// An entry whose value is that of the rate limit bucket whose deadline
    /// is `above` microseconds late, in a [cell](Self::cell).
    pub(super) fn bucket(key: &[u8], above: u16, hash: u64, deadline: u64) -> Self {
        let number = (i64::from(above), gcra::encode(above));
        Self::with_cell(key, number, hash, deadline, 0, BUCKET)
    }

    /// An entry of `kind` whose value is the number `n`, `plain` in
    /// MessagePack. The number is kept in an aligned word after the key, so
    /// that the shard's writer can change it where it is
    /// ([`set_cell`](Self::set_cell)) and a reader sees the old number or the
    /// new; [`value`](Self::value) makes the MessagePack on reading.
    ///
    /// The word is in the smallest chunk that has room for one of `n`, and
    /// is the widest that fits there. That can be a smaller chunk than
    /// `plain` would take. If it is a larger one, which only happens to
    /// numbers below 0, this is an ordinary entry of `plain` instead.
    fn with_cell(
        key: &[u8],
        (n, plain): (i64, incr::Encoded),
        hash: u64,
        deadline: u64,
        early: u8,
        kind: u8,
    ) -> Self {
        let at = HEADER + key.len();
        let end = |w: usize| at.next_multiple_of(w) + w;
        let narrowest = match n {
            0..=0xff => 1,
            0x100..=0xffff => 2,
            0x1_0000..=0xffff_ffff => 4,
            _ => 8,
        };
        let class = slab::class_of(end(narrowest));
        let len = class
            .filter(|&c| slab::class_of(at + plain.len()).is_some_and(|p| c <= p))
            .and_then(|c| {
                let mut widest = [8, 4, 2, 1].map(end).into_iter();
                widest.find(|&end| end <= slab::class_size(c))
            })
            .map(|end| end - at);
        let Some(len) = len else {
            return Self::with_early(key, &plain, hash, deadline, early);
        };
        let e = Self::with_early(key, &[0; MAX_CELL][..len], hash, deadline, early);
        // Not published yet: this is the only handle.
        let s = &e.header().state;
        s.store(s.load(Relaxed) | kind, Relaxed);
        e.cell(kind).expect("just made one").store(n);
        // Or a longer chunk the thread had at hand (see `slab::alloc`).
        debug_assert!(class.is_some_and(|c| c <= usize::from(e.class())));
        e
    }

    /// The number of an entry of one of these `kinds`, [`COUNTER`] and
    /// [`BUCKET`]; `None` for any other.
    #[inline(always)]
    fn cell(&self, kinds: u8) -> Option<Cell<'_>> {
        if self.header().state.load(Relaxed) & kinds == 0 {
            return None;
        }
        let (len, size) = (self.value_len(), self.size());
        // SAFETY: an entry of these kinds ends with its number, a word that
        // `with_cell` put on a multiple of its width from the chunk's start,
        // itself on a multiple of 16. What is before it in the value is
        // shorter than the word, so the value's length tells the width. It
        // is written as an atomic of that width from when the entry is
        // published, and read as one but by the holder of the shard's mutex,
        // which no write can race.
        unsafe {
            let end = self.0.as_ptr().cast::<u8>().add(size);
            Some(match len {
                8.. => Cell::U64(&*end.sub(8).cast()),
                4.. => Cell::U32(&*end.sub(4).cast()),
                2.. => Cell::U16(&*end.sub(2).cast()),
                _ => Cell::U8(&*end.sub(1).cast()),
            })
        }
    }

    /// The number a [counter](Self::counter) holds; `None` for any other
    /// entry.
    #[inline(always)]
    pub(super) fn number(&self) -> Option<i64> {
        self.cell(COUNTER).map(|n| n.load())
    }

    /// The `above` of a [bucket](Self::bucket); `None` for any other entry.
    #[inline]
    pub(super) fn above(&self) -> Option<u16> {
        self.cell(BUCKET).map(|n| n.load() as u16)
    }

    /// Only for the shard's writer: change the number in the cell to `n`,
    /// which is `plain` in MessagePack. `false`, with nothing changed, if the
    /// cell is too narrow, or if an entry of `plain` would be in a smaller
    /// chunk than this one: it is to be replaced then.
    #[inline]
    fn set_cell(&self, n: i64, plain: &[u8]) -> bool {
        let class = slab::class_of(HEADER + self.klen() + plain.len());
        class.is_some_and(|c| usize::from(self.class()) <= c)
            && self.cell(COUNTER | BUCKET).is_some_and(|c| c.store(n))
    }

    /// An entry whose value, `len` bytes, is not written yet: until it is,
    /// nothing may read it. See [`Vacant`].
    ///
    /// With `lazy`, an entry on pages of its own has only the pages of its
    /// header and key resident; the second value returned says how many
    /// bytes that is, for [`large::commit`].
    fn alloc(
        key: &[u8],
        len: usize,
        hash: u64,
        deadline: u64,
        early: u8,
        lazy: bool,
    ) -> (Self, usize) {
        debug_assert!(deadline <= MAX_DEADLINE);
        assert!(key.len() <= MAX_KEY, "key length fits the header");
        let (klen, vlen) = (
            key.len() as u32 | u32::from(early) << KEY_BITS,
            u32::try_from(len).expect("value length fits u32"),
        );
        let size = HEADER + key.len() + len;
        // The slab serves every size it covers, 16-byte aligned; entries
        // beyond it get pages of their own.
        let (p, class, resident) = match slab::alloc(size) {
            Some((p, class)) => (p.cast::<Header>(), class, size),
            None => {
                let (p, done) = large::reserve(size);
                // All of it for a value that is here; for one still to
                // arrive, the header's and the key's pages.
                let upto = if lazy { HEADER + key.len() } else { size };
                let done = large::commit(p, size, done, upto);
                // A large entry's pages are new memory: the slab gives up
                // free pages if that takes the process over its limit.
                slab::relieve();
                (p.cast::<Header>(), LARGE_CLASS, done)
            }
        };
        // SAFETY: the chunk holds `size` bytes; the header is written
        // before use, then the key; the value's bytes are the caller's.
        // Field by field, and the hash, the class and the count with atomic
        // stores: the compactor may read those three while this runs (see
        // `Shard::relocate`), and the count last, which tells it that an
        // entry is here.
        unsafe {
            let h = p.as_ptr();
            std::ptr::addr_of_mut!((*h).len).write(vlen);
            (*std::ptr::addr_of!((*h).hash)).store(hash, Relaxed);
            std::ptr::addr_of_mut!((*h).klen).write(klen);
            std::ptr::addr_of_mut!((*h).flags).write(AtomicU8::new(0));
            std::ptr::addr_of_mut!((*h).state).write(AtomicU8::new(RECENT | YOUNG));
            (*std::ptr::addr_of!((*h).class)).store(class, Relaxed);
            std::ptr::addr_of_mut!((*h).when).write(AtomicU64::new(deadline << SLOT_BITS));
            let data = p.as_ptr().cast::<u8>().add(HEADER);
            std::ptr::copy_nonoverlapping(key.as_ptr(), data, key.len());
            (*std::ptr::addr_of!((*h).rc)).store(1, Relaxed);
            (Self(p), resident)
        }
    }

    /// Give up `n` handles, and free the entry if they were the last.
    ///
    /// If the count is `n`, no other handle is left, and none can appear:
    /// one is only ever made from another (a reader that found the entry
    /// under a pin makes its own from the index's, which is not given up
    /// before that pin is over). So nobody can change the count any more, and
    /// a load and a store do, as in libstdc++'s `shared_ptr`: a locked
    /// instruction would wait for every store before it, and was most of
    /// the time an entry took to free.
    ///
    /// # Safety
    /// The caller owns `n` handles, and uses them no more.
    #[inline(always)]
    unsafe fn release(&self, n: u32) {
        let rc = &self.header().rc;
        // Acquire, with the release of the handles given up on other
        // threads: what they did with the entry is over.
        if rc.load(Acquire) == n {
            rc.store(0, Relaxed);
        } else if rc.fetch_sub(n, Release) == n {
            std::sync::atomic::fence(Acquire);
        } else {
            return;
        }
        let (size, class) = (self.size(), self.class());
        // SAFETY: last handle; nobody else can observe the allocation. The
        // header has nothing to drop, and its count is zero, as the slab
        // wants a free chunk's to be.
        unsafe {
            if class == LARGE_CLASS {
                large::free(self.0.cast(), size);
            } else {
                slab::free(self.0.cast(), class);
            }
        }
    }

    /// A second handle to an entry, [`clone`](Clone::clone) for the one that
    /// has the first alone: nobody else can change the count, so it takes no
    /// locked instruction.
    #[inline]
    fn twin(&mut self) -> Self {
        let rc = &self.header().rc;
        // Acquire, as in `release`.
        if rc.load(Acquire) != 1 {
            return self.clone();
        }
        rc.store(2, Relaxed);
        Self(self.0)
    }

    /// Where the value's bytes go; only for an entry no one else holds.
    fn value_ptr(&self) -> *mut u8 {
        // SAFETY: the value follows the header and the key.
        unsafe { self.0.as_ptr().cast::<u8>().add(HEADER + self.klen()) }
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: valid for the life of any handle.
        unsafe { self.0.as_ref() }
    }

    /// The key's length.
    #[inline(always)]
    fn klen(&self) -> usize {
        (self.header().klen & MAX_KEY as u32) as usize
    }

    /// The code of the early refresh window ([`early::code`]), 0 for none.
    #[inline(always)]
    fn early_code(&self) -> u8 {
        (self.header().klen >> KEY_BITS) as u8
    }

    /// The early refresh window in milliseconds, 0 for none: the window
    /// asked for, to within an eighth below (see [`Ttl::with_early`](crate::Ttl::with_early)).
    #[inline]
    pub fn early(&self) -> u64 {
        match self.early_code() {
            0 => 0,
            c => early::window(c),
        }
    }

    #[inline]
    fn data(&self) -> *const u8 {
        // SAFETY: the key and value bytes follow the header.
        unsafe { self.0.as_ptr().cast::<u8>().add(HEADER) }
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        // SAFETY: `klen` initialised key bytes follow the header.
        unsafe { std::slice::from_raw_parts(self.data(), self.klen()) }
    }

    /// Whether the entry is `key`'s.
    #[inline(always)]
    pub(super) fn has_key(&self, key: &[u8]) -> bool {
        // SAFETY: as long as `key`, by the first half of the test.
        self.klen() == key.len() && unsafe { mem::eq(self.data(), key) }
    }

    /// The value. That of a counter or a bucket is its number at this
    /// moment: read again, it can be another, and longer.
    #[inline]
    pub fn value(&self) -> Value<'_> {
        if let Some(n) = self.cell(COUNTER | BUCKET) {
            let n = n.load();
            return Value::Number(if self.cell(BUCKET).is_some() {
                gcra::encode(n as u16)
            } else {
                incr::encode(n)
            });
        }
        // SAFETY: `len` initialised value bytes follow the key.
        Value::Bytes(unsafe {
            std::slice::from_raw_parts(self.data().add(self.klen()), self.value_len())
        })
    }

    /// Hint the CPU to fetch only the header line: enough for the queue,
    /// flags and [`cost`](Self::cost), which is all a queue walk reads.
    #[inline]
    pub(super) fn prefetch_header(&self) {
        prefetch_addr(self.0.as_ptr().cast());
    }

    /// Hint the CPU to fetch the end of the entry, for a reader of its value:
    /// the lines past the first few, which a lookup prefetches before it
    /// knows the length. Nothing for a value of 1.5 KiB or longer, which a
    /// server hands on without reading it. Reads the header.
    #[inline]
    pub fn prefetch_rest(&self) {
        if self.value_len() < WARM_MAX {
            self.prefetch_from(WARM_LINES);
        }
    }

    /// Hint the CPU to fetch the entry's lines from `line` on, for a write
    /// that lets it go: the chunk is soon a new entry's, most likely one as
    /// long. Nothing for a value of [`NT_MIN`] or longer, which would be
    /// written past the CPU's caches. Reads the header.
    #[inline]
    pub(super) fn prefetch_chunk(&self, line: usize) {
        if self.value_len() < NT_MIN {
            self.prefetch_from(line);
        }
    }

    /// The length of the value's bytes, from the header. Those of a
    /// [cell](Self::cell) are its number's, whatever its value's length.
    #[inline]
    fn value_len(&self) -> usize {
        self.header().len as usize
    }

    /// Bytes of the header, the key and the value.
    #[inline(always)]
    fn size(&self) -> usize {
        HEADER + self.klen() + self.value_len()
    }

    /// Hint the CPU to fetch the lines the entry touches, but for its first
    /// `line`, one at least.
    #[inline]
    fn prefetch_from(&self, line: usize) {
        let size = self.size();
        let p = self.0.as_ptr() as *const u8;
        // In steps from where the entry starts, not from where that line
        // does: how many there are then goes by its size alone, which the
        // CPU predicts, and not by where in a line it is, which it cannot.
        mem::prefetch_run(p, line * 64, size);
        prefetch_addr(p.wrapping_add(size - 1));
    }

    /// The deadline, 0 for none.
    #[inline]
    pub fn deadline(&self) -> u64 {
        self.header().when.load(Relaxed) >> SLOT_BITS
    }

    #[inline]
    fn slot(&self) -> u64 {
        self.header().when.load(Relaxed) & SLOT_MASK
    }

    #[inline]
    fn set_slot(&self, seq: u64) {
        let when = &self.header().when;
        let deadline = when.load(Relaxed) & !SLOT_MASK;
        when.store(deadline | (seq & SLOT_MASK), Relaxed);
    }

    /// Only for the shard's writer: replace the deadline, keeping the slot.
    #[inline]
    fn set_deadline(&self, deadline: u64) {
        debug_assert!(deadline <= MAX_DEADLINE);
        let when = &self.header().when;
        let slot = when.load(Relaxed) & SLOT_MASK;
        when.store(deadline << SLOT_BITS | slot, Relaxed);
    }

    /// Whether the deadline has passed at clock reading `now`. One compare:
    /// no deadline (0) wraps to the largest value and is never below `now`.
    #[inline(always)]
    pub fn expired(&self, now: u64) -> bool {
        self.deadline().wrapping_sub(1) < now
    }

    /// [`expired`](Self::expired), reading the clock only if the entry has
    /// a deadline at all.
    #[inline(always)]
    pub fn expired_by(&self, now: impl FnOnce() -> u64) -> bool {
        let d = self.deadline();
        d != 0 && d <= now()
    }

    /// What a reader makes of the entry: [`expired_by`](Self::expired_by),
    /// and for one with an early refresh window, whether this read is
    /// picked to refresh it ([`early::refresh`]). The clock is read only
    /// for an entry with a deadline.
    #[inline(always)]
    pub(super) fn lapse_by(&self, now: impl FnOnce() -> u64) -> Lapse {
        if self.deadline() == 0 {
            return Lapse::Live;
        }
        let now = now();
        // The deadline again, after the clock: an EXPIRE that gave the
        // entry more time while the clock was read, and a reading newer
        // than it, must not find it expired by the deadline it replaced.
        let d = self.deadline();
        if d == 0 {
            return Lapse::Live;
        }
        if d <= now {
            return Lapse::Expired;
        }
        match self.early_code() {
            0 => Lapse::Live,
            c if early::refresh(d - now, c) => Lapse::Early,
            _ => Lapse::Live,
        }
    }

    #[inline]
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.0 == b.0
    }

    /// The slab class, or [`LARGE_CLASS`].
    #[inline]
    fn class(&self) -> u16 {
        self.header().class.load(Relaxed)
    }

    #[inline]
    fn cost(&self) -> usize {
        charge(self.size(), self.class())
    }

    #[inline]
    pub(super) fn hash(&self) -> u64 {
        self.header().hash.load(Relaxed)
    }

    /// The hash in the header of the chunk at `p`, which may be free or
    /// being reused: the compactor's first guess at whose entry is there.
    ///
    /// # Safety
    /// `p` must be the start of a slab chunk.
    pub(super) unsafe fn hash_at(p: usize) -> u64 {
        // SAFETY: slab memory stays mapped, and every write of a header's
        // hash is atomic.
        unsafe { (*std::ptr::addr_of!((*(p as *const Header)).hash)).load(Relaxed) }
    }

    /// A copy of this entry in a fresh chunk, out of any evacuating span,
    /// with one handle. For a slab entry the shard's writer holds: nothing
    /// changes it meanwhile but its hit flags.
    fn relocated(&self) -> Self {
        let h = self.header();
        debug_assert_ne!(self.class(), LARGE_CLASS);
        let size = self.size();
        let (p, class) = slab::alloc_moved(size);
        let p = p.cast::<Header>();
        // SAFETY: the new chunk holds `size` bytes and is ours alone. The
        // old header's atomics are read as atomics (a hit racing the copy
        // may be lost); its other fields, the key and the value do not
        // change meanwhile, a number in a cell only under the mutex.
        unsafe {
            let n = p.as_ptr();
            std::ptr::addr_of_mut!((*n).len).write(h.len);
            (*std::ptr::addr_of!((*n).hash)).store(h.hash.load(Relaxed), Relaxed);
            std::ptr::addr_of_mut!((*n).klen).write(h.klen);
            std::ptr::addr_of_mut!((*n).flags).write(AtomicU8::new(h.flags.load(Relaxed)));
            std::ptr::addr_of_mut!((*n).state).write(AtomicU8::new(h.state.load(Relaxed)));
            (*std::ptr::addr_of!((*n).class)).store(class, Relaxed);
            std::ptr::addr_of_mut!((*n).when).write(AtomicU64::new(h.when.load(Relaxed)));
            copy_value(
                n.cast::<u8>().add(HEADER),
                std::slice::from_raw_parts(self.data(), size - HEADER),
            );
            (*std::ptr::addr_of!((*n).rc)).store(1, Relaxed);
        }
        Self(p)
    }

    /// The handle as a pointer, which keeps the entry alive until it is
    /// turned back with [`from_raw`](Self::from_raw) and dropped: for a
    /// caller that queues the value for a write without a wrapper of its own.
    #[inline]
    pub fn into_raw(self) -> *const std::ffi::c_void {
        let p = self.0.as_ptr() as *const std::ffi::c_void;
        std::mem::forget(self);
        p
    }

    /// # Safety
    /// `p` must come from [`Entry::into_raw`] and the handle must not be
    /// reconstructed more times than it was leaked (use `ManuallyDrop` for
    /// borrowed views).
    #[inline]
    pub unsafe fn from_raw(p: *const std::ffi::c_void) -> Self {
        // SAFETY: `into_raw` pointers come from a `NonNull`.
        Self(unsafe { NonNull::new_unchecked(p as *mut Header) })
    }

    #[inline]
    pub(super) fn as_ptr(&self) -> *const std::ffi::c_void {
        self.0.as_ptr() as *const std::ffi::c_void
    }

    #[inline]
    fn flags(&self) -> &AtomicU8 {
        &self.header().flags
    }

    /// [`YOUNG`] and [`ADMITTED_ONCE`].
    #[inline]
    fn stage(&self) -> u8 {
        self.header().state.load(Relaxed) & STAGE
    }

    /// Only for the shard's writer, or an entry no one else holds.
    #[inline]
    fn set_stage(&self, stage: u8) {
        let s = &self.header().state;
        s.store(s.load(Relaxed) & !STAGE | stage, Relaxed);
    }

    #[inline]
    fn queue(&self) -> u8 {
        self.header().state.load(Relaxed) & QUEUE_MASK
    }

    /// Only for the shard's writer, or an entry no one else holds.
    #[inline]
    fn set_queue(&self, queue: u8) {
        let s = &self.header().state;
        s.store(s.load(Relaxed) & !QUEUE_MASK | queue, Relaxed);
    }

    /// Whether it is charged to all shards.
    #[inline]
    fn wide(&self) -> bool {
        self.header().state.load(Relaxed) & WIDE != 0
    }

    /// Only for an entry in no queue yet, by the shard's writer.
    fn set_wide(&self) {
        let s = &self.header().state;
        s.store(s.load(Relaxed) | WIDE, Relaxed);
    }

    /// Whether it is one of the large ones in RECENT that are listed.
    #[inline]
    fn unread(&self) -> bool {
        self.header().state.load(Relaxed) & UNREAD != 0
    }

    /// Whether it is [wide](WIDE) or [listed](UNREAD): there is more to keep count of
    /// than its bytes. One look for both, at a byte the writer has read anyway.
    #[inline(always)]
    fn apart(&self) -> bool {
        self.header().state.load(Relaxed) & (WIDE | UNREAD) != 0
    }

    /// Only for the shard's writer.
    fn set_unread(&self, unread: bool) {
        let s = &self.header().state;
        let is = if unread { UNREAD } else { 0 };
        s.store(s.load(Relaxed) & !UNREAD | is, Relaxed);
    }

    /// Whether it is in the index still. Only for the shard's writer.
    fn live(&self) -> bool {
        self.queue() != DEAD
    }

    /// Record a hit: the first sets [`HALF`], the second [`REFERENCED`],
    /// and while the entry is young every hit is the first. Loaded before
    /// it is stored: a popular entry's flags are already set, and storing
    /// them again would take the header line exclusive on every hit, away
    /// from the other readers of that key. A hit racing with another, or
    /// with the writer clearing the flags, is kept or lost, either of which
    /// the policy tolerates; what only the writer may change is in `stage`.
    #[inline]
    pub(super) fn touch(&self) {
        let f = self.flags().load(Relaxed);
        if f & REFERENCED == 0 {
            if f & HALF == 0 {
                self.flags().store(f | HALF, Relaxed);
            } else if self.stage() & YOUNG == 0 {
                self.flags().store(f | REFERENCED, Relaxed);
            }
        }
    }

    /// End the entry's youth, so that a second hit counts from here on.
    /// Returns whether it was young.
    #[inline]
    fn grow_up(&self) -> bool {
        let s = self.stage();
        if s & YOUNG != 0 {
            self.set_stage(s & !YOUNG);
        }
        s & YOUNG != 0
    }
}

/// Copy `src` to `dst`, streaming large values past the cache.
///
/// # Safety
/// `dst` must be valid for `src.len()` writes and not overlap `src`.
#[inline]
unsafe fn copy_value(dst: *mut u8, src: &[u8]) {
    #[cfg(target_arch = "x86_64")]
    if src.len() >= NT_MIN && std::is_x86_feature_detected!("avx") {
        // SAFETY: the caller's contract, and AVX was just detected.
        return unsafe { copy_nontemporal(dst, src) };
    }
    // SAFETY: the caller's contract.
    unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), dst, src.len()) }
}

/// # Safety
/// As for [`copy_value`]; requires AVX.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn copy_nontemporal(dst: *mut u8, src: &[u8]) {
    use std::arch::x86_64::{__m256i, _mm_sfence, _mm256_loadu_si256, _mm256_stream_si256};
    const V: usize = 32;
    // Stream whole cache lines only. The value starts wherever the key ends,
    // so a 32-byte-aligned start can still split a line between plain and
    // streaming stores, and a partly streamed line costs a write-combining
    // flush per entry: +30-45 % per op on 1-2 KiB values when measured.
    const LINE: usize = 64;
    let head = dst.align_offset(LINE).min(src.len());
    let body = (src.len() - head) / LINE * LINE;
    let done = head + body;
    // SAFETY: `head + body <= src.len()`, so every access stays within the
    // caller's `src.len()` bytes; unaligned loads, and `d + i` is 64-aligned
    // for the streaming stores.
    unsafe {
        // The line the value ends in part of is stored to like any other,
        // once the others are streamed: a store that would wait for memory,
        // and the write's next ones behind it. Asked for now, the line is
        // here by then (3-6 % of an evicting write of 1-16 KiB).
        if done < src.len() {
            mem::prefetch_write(dst.add(done));
        }
        std::ptr::copy_nonoverlapping(src.as_ptr(), dst, head);
        let (s, d) = (src.as_ptr().add(head), dst.add(head));
        let mut i = 0;
        while i < body {
            let v = _mm256_loadu_si256(s.add(i) as *const __m256i);
            _mm256_stream_si256(d.add(i) as *mut __m256i, v);
            i += V;
        }
        _mm_sfence();
        std::ptr::copy_nonoverlapping(src.as_ptr().add(done), dst.add(done), src.len() - done);
    }
}

/// Entries per [`Fifo`] block: 32 KiB of handles.
const BLOCK: usize = 4096;

/// A FIFO of entry handles in fixed-size blocks. Not one `VecDeque`: a
/// queue that grows by `realloc` leaves every outgrown buffer behind as a
/// hole in glibc's thread arena (measured at ~14 B per cached entry), and
/// its capacity is up to twice its length. Blocks are all one size, so a
/// block freed at one queue's front is reused at another's back, and a queue
/// holds at most one partly empty block at each end.
///
/// A slot whose entry left the cache from the middle of the queue is
/// emptied where it is (a hole), so the entry's memory is free at once and
/// only the 8-byte slot waits for the front to reach it.
type Slot = MaybeUninit<Option<Entry>>;
const _: () = assert!(std::mem::size_of::<Slot>() == 8);

/// [`BLOCK`] slots of a [`Fifo`], uninitialised as they come. By raw pointer
/// and not a `Box`, which would claim the slots for itself alone each time
/// it is moved, while the queue goes to its two end blocks by pointer.
struct Block {
    slots: NonNull<Slot>,
    /// A bound on the deadlines of the entries put in the block: the least
    /// `deadline - 1` (wrapping, so no deadline is `u64::MAX`) of any entry
    /// ever pushed or filled into it since it joined its queue, or given a
    /// deadline while there ([`Shard::expire`]). Never raised as entries
    /// leave, so a block whose bound is not below a clock reading has
    /// nothing expired at it, and the crawl skips it unread.
    soonest: u64,
}

// SAFETY: the block owns its slots, and what they hold (`Entry`) is `Send`.
unsafe impl Send for Block {}

impl Block {
    fn new() -> Self {
        Self {
            slots: Box::into_non_null(Box::<[Option<Entry>]>::new_uninit_slice(BLOCK)).cast(),
            soonest: u64::MAX,
        }
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        let slots = NonNull::slice_from_raw_parts(self.slots, BLOCK);
        // SAFETY: from the `Box` of `BLOCK` slots in `new`, freed once. What
        // the slots held was popped by the queue.
        drop(unsafe { Box::from_non_null(slots) });
    }
}

/// A queue of [`Slot`]s. In C's order: an overwrite, which only names a slot,
/// keeps to the first 64 bytes; pushing and popping take the rest.
#[repr(C)]
struct Fifo {
    blocks: VecDeque<Block>,
    /// Slots ever popped: the front's sequence number, so a position kept
    /// as `popped + i` survives pops (see [`Queues::crawl`] and
    /// [`Entry::slot`]).
    popped: u64,
    /// Slots, holes included. The queue has a block for each, `front` slots
    /// into the first.
    len: usize,
    /// Next slot to pop in the front block.
    front: u32,
    /// Next slot to fill in the back block.
    back: u32,
    holes: usize,
    /// The slots of the front and the back block, dangling while there is
    /// none: nearly all a queue does is at its two ends.
    first: NonNull<Slot>,
    last: NonNull<Slot>,
    /// While the queue is being compacted ([`close_holes`](Self::close_holes)):
    /// the holes gathered so far, one run of them, as the sequence numbers it
    /// begins at and ends before. The slots ahead of it are yet to be seen.
    gap: Option<(u64, NonZeroU64)>,
}

// SAFETY: `first` and `last` point into blocks the queue owns.
unsafe impl Send for Fifo {}

impl Default for Fifo {
    fn default() -> Self {
        Self {
            blocks: VecDeque::new(),
            popped: 0,
            len: 0,
            front: 0,
            back: 0,
            holes: 0,
            first: NonNull::dangling(),
            last: NonNull::dangling(),
            gap: None,
        }
    }
}

impl Fifo {
    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    /// The number of the block slot `i` is in, and its place there.
    #[inline(always)]
    fn place(&self, i: usize) -> (usize, usize) {
        let at = self.front as usize + i;
        (at / BLOCK, at % BLOCK)
    }

    /// Where slot `i` is.
    ///
    /// # Safety
    /// `i` must be below `len`.
    #[inline(always)]
    unsafe fn at(&self, i: usize) -> NonNull<Slot> {
        debug_assert!(i < self.len);
        let (n, at) = self.place(i);
        let slots = if n == 0 {
            self.first
        } else {
            debug_assert!(n < self.blocks.len());
            // SAFETY: the queue has a block for each of its `len` slots.
            unsafe { self.blocks.get(n).unwrap_unchecked() }.slots
        };
        // SAFETY: a block has `BLOCK` slots.
        unsafe { slots.add(at) }
    }

    #[inline]
    fn entries(&self) -> usize {
        self.len - self.holes
    }

    /// The entry in slot `i`; `None` for a hole or past the end.
    #[inline]
    fn get(&self, i: usize) -> Option<&Entry> {
        if i >= self.len {
            return None;
        }
        // SAFETY: `i` is below `len`; the `len` slots from `front` on are
        // initialised, and only `&mut self` changes them.
        unsafe { self.at(i).as_ref().assume_init_ref() }.as_ref()
    }

    #[inline]
    fn slot_mut(&mut self, i: usize) -> &mut Option<Entry> {
        assert!(i < self.len);
        // SAFETY: `i` is below `len`; the `len` slots from `front` on are
        // initialised, and `&mut self` is the only way to them.
        unsafe { self.at(i).as_mut().assume_init_mut() }
    }

    /// The first slot that the sequence number `e` keeps may name: the only
    /// one, but in a queue longer than that number tells apart.
    #[inline(always)]
    fn first_slot(&self, e: &Entry) -> usize {
        (e.slot().wrapping_sub(self.popped) & SLOT_MASK) as usize
    }

    /// The slot holding `e`, from the sequence number `e` keeps.
    #[inline]
    fn find(&self, e: &Entry) -> Option<usize> {
        (self.first_slot(e)..self.len)
            .step_by(1 << SLOT_BITS)
            .find(|&i| self.get(i).is_some_and(|x| Entry::ptr_eq(x, e)))
    }

    /// The slot holding `e`, an entry in this queue, told without reading
    /// it: `None` if the queue is so long that `e`'s sequence number names
    /// several, which only [`find`](Self::find) tells apart.
    #[inline]
    fn slot_of(&self, e: &Entry) -> Option<usize> {
        let i = self.first_slot(e);
        debug_assert!(self.len > 1 << SLOT_BITS || self.find(e) == Some(i));
        (self.len <= 1 << SLOT_BITS).then_some(i)
    }

    /// Put `e` in slot `i`, over the handle there, which is not dropped.
    #[inline]
    fn overwrite(&mut self, i: usize, e: Entry) {
        assert!(i < self.len);
        // SAFETY: a slot of the queue, and `&mut self` the only way to it.
        unsafe { self.at(i).as_mut() }.write(Some(e));
    }

    /// Empty slot `i`, leaving a hole.
    #[inline]
    fn take(&mut self, i: usize) -> Option<Entry> {
        let e = self.slot_mut(i).take();
        self.holes += usize::from(e.is_some());
        e
    }

    /// Hint the CPU to fetch the slot of `e`, an entry in this queue (the
    /// first candidate, in a queue long enough to have several).
    #[inline]
    fn prefetch_slot(&self, e: &Entry) {
        let i = self.first_slot(e);
        if i < self.len {
            // SAFETY: just compared.
            prefetch_addr(unsafe { self.at(i) }.as_ptr().cast());
        }
    }

    /// Have `e` know slot `i` as its own, and the slot's block of `e`'s
    /// deadline: before `e` is put there.
    #[inline]
    fn assign(&mut self, i: usize, e: &Entry) {
        self.lower(i, e.deadline());
        e.set_slot(self.popped + i as u64);
    }

    /// Fill the hole in slot `i`.
    #[inline]
    fn fill(&mut self, i: usize, e: Entry) {
        self.assign(i, &e);
        let old = self.slot_mut(i).replace(e);
        debug_assert!(old.is_none());
        self.holes -= 1;
    }

    #[inline]
    fn push_back(&mut self, e: Entry, spare: &mut Vec<Block>) {
        if self.back as usize == BLOCK || self.blocks.is_empty() {
            self.add_block(spare);
        }
        let deadline = e.deadline();
        if deadline != 0 {
            let b = self.blocks.back_mut().expect("just seen to");
            b.soonest = b.soonest.min(deadline - 1);
        }
        e.set_slot(self.popped + self.len as u64);
        // SAFETY: `back` is below `BLOCK`, so a slot of the back block, free
        // as the queue ends before it.
        unsafe { self.last.add(self.back as usize).as_mut() }.write(Some(e));
        self.back += 1;
        self.len += 1;
    }

    /// Fetch the line of the slot that the next push fills.
    #[inline]
    fn warm_back(&self) {
        if (self.back as usize) < BLOCK && !self.blocks.is_empty() {
            // SAFETY: a slot of the back block, as in `push_back`.
            mem::prefetch_write(unsafe { self.last.add(self.back as usize) }.as_ptr().cast());
        }
    }

    /// Append an empty block, for the next push.
    #[cold]
    #[inline(never)]
    fn add_block(&mut self, spare: &mut Vec<Block>) {
        let mut b = spare.pop().unwrap_or_else(Block::new);
        b.soonest = u64::MAX;
        self.last = b.slots;
        if self.blocks.is_empty() {
            self.first = b.slots;
        }
        self.blocks.push_back(b);
        self.back = 0;
    }

    /// Pop the front slot: its entry, or `None` for a hole or an empty
    /// queue.
    #[inline]
    fn pop_front(&mut self, spare: &mut Vec<Block>) -> Option<Entry> {
        if self.len == 0 {
            return None;
        }
        // SAFETY: `len > 0`, so the front slot is initialised; advancing
        // `front` past it hands ownership to the caller.
        let e = unsafe {
            self.first
                .add(self.front as usize)
                .as_ref()
                .assume_init_read()
        };
        self.holes -= usize::from(e.is_none());
        self.front += 1;
        self.len -= 1;
        self.popped += 1;
        if self.len == 0 {
            // Empty: rewind into the one remaining block.
            self.front = 0;
            self.back = 0;
            self.blocks[0].soonest = u64::MAX;
        } else if self.front as usize == BLOCK {
            self.drop_block(spare);
        }
        e
    }

    /// Let go of the front block, whose slots are all popped, with another
    /// behind it.
    #[cold]
    #[inline(never)]
    fn drop_block(&mut self, spare: &mut Vec<Block>) {
        let b = self.blocks.pop_front().unwrap();
        // Keep a few empty blocks for the next push; free the rest.
        if spare.len() < SPARE_BLOCKS {
            spare.push(b);
        }
        self.first = self.blocks[0].slots;
        self.front = 0;
    }

    /// Go on closing the queue's holes, or begin to, `n` slots further from its
    /// back: each entry moves up to the one behind it, so their order stays
    /// and the holes gather ahead of them, until they are at the front and are
    /// popped. Returns whether there is more to do.
    #[cold]
    fn close_holes(&mut self, n: usize, spare: &mut Vec<Block>) -> bool {
        let end = self.popped + self.len as u64;
        let gap = self.gap.take();
        let (mut from, mut to) = gap.map_or((end, end), |(from, to)| (from, to.get()));
        for _ in 0..n {
            if from <= self.popped {
                break;
            }
            from -= 1;
            let i = (from - self.popped) as usize;
            if let Some(e) = i.checked_sub(AHEAD).and_then(|i| self.get(i)) {
                e.prefetch_header();
            }
            if self.get(i).is_none() {
                continue;
            }
            to -= 1;
            if to != from {
                let e = self.slot_mut(i).take().expect("just seen there");
                let to_slot = (to - self.popped) as usize;
                self.assign(to_slot, &e);
                // A hole until now, and there is one more where `e` was.
                self.overwrite(to_slot, e);
            }
        }
        if from <= self.popped {
            // Popping a hole reads its slot and nothing else.
            for _ in 0..16 * n {
                if self.popped >= to {
                    return false;
                }
                let hole = self.pop_front(spare);
                debug_assert!(hole.is_none());
            }
        }
        // Never 0: there are slots ahead of it that were not popped.
        self.gap = NonZeroU64::new(to).map(|to| (from, to));
        true
    }

    /// The [bound](Block::soonest) of the block of slot `i`, which has
    /// nothing expired at a clock reading up to that, and the slot the block
    /// ends before (at most `len`).
    #[inline]
    fn due(&self, i: usize) -> (u64, usize) {
        let (n, _) = self.place(i);
        let end = (n + 1) * BLOCK - self.front as usize;
        (self.blocks[n].soonest, end.min(self.len))
    }

    /// Set the bound of the block of slot `i` to `bound`, the least
    /// `deadline - 1` of its entries, found by a walk over every slot it
    /// has left: what lowered the bound may have gone since, and a block
    /// whose bound stays low is read again by every walk.
    #[inline]
    fn set_due(&mut self, i: usize, bound: u64) {
        let (n, _) = self.place(i);
        self.blocks[n].soonest = bound;
    }

    /// Lower the bound of the block of slot `i` for an entry there with
    /// `deadline`, if it has one (not 0).
    #[inline]
    fn lower(&mut self, i: usize, deadline: u64) {
        if deadline != 0 {
            let (n, _) = self.place(i);
            let b = &mut self.blocks[n];
            b.soonest = b.soonest.min(deadline - 1);
        }
    }

    /// Whether slot `i` is the first this queue has left of its block.
    #[inline]
    fn block_start(&self, i: usize) -> bool {
        i == 0 || self.place(i).1 == 0
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &Entry> {
        (0..self.len).filter_map(|i| self.get(i))
    }
}

impl Drop for Fifo {
    fn drop(&mut self) {
        let mut spare = Vec::new();
        while self.len > 0 {
            self.pop_front(&mut spare);
        }
    }
}

/// How many places from a queue's front an entry's header is fetched, and at
/// how many, with the header in to say where, the rest of what its eviction
/// touches ([`Queues::pop_warm`]). A write evicts about one entry, and the
/// writes of a run follow each other faster than memory answers.
const WARM_HEADER: usize = 5;
const WARM_VICTIM: usize = 2;
/// After this many writes that evicted nothing, what the last evictions
/// fetched for the next ones may have left the CPU cache
/// ([`Queues::keep_warm`]).
const QUIET: u32 = 32;

/// Slots of a queue looked at in one hold of the mutex to close its holes:
/// some 5 us. All of a queue at once held up the shard's other writers for
/// 10 ms per 150,000 entries.
const CLOSE_CHUNK: usize = 256;

/// Empty blocks a shard keeps for reuse.
const SPARE_BLOCKS: usize = 4;
/// Slots ahead of its place whose entry header a walk over a queue
/// prefetches, so the misses of consecutive entries overlap.
const AHEAD: usize = 8;

/// What a shard's writes change, in C's order and by how they change it: the
/// writer has every one of these lines to fetch from the CPU that wrote here
/// before it, with the mutex held. An overwrite takes the first two and
/// one of its queue's; a write that evicts, the queues' other lines and the
/// last two; the lines between are for what is rare.
#[repr(C)]
struct Queues {
    // The mutex itself comes before this, in the first 8 bytes of its line.
    /// The entry the last write put in the place of another, whose queue
    /// slot is not written yet. The slot is a miss, anywhere in the queue,
    /// and a store to it would have the mutex's release, a locked
    /// instruction, wait for the line. So the write only asks for the line,
    /// and the next one, or the next hold of the mutex, stores into it
    /// first ([`settle`](Self::settle)). Until then the slot names the old
    /// entry without owning a handle to it, and nothing reads it: a write
    /// that leaves one evicted nothing, and the rest of its hold stays off
    /// the queues.
    pending: Option<Entry>,
    /// Leases out on this shard's keys; every write and delete here
    /// cancels its key's.
    leases: Leases,
    /// Writes since the last purge, which pay for the next one's walk.
    since_purge: usize,
    /// Writes since something last left a queue at its front.
    quiet: u32,
    /// Whether an entry with one hit moves to FREQUENT, as two always do.
    /// Decided by [`judge`](Self::judge) from the tallies below.
    admit_once: bool,
    /// Bytes of live entries in each queue, of a [`WIDE`] one its
    /// [part](Common::part), and the budget for both: the shard's slice less
    /// its parts of the other shards' wide entries. It may be less than there
    /// is by now ([`over`](Self::over)), but not more for long.
    bytes: [usize; 2],
    capacity: usize,

    /// What leaving the queues released since the caller last took it.
    released: Retired,
    /// Proof of exclusive index write access; lives inside the mutex.
    w: Writer,
    /// No entry in the queues has a deadline before this (`u64::MAX` for
    /// none known): the earliest the last [purge](Self::purge) left, lowered
    /// by each write since. A lower bound only, as entries that leave by
    /// other ways do not raise it, so a purge it sets off may find nothing.
    soonest: u64,
    /// The bytes RECENT is meant to hold of a slice that is all the shard's
    /// ([`at_target`](Self::at_target)): it gives up its tail while it has this
    /// many or more, FREQUENT gives up its own otherwise. Moved by ghost hits
    /// ([`Queues::adapt`]).
    target: usize,

    /// RECENT and FREQUENT, indexed by [`RECENT`]/[`FREQUENT`]. The front
    /// of each is what the policy calls its tail: the next entry to leave.
    fifo: [Fifo; 2],

    /// Empty [`Fifo`] blocks, shared by the queues.
    spare: Vec<Block>,
    /// Where the crawler resumes: a queue and a sequence number in it
    /// (`popped` plus the position), so slots leaving the front do not move
    /// it past ones it has not seen.
    crawl: (u8, u64),
    /// Of the large entries, once there are any: a word here, as most shards have
    /// none.
    large: Option<Box<Large>>,
    /// How many evictions the last witness to come back had been gone
    /// for, and how many in a row have come back from that distance.
    cycle_age: u32,
    cycle_returns: u32,
    /// One-hit entries whose outcome is known: evicted from RECENT, or
    /// seen at FREQUENT's tail after moving there.
    once_seen: u32,
    /// Those that were wanted again: written again while their ghost
    /// lasted, or hit again in FREQUENT.
    once_wanted: u32,

    /// Keys RECENT evicted that are remembered, by hash, each with
    /// `recent_evictions` at its eviction (0 for none); and the count at
    /// which the next is taken.
    witness: [(u64, u64); WITNESSES],

    witness_at: u64,
    recent_evictions: u64,
    /// Entries at the back of RECENT that may still be young.
    young: usize,
    /// The budget, and what all shards are charged for the wide entries.
    common: Arc<Common>,
    /// The parts of those in this shard.
    wide: usize,
    /// Entries evicted, and expired entries reclaimed, since the shard last
    /// added them to its stats, which come next.
    evicted: u32,
    expired: u32,
}

/// What a shard has, by which the shards that are to make room for a wide entry
/// take turns (`Cache::share_out`).
#[derive(Clone, Copy, Debug)]
pub struct Holds {
    /// What its entries cost, whoever is charged for them.
    pub cost: usize,
    /// What those cost that it is charged for alone.
    own: usize,
    /// Whether any other is there.
    wide: bool,
    /// Whether the next to leave is wide.
    pub wide_next: bool,
    /// Whether a wide one is there that nobody has read.
    pub wide_unread: bool,
}

impl Holds {
    /// Whether that is over the budget by now.
    pub fn over(&self, common: &Common) -> bool {
        self.own > common.room(0) || self.wide && common.overflows()
    }
}

/// Which entries of a shard are to [give way](Shard::give_way).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// The oldest wide one that nobody has read.
    Unread,
    /// The one whose turn it is if it is wide, or as many small ones as the shard
    /// is over its budget by.
    Turn,
}

/// What a shard knows of its large entries.
#[derive(Default)]
struct Large {
    /// Those in RECENT, wide or not, oldest first, but for those a snapshot left
    /// there. They have a limit of their own ([`common`]).
    unread: VecDeque<Listed>,
    /// How many wide ones there are.
    wide: usize,
    /// The parts of those in FREQUENT.
    frequent: usize,
}

/// An entry on the list of the large ones in RECENT: where it is, and in the lowest
/// bit whether it is wide, so that looking for one does not read them all.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Listed(usize);

impl Listed {
    fn new(e: &Entry) -> Self {
        let at = e.as_ptr() as usize;
        debug_assert_eq!(at & 1, 0);
        Self(at | e.wide() as usize)
    }

    /// Whether it is wide and not the one at `spared`.
    fn wide_but(self, spared: usize) -> bool {
        self.0 & 1 != 0 && self.0 & !1 != spared
    }

    /// The entry, whose handle is another's.
    ///
    /// # Safety
    /// It is on the list still, so RECENT has a handle to it.
    unsafe fn entry(self) -> ManuallyDrop<Entry> {
        // SAFETY: it is there, as the caller says, and this handle is not dropped.
        ManuallyDrop::new(unsafe { Entry::from_raw((self.0 & !1) as *const _) })
    }
}

/// Whether `e`, a new entry that is charged `weight`, may be [large](Common::large): a
/// look at what is known, for small ones. What it costs is in its header, but that was
/// written this moment, and to read it back takes until its line is in the cache.
#[inline(always)]
fn may_be_large(e: &Entry, weight: usize) -> bool {
    weight > LARGE_MIN || e.wide()
}

/// What came of an entry's [turn](Queues::turn).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    /// It stays, at the back of a queue.
    Kept,
    /// It was evicted, or an expired one reclaimed.
    Gone,
    /// There is none.
    None,
}

/// What reclaiming an expired entry at a queue tail needs besides the
/// queues: the index to remove it from, and the time.
struct Cx<'a> {
    index: &'a Index,
    guard: &'a Guard,
    /// [`clock`](super::clock) reading the write is made at, or 0 in a
    /// shard that never held an entry with a deadline: the queue walks then
    /// skip the deadline test, so a cache without TTLs pays nothing for it.
    ms: u64,
}

impl Queues {
    /// Write the slot of the [`pending`](Self::pending) entry.
    #[inline]
    fn settle(&mut self) {
        if let Some(e) = self.pending.take() {
            let fifo = &mut self.fifo[e.queue() as usize];
            fifo.overwrite(fifo.first_slot(&e), e);
        }
    }

    #[inline]
    fn used(&self) -> usize {
        self.bytes.iter().sum()
    }

    /// The bytes charged to this shard: [`used`](Self::used), and its parts of
    /// the other shards' wide entries. Over all shards that is what all entries
    /// cost.
    fn load(&self) -> usize {
        (self.used() + self.common.wide()).saturating_sub(self.wide)
    }

    /// Learn what there is for this shard by now.
    #[inline(always)]
    fn refit(&mut self) {
        self.capacity = self.common.room(self.wide);
    }

    /// Whether RECENT, which has `recent` bytes, holds its target or more. Of a
    /// slice that is partly taken by other shards' wide entries, the target is
    /// for as large a share of what is left.
    #[inline(always)]
    fn at_target(&self, recent: usize) -> bool {
        let slice = self.common.slice();
        if self.capacity == slice {
            return recent >= self.target;
        }
        self.at_target_with_wide(recent, slice)
    }

    /// A wide entry of the shard's own in FREQUENT counts for all it costs, not for
    /// what the shard is charged: it is to leave in its turn, as if it were in the
    /// way of this shard's entries alone. But not if there are no others in FREQUENT,
    /// where every turn would be its own, sooner than anyone could read it again.
    /// What is in RECENT has a limit instead ([`common`]).
    fn at_target_with_wide(&self, recent: usize, slice: usize) -> bool {
        let wide = self.large.as_ref().map_or(0, |l| l.frequent);
        let more = match self.bytes[FREQUENT as usize] == wide {
            true => 0,
            false => wide * (self.common.shards() - 1),
        };
        let all = self.capacity + more;
        recent as u128 * slice as u128 >= self.target as u128 * all as u128
    }

    /// Whether `more` bytes would be over the budget. Asks how much that is
    /// before it says so: other shards' wide entries may have left.
    #[inline(always)]
    fn over(&mut self, more: usize) -> bool {
        self.used() + more > self.capacity && {
            self.refit();
            self.used() + more > self.capacity
        }
    }

    /// What this shard is charged for `e`, which is new here: what it costs, or
    /// if that is much for this shard its part of it, `e` being wide then.
    #[inline(always)]
    fn weigh(&mut self, e: &Entry) -> usize {
        let cost = e.cost();
        if cost <= self.capacity / WIDE_SHARE {
            return cost;
        }
        self.weigh_wide(e, cost)
    }

    #[cold]
    #[inline(never)]
    fn weigh_wide(&mut self, e: &Entry, cost: usize) -> usize {
        self.refit();
        if self.common.stays_with_one(cost, self.capacity) {
            return cost;
        }
        e.set_wide();
        self.common.part(cost)
    }

    /// What this shard is charged for `e`, one of its entries.
    #[inline(always)]
    fn weight(&self, e: &Entry) -> usize {
        match e.cost() {
            cost if e.wide() => self.common.part(cost),
            cost => cost,
        }
    }

    /// `e` has joined its queue, which is charged `weight` for it: if it is wide,
    /// so are the other shards.
    #[inline(always)]
    fn joins(&mut self, e: &Entry, weight: usize) {
        if e.wide() {
            self.wide_joins(e, weight);
        }
    }

    #[cold]
    #[inline(never)]
    fn wide_joins(&mut self, e: &Entry, weight: usize) {
        self.wide += weight;
        let large = self.large.get_or_insert_default();
        large.wide += 1;
        if e.queue() == FREQUENT {
            large.frequent += weight;
        }
        self.common.join(weight);
        self.released.wide = e.as_ptr() as usize;
    }

    /// `e`, which is new and charged `weight`, has joined RECENT: list it if it is
    /// large.
    #[inline(always)]
    fn list(&mut self, e: &Entry, weight: usize) {
        if may_be_large(e, weight) {
            self.list_large(e);
        }
    }

    #[cold]
    #[inline(never)]
    fn list_large(&mut self, e: &Entry) {
        let cost = e.cost();
        if self.common.large(cost) {
            let large = self.large.get_or_insert_default();
            large.unread.push_back(Listed::new(e));
            self.common.unread_joins(cost);
            e.set_unread(true);
        }
    }

    /// While there is an entry that counts there.
    fn large_mut(&mut self) -> &mut Large {
        self.large.as_mut().expect("made for the first")
    }

    /// The list of the large entries in RECENT.
    fn unread(&self) -> impl Iterator<Item = &Listed> {
        self.large.iter().flat_map(|l| &l.unread)
    }

    /// `e`, which is listed, leaves RECENT.
    #[cold]
    #[inline(never)]
    fn unlist(&mut self, e: &Entry) {
        let i = self.listed(e);
        self.large_mut().unread.remove(i);
        self.common.unread_leaves(e.cost());
        e.set_unread(false);
    }

    /// Where in the list `e` is: at the front, if it is its turn.
    fn listed(&self, e: &Entry) -> usize {
        let this = Listed::new(e);
        let i = self.unread().position(|&l| l == this);
        i.expect("it is listed")
    }

    /// `new` takes the place of `old`, which is listed.
    #[cold]
    #[inline(never)]
    fn relist(&mut self, old: &Entry, new: &Entry) {
        let i = self.listed(old);
        self.large_mut().unread[i] = Listed::new(new);
        self.common.unread_joins(new.cost());
        self.common.unread_leaves(old.cost());
        old.set_unread(false);
        new.set_unread(true);
    }

    /// Where in the list the oldest wide entry is, but for the one at `spared`.
    fn oldest_unread_wide(&self, spared: usize) -> Option<usize> {
        self.unread().position(|l| l.wide_but(spared))
    }

    /// Take the turn of the entry that is `i`th in the list.
    fn turn_unread(&mut self, i: usize, cx: &Cx) {
        let listed = self.large_mut().unread[i];
        // SAFETY: it was found on the list, under the lock that is still held.
        let e = unsafe { listed.entry() };
        let recent = &mut self.fifo[RECENT as usize];
        let i = recent.find(&e).expect("a listed entry is in RECENT");
        let e = recent.take(i).expect("just found there");
        if e.expired(cx.ms) {
            self.drop_popped(e, None, cx);
            self.expired += 1;
        } else {
            let f = e.flags().load(Relaxed);
            self.goes_round(RECENT, e, f, true, cx);
        }
    }

    /// `e`, which was charged `weight`, has left its queue.
    #[inline(always)]
    fn leaves(&mut self, e: &Entry, weight: usize) {
        if e.wide() {
            self.wide_leaves(e, weight);
        }
    }

    #[cold]
    #[inline(never)]
    fn wide_leaves(&mut self, e: &Entry, weight: usize) {
        self.wide -= weight;
        let large = self.large_mut();
        large.wide -= 1;
        if e.queue() == FREQUENT {
            large.frequent -= weight;
        }
        self.common.leave(weight);
    }

    #[inline]
    fn pop(&mut self, queue: u8) -> Option<Entry> {
        self.fifo[queue as usize].pop_front(&mut self.spare)
    }

    /// [`pop`](Self::pop), starting the misses of the evictions to come: the
    /// header of an entry some places from the front, and for one nearer,
    /// whose header is in by now, the buckets it is in and the rest of its
    /// chunk, soon to hold a new entry. A pop brings one entry to each of the
    /// two places, so each is fetched once at either. One that was hit twice
    /// will most likely stay: it needs no more than its header.
    ///
    /// After a [`QUIET`] while the next eviction will be as long in coming.
    /// Then it is the new front that is prepared: its header is in, as
    /// [`keep_warm`](Self::keep_warm) has seen to it.
    #[inline]
    fn pop_warm(&mut self, queue: u8, cx: &Cx) -> Option<Entry> {
        let e = self.pop(queue);
        let quiet = std::mem::take(&mut self.quiet) > QUIET;
        let v = &self.fifo[queue as usize];
        let next = if quiet {
            v.get(0)
        } else {
            if let Some(e) = v.get(WARM_HEADER) {
                e.prefetch_header();
            }
            v.get(WARM_VICTIM)
                .filter(|e| e.flags().load(Relaxed) & REFERENCED == 0)
        };
        if let Some(e) = next {
            cx.index.prefetch(e.hash(), cx.guard);
            e.prefetch_chunk(1);
        }
        e
    }

    /// For the end of a write: in a full shard where most writes evict
    /// nothing, keep in the CPU cache what the next one that does will touch:
    /// [`pop_warm`](Self::pop_warm) fetched it long ago. One write in eight
    /// is enough for it to stay.
    #[inline]
    fn keep_warm(&self, index: &Index, guard: &Guard) {
        if self.quiet > QUIET
            && self.quiet % 8 == 7
            && self.used() + self.capacity / 64 >= self.capacity
        {
            self.warm_ends(index, guard);
        }
    }

    /// Fetch the first entry of either queue with its buckets, the header of
    /// the second, the slot that a push fills, and the entry whose youth that
    /// ends ([`end_youth`](Self::end_youth)).
    #[inline(never)]
    fn warm_ends(&self, index: &Index, guard: &Guard) {
        for v in &self.fifo {
            if let Some(e) = v.get(0) {
                index.prefetch(e.hash(), guard);
                e.prefetch_chunk(1);
            }
            if let Some(e) = v.get(1) {
                e.prefetch_header();
            }
            v.warm_back();
        }
        let recent = &self.fifo[RECENT as usize];
        if let Some(e) = recent.get(recent.len().saturating_sub(self.young)) {
            e.prefetch_header();
        }
    }

    #[inline]
    fn push(&mut self, queue: u8, e: Entry) {
        self.fifo[queue as usize].push_back(e, &mut self.spare);
    }

    /// Whether `queue` has an unexpired entry at its front, after dropping
    /// the holes ahead of it and reclaiming the expired ones. Every
    /// replacement step calls this, so the common case stays inline and the
    /// popping is out of line.
    #[inline(always)]
    fn live_front(&mut self, queue: u8, cx: &Cx) -> bool {
        if let Some(e) = self.fifo[queue as usize].get(0)
            && !e.expired(cx.ms)
        {
            return true;
        }
        self.clear_front(queue, cx);
        self.fifo[queue as usize].len() != 0
    }

    /// Pop holes and expired entries off the front of `queue` until an
    /// unexpired entry (or nothing) is left there.
    #[inline(never)]
    fn clear_front(&mut self, queue: u8, cx: &Cx) {
        loop {
            let v = &self.fifo[queue as usize];
            if v.len() == 0 || v.get(0).is_some_and(|e| !e.expired(cx.ms)) {
                return;
            }
            if let Some(e) = self.pop_warm(queue, cx) {
                self.drop_popped(e, None, cx);
                self.expired += 1;
            }
        }
    }

    /// Take a live entry just popped from its queue out of the cache: out
    /// of the index, its bytes off its queue's count, its slot released.
    /// An eviction passes a note in `ghost`, which the index keeps with the
    /// key's tag as its trace.
    #[inline]
    fn drop_popped(&mut self, e: Entry, ghost: Option<u8>, cx: &Cx) {
        let index = cx.index;
        let h = index.remove_if_same(&mut self.w, e.hash(), &e, ghost, cx.guard);
        self.unqueue(&e);
        if let Some(h) = h {
            retire_both(Both::new(h, e), cx.guard);
        }
    }

    /// `e`, the entry of `hash`, was given another value where it is: all
    /// that [`put`](Shard::put) does for an overwrite of the same size.
    fn overwritten(&mut self, hash: u64, e: &Entry) {
        self.leases.cancel(hash);
        self.since_purge = self.since_purge.saturating_add(1);
        e.touch();
    }

    /// Mark `e` dead, take its bytes off its queue's count and release its
    /// slot.
    #[inline]
    fn unqueue(&mut self, e: &Entry) {
        let weight = self.weight(e);
        self.bytes[e.queue() as usize] -= weight;
        if e.apart() {
            self.leaves(e, weight);
            if e.unread() {
                self.unlist(e);
            }
        }
        e.set_queue(DEAD);
        self.released += Retired::one(e);
    }

    /// Append `e`, which is new, to `to`, counting its `weight` there.
    #[inline(always)]
    fn enqueue(&mut self, to: u8, e: Entry, weight: usize) {
        e.set_queue(to);
        self.bytes[to as usize] += weight;
        self.joins(&e, weight);
        self.push(to, e);
    }

    /// Before a push to RECENT: the entries whose youth the new one ends
    /// are young no longer. Youth lasts [`YOUTH`] writes, or a quarter of
    /// RECENT's length (one write at least) if that is less, so the young
    /// are the last so many entries of the queue. Compaction only brings
    /// entries closer to the back, so none is passed over.
    #[inline]
    fn end_youth(&mut self) {
        let recent = &self.fifo[RECENT as usize];
        let len = recent.len();
        let youth = YOUTH.min((len / 4).max(1));
        // After the push `youth` entries are young, the new one included.
        for i in len.saturating_sub(self.young)..(len + 1).saturating_sub(youth) {
            if let Some(e) = recent.get(i) {
                e.grow_up();
            }
        }
        self.young = youth;
    }

    /// Append `e`, just popped from its queue, to FREQUENT.
    #[inline(always)]
    fn promote(&mut self, e: Entry) {
        let weight = self.weight(&e);
        self.bytes[e.queue() as usize] -= weight;
        if e.apart() {
            if e.wide() && e.queue() == RECENT {
                self.large_mut().frequent += weight;
            }
            if e.unread() {
                self.unlist(&e);
            }
        }
        e.set_queue(FREQUENT);
        self.bytes[FREQUENT as usize] += weight;
        self.push(FREQUENT, e);
    }

    /// An entry the index let go of: empty its queue slot, release its
    /// budget and hand it to the collector. Returns the queue it was in and
    /// the sequence number of the hole it left.
    fn mark_dead(&mut self, e: Entry, guard: &Guard) -> (u8, u64) {
        let queue = e.queue();
        let v = &mut self.fifo[queue as usize];
        let i = v.find(&e).expect("an entry in the index is in its queue");
        let held = v.take(i).expect("just found there");
        let hole = (queue, v.popped + i as u64);
        self.unqueue(&e);
        retire_both(Both::new(e, held), guard);
        hole
    }

    /// The rest of a delete, which took `e` out of the index: `e` is
    /// [marked dead](Self::mark_dead), and counted as expired if not `live`.
    #[inline]
    fn deleted(&mut self, e: Entry, live: bool, guard: &Guard) {
        if !live {
            self.expired += 1;
        }
        self.mark_dead(e, guard);
        self.evict_stranded(guard);
    }

    /// Put `new`, which is charged `cost`, in slot `i` of its queue in place of
    /// `old`, an entry the index let go of that was charged `was`: what
    /// [`mark_dead`](Self::mark_dead) and then [`Fifo::fill`] would do, for
    /// an overwrite that needs no room made.
    #[inline]
    fn swap(&mut self, i: usize, old: Entry, was: usize, new: Entry, cost: usize, guard: &Guard) {
        let queue = old.queue();
        new.set_queue(queue);
        if old.apart() || may_be_large(&new, cost) {
            self.swap_large(&old, was, &new, cost);
        }
        if new.deadline() != 0 {
            self.soonest = self.soonest.min(new.deadline());
        }
        let fifo = &mut self.fifo[queue as usize];
        fifo.assign(i, &new);
        fifo.prefetch_slot(&new);
        debug_assert!(self.pending.is_none());
        self.pending = Some(new);
        let bytes = &mut self.bytes[queue as usize];
        *bytes = *bytes - was + cost;
        old.set_queue(DEAD);
        self.released += Retired::one(&old);
        // SAFETY: the slot held this second handle to `old`, and is written
        // over without dropping it.
        let held = unsafe { Entry::from_raw(old.as_ptr()) };
        retire_both(Both::new(old, held), guard);
    }

    /// What there is to do in [`swap`](Self::swap) if either is large.
    #[cold]
    #[inline(never)]
    fn swap_large(&mut self, old: &Entry, was: usize, new: &Entry, cost: usize) {
        if old.unread() {
            self.relist(old, new);
        } else if old.queue() == RECENT {
            self.list(new, cost);
        }
        self.leaves(old, was);
        self.joins(new, cost);
    }

    /// Evict the entries an index resize had no place for: colliding hashes
    /// only. After every index write that can move a resize along.
    #[inline]
    fn evict_stranded(&mut self, guard: &Guard) {
        while let Some(e) = self.w.stranded() {
            self.evicted += 1;
            self.mark_dead(e, guard);
        }
    }

    /// CAR's replacement: make room by taking one entry out. The tail comes
    /// from RECENT while it holds its target or more, else from FREQUENT. A
    /// tail hit twice, or once while [`admit_once`](Self::admit_once),
    /// moves to the back of FREQUENT; the first tail that does not is
    /// evicted, leaving a ghost. In FREQUENT an entry starts each pass one
    /// hit short, so one more keeps it. Expired entries are reclaimed
    /// before a live one is evicted, at either tail or, by a
    /// [purge](Self::purge), anywhere, and then count as the room made.
    /// Returns whether anything was taken out.
    fn replace(&mut self, cx: &Cx) -> bool {
        let mut swept = 0;
        loop {
            match self.turn::<false>(0, swept < SWEEP_MAX, cx) {
                Turn::Kept => swept += 1,
                Turn::Gone => return true,
                Turn::None => return false,
            }
        }
    }

    /// Before one that costs `cost` is stored: if it is large, make room for it by
    /// evicting others of those, as long as they are over their limit with it.
    #[cold]
    #[inline(never)]
    fn replace_unread(&mut self, cost: usize, cx: &Cx) {
        while self.used() + cost > self.capacity
            && self.common.large(cost)
            && self.common.unread_over(cost)
            && self.unread().next().is_some()
        {
            self.turn_unread(0, cx);
        }
    }

    /// What there is, for [`Cache::share_out`](super::Cache).
    fn holds(&mut self, spared: usize, cx: &Cx) -> Holds {
        // Or it would go by what there was before that entry came, if nothing has to
        // go from here.
        self.refit();
        let next = self.next_queue(cx);
        let next = next.and_then(|q| self.fifo[q as usize].get(0));
        Holds {
            cost: self.cost(),
            own: self.used() - self.wide,
            wide: self.wide > 0,
            wide_next: next.is_some_and(Entry::wide),
            wide_unread: self.oldest_unread_wide(spared).is_some(),
        }
    }

    /// The queue whose tail is next in [`replace`](Self::replace), which has a live
    /// one: `None` if neither has.
    #[inline(always)]
    fn next_queue(&mut self, cx: &Cx) -> Option<u8> {
        let recent = self.bytes[RECENT as usize];
        let queue = if recent > 0 && self.at_target(recent) {
            RECENT
        } else {
            FREQUENT
        };
        if self.live_front(queue, cx) {
            Some(queue)
        } else {
            self.live_front(queue ^ 1, cx).then_some(queue ^ 1)
        }
    }

    /// A step of [`replace`](Self::replace): the turn of one entry, which is evicted
    /// whatever its hits unless it `may_stay`. If `SPARES` it is not that of the
    /// entry at `spared`.
    #[inline(always)]
    fn turn<const SPARES: bool>(&mut self, spared: usize, may_stay: bool, cx: &Cx) -> Turn {
        let expired = self.expired;
        let Some(mut queue) = self.next_queue(cx) else {
            return match self.expired != expired {
                true => Turn::Gone,
                false => Turn::None,
            };
        };
        // A live entry is about to leave. Expired ones go first: the
        // other queue's tail, then, if a deadline has passed since the
        // last purge and the writes since have paid for it, every entry
        // in both queues.
        if cx.ms != 0 {
            self.live_front(queue ^ 1, cx);
            if self.soonest <= cx.ms && self.since_purge.saturating_mul(PURGE_RATIO) >= self.slots()
            {
                self.purge(cx);
            }
        }
        if self.expired != expired {
            return Turn::Gone;
        }
        if SPARES {
            let v = &self.fifo[queue as usize];
            if v.get(0).is_some_and(|e| e.as_ptr() as usize == spared) {
                if v.entries() > 1 {
                    // It has the place of the one it replaced. Those behind it
                    // are as old by now.
                    self.pass_over(queue);
                    return Turn::Kept;
                }
                queue ^= 1;
                if !self.live_front(queue, cx) {
                    return Turn::None;
                }
            }
        }
        let f = self.fifo[queue as usize]
            .get(0)
            .expect("a live front")
            .flags()
            .load(Relaxed);
        let e = self.pop_warm(queue, cx).expect("a live front");
        let may_stay = may_stay && (!SPARES || !e.wide() || self.earns_its_place(&e));
        self.goes_round(queue, e, f, may_stay, cx)
    }

    /// Whether one read is enough for `e`, a wide entry, to stay when it is its turn to
    /// make room for another, or to come back to FREQUENT. It is little for as much as
    /// it takes the place of.
    fn earns_its_place(&self, e: &Entry) -> bool {
        self.common.stays(e.cost(), self.mean_cost())
    }

    /// What an entry costs on average, of those the shard is charged for alone: what
    /// a large one has the place of. If it has no such entries, there is no other to
    /// have it, and that is of all.
    fn mean_cost(&self) -> usize {
        let entries: usize = self.fifo.iter().map(Fifo::entries).sum();
        let wide = self.large.as_ref().map_or(0, |l| l.wide);
        let mean = match entries.saturating_sub(wide) {
            0 => self.cost() / entries.max(1),
            own => (self.used() - self.wide) / own,
        };
        mean.max(1)
    }

    /// `e`, which was evicted from RECENT, is back: whether it is to be in FREQUENT.
    #[cold]
    #[inline(never)]
    fn returns(&self, e: &Entry) -> bool {
        let cost = e.cost();
        if !self.common.large(cost) {
            return true;
        }
        self.common.unread_returned(cost);
        // One read is little yet for a wide one, for as many as it would be in the way
        // of there, where it is last to go. One more, and it is there.
        !e.wide() || self.earns_its_place(e)
    }

    #[cold]
    #[inline(never)]
    fn unread_evicted(&self, e: &Entry) {
        let mean = self.mean_cost();
        self.common.unread_evicted(e.cost(), e.wide(), mean);
    }

    /// What the entries of this shard cost, whoever is charged for them.
    fn cost(&self) -> usize {
        self.used() + self.wide * (self.common.shards() - 1)
    }

    /// `e`, just taken from `queue`, with the flags `f`, has had its turn: it goes on
    /// to FREQUENT if it has the hits for it and `may_stay`, or is evicted.
    #[inline(always)]
    fn goes_round(&mut self, queue: u8, e: Entry, f: u8, may_stay: bool, cx: &Cx) -> Turn {
        let twice = f & REFERENCED != 0;
        if queue == FREQUENT && e.stage() & ADMITTED_ONCE != 0 {
            self.judge(1, twice as u32);
        }
        let once = queue == RECENT && !twice && f & HALF != 0;
        if may_stay && (twice || (once && self.admit_once)) {
            e.flags().store(HALF, Relaxed);
            e.set_stage(if once { ADMITTED_ONCE } else { 0 });
            self.promote(e);
            Turn::Kept
        } else {
            self.evict(queue, e, once, cx);
            Turn::Gone
        }
    }

    /// Move the entry at the front of `queue` to its back.
    fn pass_over(&mut self, queue: u8) {
        if let Some(e) = self.pop(queue) {
            self.push(queue, e);
            if queue == RECENT {
                // The young are one place further from the back.
                self.young += 1;
            }
        }
    }

    /// Slots in both queues, holes included: what a purge may walk.
    #[inline]
    fn slots(&self) -> usize {
        self.fifo.iter().map(Fifo::len).sum()
    }

    /// Reclaim every expired entry in both queues, wherever it is, and
    /// learn the earliest deadline left. A queue tail is all that
    /// [`replace`](Self::replace) sees otherwise, and an expired entry
    /// behind a live tail (written after it, or moved to FREQUENT) would
    /// outlast live entries evicted ahead of it. Blocks with nothing due
    /// are skipped unread, and those read get exact bounds again. Called
    /// only once [`soonest`](Self::soonest) has passed, and once the writes
    /// since the last purge are a [`PURGE_RATIO`]th of the slots, so that
    /// what walking them costs is spread over those writes.
    #[cold]
    fn purge(&mut self, cx: &Cx) {
        let mut soonest = u64::MAX;
        for queue in [RECENT, FREQUENT] {
            let mut pos = 0;
            while pos < self.fifo[queue as usize].len() {
                let (mut bound, end) = self.fifo[queue as usize].due(pos);
                if bound < cx.ms {
                    bound = self.reclaim_expired(queue, pos..end, cx);
                    self.fifo[queue as usize].set_due(pos, bound);
                }
                // Back from `deadline - 1` to a deadline (none stays none).
                soonest = soonest.min(bound.saturating_add(1));
                pos = end;
            }
        }
        self.soonest = soonest;
        self.since_purge = 0;
    }

    /// Reclaim the expired entries in slots `range` of `queue`, leaving
    /// holes as deletes do. Returns the least `deadline - 1` (wrapping, as
    /// [`Block::soonest`] keeps it) of the entries left in the range.
    fn reclaim_expired(&mut self, queue: u8, range: std::ops::Range<usize>, cx: &Cx) -> u64 {
        let mut bound = u64::MAX;
        for i in range {
            let Queues { w, fifo, .. } = self;
            let fifo = &fifo[queue as usize];
            if let Some(e) = fifo.get(i + AHEAD) {
                e.prefetch_header();
            }
            let Some(e) = fifo.get(i) else {
                continue;
            };
            if !e.expired(cx.ms) {
                bound = bound.min(e.deadline().wrapping_sub(1));
                continue;
            }
            if let Some(h) = cx.index.remove_if_same(w, e.hash(), e, None, cx.guard) {
                self.mark_dead(h, cx.guard);
                self.expired += 1;
            }
        }
        bound
    }

    /// Evict `e`, out of `queue` already, `once` if it leaves RECENT with
    /// one hit: out of the index with a ghost that says where it came from.
    #[inline(always)]
    fn evict(&mut self, queue: u8, e: Entry, once: bool, cx: &Cx) {
        let mut note = if queue == FREQUENT { FROM_FREQUENT } else { 0 };
        if once {
            note = HIT_ONCE;
            self.judge(1, 0);
        }
        if queue == RECENT {
            // Not one that was read, if too little to stay: its place was put to use.
            if e.unread() && e.flags().load(Relaxed) & (HALF | REFERENCED) == 0 {
                self.unread_evicted(&e);
            }
            self.recent_evictions += 1;
            if self.recent_evictions >= self.witness_at {
                self.take_witness(e.hash(), cx.index.len() as u64);
            }
        }
        self.drop_popped(e, Some(note), cx);
        self.evicted += 1;
    }

    /// Tally the outcome of one-hit entries, and when [`JUDGE_AT`] are
    /// on it decide whether the next ones move to FREQUENT. Halving the
    /// tallies then makes the score a moving one.
    ///
    /// The score leans against in one case: an entry moved to an empty
    /// FREQUENT is the next to leave it, with no time to be hit. Leaving
    /// those out moves the miss ratio by 0.0003 at most (round 25).
    fn judge(&mut self, seen: u32, wanted: u32) {
        self.once_seen += seen;
        self.once_wanted += wanted;
        if self.once_seen >= JUDGE_AT {
            self.admit_once = self.once_wanted * ONCE_ODDS >= self.once_seen;
            self.once_seen /= 2;
            self.once_wanted /= 2;
        }
    }

    /// A key evicted from `from` was written again while its ghost lasted:
    /// that queue was too small for it. Move RECENT's target towards it, by
    /// what the new entry is charged (`cost`) times ARC's step (the ratio of
    /// the two ghost populations, so the scarcer kind of evidence weighs more).
    fn adapt(&mut self, from_frequent: bool, cost: usize, ghosts: [usize; 2]) {
        let [recent, frequent] = ghosts;
        if from_frequent {
            let step = (recent / (frequent + 1)).max(1) * ADAPT * cost;
            self.target = self.target.saturating_sub(step);
        } else {
            let step = (frequent / (recent + 1)).max(1) * ADAPT * cost;
            self.target = self.target.saturating_add(step).min(self.common.slice());
        }
    }

    /// Remember the key RECENT is evicting as a witness, in the slot of
    /// the one evicted longest ago (a free slot counts as that). Slots
    /// fill [`WITNESS_GAP`] evictions apart; after that a witness is
    /// replaced once it has been gone for `len` evictions, the shard's
    /// entries, which is longer than a cycle that fits.
    #[cold]
    fn take_witness(&mut self, hash: u64, len: u64) {
        let now = self.recent_evictions;
        *self.witness.iter_mut().min_by_key(|w| w.1).unwrap() = (hash, now);
        let oldest = self.witness.iter().map(|w| w.1).min().unwrap();
        self.witness_at = (now + WITNESS_GAP).max(if oldest == 0 { 0 } else { oldest + len });
    }

    /// The witness in slot `i` was written again: a key RECENT evicted has
    /// come back, and the evictions that took, with the entries RECENT
    /// held it for, are the length of its cycle if it is in one. When
    /// [`CYCLE_RETURNS`] witnesses in a row have come back from the same
    /// distance, the keys RECENT is evicting are a working set read in a
    /// cycle, and RECENT is too small to keep a key until its turn comes
    /// round: give RECENT room for the cycle, unless that is more than the
    /// shard's `len` entries, which no target can make fit.
    ///
    /// Ghost hits cannot do this in a full index, where a cycle that
    /// nearly fills the shard is several times longer than a ghost lasts.
    #[cold]
    fn witness_return(&mut self, i: usize, cost: usize, len: usize) {
        let (_, at) = std::mem::take(&mut self.witness[i]);
        let now = self.recent_evictions;
        // Its slot is free: the next key evicted takes it.
        self.witness_at = now;
        let age = now - at;
        let recent = self.fifo[RECENT as usize].entries() as u64;
        if at == 0 || age + recent > len as u64 {
            return;
        }
        if age.abs_diff(self.cycle_age.into()) > age / 32 {
            self.cycle_returns = 0;
        }
        self.cycle_age = u32::try_from(age).unwrap_or(u32::MAX);
        self.cycle_returns += 1;
        if self.cycle_returns >= CYCLE_RETURNS {
            // Room for the whole cycle and a little over, taking this
            // entry's cost for every key's.
            let cycle = usize::try_from(age + recent).unwrap_or(usize::MAX);
            let room = (cycle + cycle / 32 + 1).saturating_mul(cost);
            self.target = self.target.max(room).min(self.common.slice());
        }
    }

    /// Close the holes of a queue once they are most of its slots, a
    /// [`CLOSE_CHUNK`] at each call. Deletes and expiries leave holes
    /// (overwrites reuse theirs), and a queue whose front is not moving would
    /// otherwise keep them for good. Entries only move towards the back, so
    /// neither the crawler nor [`end_youth`](Self::end_youth) passes one over.
    /// Returns whether there is more to do.
    #[inline]
    fn maybe_compact(&mut self) -> bool {
        let mut more = false;
        for v in &mut self.fifo {
            if v.gap.is_some() || v.holes > v.len / 2 {
                more |= v.close_holes(CLOSE_CHUNK, &mut self.spare);
            }
        }
        more
    }
}

impl Drop for Queues {
    fn drop(&mut self) {
        self.settle();
    }
}

/// The shard's mutex around its [`Queues`], which every way in hands out
/// [settled](Queues::settle): a hold that did not start so could read a
/// slot whose entry is freed.
struct Locked(Mutex<Queues>);

impl Locked {
    #[inline]
    fn lock(&self) -> MutexGuard<'_, Queues> {
        let mut q = self.0.lock();
        q.settle();
        q
    }

    #[inline]
    fn try_lock(&self) -> Option<MutexGuard<'_, Queues>> {
        let mut q = self.0.try_lock()?;
        q.settle();
        Some(q)
    }

    #[cfg(unix)]
    fn into_inner(self) -> Queues {
        let mut q = self.0.into_inner();
        q.settle();
        q
    }
}

/// Per-shard writer counters, summed by [`Cache::stats`](super::Cache::stats).
/// Beside what else a write that evicts changes. Readers count GETs and DELs
/// on per-thread lines instead (`counters.rs`): a hot key's readers would
/// all write this one.
#[derive(Default)]
pub(super) struct ShardStats {
    pub(super) evictions: AtomicU64,
    /// Entries reclaimed because their deadline passed.
    pub(super) expired: AtomicU64,
}

/// Aligned so consecutive shards in the cache's slice never share a cache
/// line (at 128 bytes, also not an adjacent-line prefetch pair): one shard's
/// writer counters must not evict the line another shard's readers need.
/// Field order keeps the index's reader-hot line first and the mutex, queues,
/// budgets and stats (writer-only) after it.
#[repr(C, align(128))]
pub struct Shard {
    index: Index,
    q: Locked,
    pub(super) stats: ShardStats,
    /// Up to a power of two, or finding a key's shard takes more than a
    /// shift: two instructions of every lookup.
    _rest: [u64; 32],
}

/// The lines that [`Queues`] is laid out by, on the targets it was measured
/// on: a field added in the wrong place moves the rest.
#[cfg(all(target_pointer_width = "64", not(miri)))]
const _: () = {
    const fn line(field: usize) -> usize {
        (std::mem::offset_of!(Shard, q) + 8 + field) / 64
    }
    use std::mem::{offset_of, size_of};
    assert!(size_of::<Fifo>() == 96 && offset_of!(Fifo, first) == 64);
    assert!(size_of::<Locked>() == 8 + size_of::<Queues>());
    assert!(line(offset_of!(Queues, pending)) == 4 && line(offset_of!(Queues, capacity)) == 4);
    assert!(line(offset_of!(Queues, released)) == 5 && line(offset_of!(Queues, target)) == 5);
    assert!(line(offset_of!(Queues, fifo)) == 6 && line(offset_of!(Queues, spare)) == 9);
    assert!(line(offset_of!(Queues, witness)) == 10 && line(offset_of!(Queues, witness_at)) == 11);
    assert!(offset_of!(Shard, stats) / 64 == 11 && size_of::<Shard>() == 1024);
};

/// What one [`Shard::crawl`] call did.
#[derive(Clone, Copy, Debug, Default)]
pub struct Crawled {
    /// Queue slots looked at, or passed over in blocks with nothing due.
    pub scanned: usize,
    /// Expired entries reclaimed among them.
    pub expired: usize,
    /// Whether the walk reached the end of the last queue; the next call
    /// starts a new pass.
    pub done: bool,
    pub retired: Retired,
}

impl Shard {
    /// The only shard of a cache of `capacity` bytes.
    #[cfg(test)]
    pub fn new(capacity: usize) -> Self {
        Self::one_of(Arc::new(Common::new(capacity, 1)))
    }

    /// One of those that share `common`.
    pub fn one_of(common: Arc<Common>) -> Self {
        let capacity = common.room(0);
        Self {
            index: Index::new(),
            q: Locked(Mutex::new(Queues {
                pending: None,
                leases: Leases::new(),
                since_purge: 0,
                quiet: 0,
                admit_once: false,
                bytes: [0; 2],
                capacity,
                released: Retired::default(),
                w: Writer::new(),
                soonest: u64::MAX,
                target: capacity * START_PCT / 100,
                fifo: Default::default(),
                spare: Vec::new(),
                crawl: (RECENT, 0),
                large: None,
                cycle_age: 0,
                cycle_returns: 0,
                once_seen: 0,
                once_wanted: 0,
                witness: [(0, 0); WITNESSES],
                witness_at: WITNESS_GAP,
                recent_evictions: 0,
                young: 0,
                common,
                wide: 0,
                evicted: 0,
                expired: 0,
            })),
            stats: ShardStats::default(),
            _rest: [0; 32],
        }
    }

    #[inline]
    pub fn prefetch(&self, hash: u64, guard: &Guard) {
        self.index.prefetch(hash, guard);
    }

    #[inline(always)]
    pub fn prefetch_entries<'g>(&self, hash: u64, guard: &'g Guard) -> Option<Candidate<'g>> {
        self.index.prefetch_entries(hash, guard)
    }

    /// `old`, entries of this shard, are about to be replaced or removed,
    /// each from a slot anywhere in its queue: start those misses together,
    /// for the writes to find done or on their way. Reads the entries'
    /// headers, which the caller has prefetched. Only a hint: an entry that
    /// has left its queue by now wastes a fetch, and all of it is skipped if
    /// another writer holds the mutex.
    pub fn warm_slots<'g>(&self, old: impl Iterator<Item = EntryRef<'g>>) {
        let Some(q) = self.q.try_lock() else {
            return;
        };
        for e in old {
            q.fifo[usize::from(e.queue() == FREQUENT)].prefetch_slot(&e);
        }
    }

    #[inline]
    pub fn get<'g>(&self, hash: u64, key: &[u8], guard: &'g Guard) -> Option<EntryRef<'g>> {
        self.index.get(hash, key, guard)
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Whether any entry written here ever had a deadline: shards that
    /// never held one are not crawled.
    #[inline]
    pub fn has_ttl(&self) -> bool {
        self.index.has_ttl()
    }

    /// [`store`](Self::store) of a new entry for `key` and `value`.
    #[cfg(test)]
    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
        hash: u64,
        deadline: u64,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> Retired {
        self.store(Entry::new(key, value, hash, deadline), now, guard)
    }

    /// Insert or replace `entry`, built already with its hash and deadline
    /// (0 for none). `now` is read only if this entry or the shard has a
    /// deadline. Returns what was retired (replaced, evicted or expired)
    /// under `guard`. Callers should run [`check_fits`] first: an oversized
    /// entry is stored anyway and evicts everything else.
    pub fn store(&self, entry: Entry, now: impl FnOnce() -> u64, guard: &Guard) -> Retired {
        let cx = self.cx(entry.deadline() != 0, now, guard);
        let mut q = self.q.lock();
        self.put::<false>(&mut q, entry, &cx);
        q.keep_warm(&self.index, guard);
        self.take(&mut q)
    }

    /// [`store`](Self::store) of each of `entries` in turn, in one hold of
    /// the mutex: each is stored, replaces and evicts exactly as it would
    /// alone. `ttl` says whether any has a deadline. The caller has asked for
    /// the entries they will most likely replace, all their lines, as
    /// `Cache::set_many` does. Keep runs short: every other writer of the
    /// shard waits for all of it.
    pub fn store_many(
        &self,
        entries: impl IntoIterator<Item = Entry>,
        ttl: bool,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> Retired {
        let cx = self.cx(ttl, now, guard);
        let mut q = self.q.lock();
        for e in entries {
            self.put::<true>(&mut q, e, &cx);
        }
        q.keep_warm(&self.index, guard);
        self.take(&mut q)
    }

    /// The context of a write; `ttl` if it stores an entry with a deadline.
    /// The clock is read only if the write or the shard has a deadline.
    #[inline(always)]
    fn cx<'a>(&'a self, ttl: bool, now: impl FnOnce() -> u64, guard: &'a Guard) -> Cx<'a> {
        let had_ttl = self.has_ttl();
        if ttl && !had_ttl {
            self.index.mark_ttl();
        }
        Cx {
            index: &self.index,
            guard,
            ms: if ttl || had_ttl { now() } else { 0 },
        }
    }

    /// The body of [`store`](Self::store), under the mutex. `WARM`: the
    /// lines of the entry it will most likely replace are on their way.
    #[inline(always)]
    fn put<const WARM: bool>(&self, q: &mut Queues, mut entry: Entry, cx: &Cx) {
        // The write before this one may have been in the same hold.
        q.settle();
        let (hash, guard) = (entry.hash(), cx.guard);
        let cost = q.weigh(&entry);
        q.leases.cancel(hash);
        q.since_purge = q.since_purge.saturating_add(1);
        q.quiet = q.quiet.saturating_add(1);
        if entry.wide() && q.common.passes(entry.cost()) {
            return self.pass(q, &entry, cx);
        }
        // Replace first, releasing the old entry's budget before eviction:
        // overwriting a key at full capacity must not evict `cost` bytes of
        // neighbours on top of the entry it replaces.
        // The new entry is not in any queue yet, so eviction cannot reach it.
        let mut to = RECENT;
        let mut hole = None;
        match self.index.insert(&mut q.w, hash, entry.twin(), guard) {
            Inserted::New(ghost) => {
                let len = self.index.len();
                // Evicted not long ago and wanted again: it starts in
                // FREQUENT as an entry does that was moved there.
                if let Some(g) = ghost
                    && g.age() <= ghost_life(len)
                {
                    to = FREQUENT;
                    entry.flags().store(HALF, Relaxed);
                    entry.set_stage(0);
                    if g.note() & HIT_ONCE != 0 {
                        q.judge(0, 1);
                    }
                    let from_frequent = g.note() & FROM_FREQUENT != 0;
                    if !from_frequent && may_be_large(&entry, cost) && !q.returns(&entry) {
                        to = RECENT;
                    }
                    q.adapt(from_frequent, cost, self.index.ghosts());
                }
                if let Some(i) = q.witness.iter().position(|w| w.0 == hash) {
                    q.witness_return(i, cost, len);
                }
            }
            // An overwrite is the same object with a new value: it keeps
            // its place in its queue and its flags, and counts as a hit.
            Inserted::Replaced(old) => {
                entry.flags().store(old.flags().load(Relaxed), Relaxed);
                entry.set_stage(old.stage());
                entry.touch();
                // Its chunk is soon a new entry's, whose bytes would wait
                // for these lines.
                if !WARM {
                    old.prefetch_chunk(1);
                }
                let was = q.weight(&old);
                if q.used() - was + cost <= q.capacity
                    && let Some(i) = q.fifo[old.queue() as usize].slot_of(&old)
                {
                    q.swap(i, old, was, entry, cost, guard);
                    return;
                }
                let (queue, seq) = q.mark_dead(old, guard);
                to = queue;
                hole = Some(seq);
            }
            // Colliding hashes filled both of the key's buckets; the index
            // pushed an unrelated entry out rather than grow. Evict it.
            Inserted::Displaced(old) => {
                q.evicted += 1;
                q.mark_dead(old, guard);
            }
        }
        q.evict_stranded(guard);
        // For one charged to all shards the caller has them make room in turn. To
        // begin with this one every time would leave it as small as it is, however
        // many more of its keys are asked for than of another's.
        if q.over(cost) && !entry.wide() {
            if cost > LARGE_MIN {
                q.replace_unread(cost, cx);
            }
            while q.used() + cost > q.capacity && q.replace(cx) {}
        }
        // Only now: a purge above learns the soonest deadline anew from the
        // queues, which this entry is not in yet.
        if entry.deadline() != 0 {
            q.soonest = q.soonest.min(entry.deadline());
        }
        // The old entry's slot, unless making room popped it.
        let popped = q.fifo[to as usize].popped;
        if let Some(i) = hole.and_then(|seq: u64| seq.checked_sub(popped)) {
            entry.set_queue(to);
            q.bytes[to as usize] += cost;
            q.joins(&entry, cost);
            if to == RECENT {
                q.list(&entry, cost);
            }
            q.fifo[to as usize].fill(i as usize, entry);
        } else {
            if to == RECENT {
                q.end_youth();
                q.list(&entry, cost);
            }
            q.enqueue(to, entry, cost);
        }
        if cost > LARGE_MIN {
            // `replace_unread` leaves holes. Not before the one above is filled.
            q.maybe_compact();
        }
    }

    /// What is left of [`put`](Self::put) for an entry that would go again at once
    /// ([`Common::passes`]): what its key had goes, and it counts as evicted. It is
    /// never in the index, so no reader holds it, and dropping it frees its memory
    /// there and then.
    #[cold]
    #[inline(never)]
    fn pass(&self, q: &mut Queues, entry: &Entry, cx: &Cx) {
        if let Some(e) = self
            .index
            .remove(&mut q.w, entry.hash(), entry.key(), cx.guard)
        {
            let live = !e.expired(cx.ms);
            q.deleted(e, live, cx.guard);
            q.maybe_compact();
        }
        q.evicted += 1;
    }

    /// Remove `key`: whether it was present (an expired entry is removed
    /// but was not; `now` is read only for an entry with a deadline), and
    /// what was retired.
    pub fn del(
        &self,
        hash: u64,
        key: &[u8],
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> (bool, Retired) {
        let (found, retired) = self.getdel(hash, key, now, guard);
        (found.is_some(), retired)
    }

    /// Remove `key` and hand back its entry if it was live: [`del`](Self::del)
    /// that lends out what it took out, borrowed under `guard` (the entry is
    /// retired under it, so no reference count is taken). An expired entry
    /// is removed all the same, but is not handed back.
    pub fn getdel<'g>(
        &self,
        hash: u64,
        key: &[u8],
        now: impl FnOnce() -> u64,
        guard: &'g Guard,
    ) -> (Option<EntryRef<'g>>, Retired) {
        let mut q = self.q.lock();
        q.leases.cancel(hash);
        let Some(e) = self.index.remove(&mut q.w, hash, key, guard) else {
            return (None, Retired::default());
        };
        let live = !e.expired_by(now);
        // SAFETY: `deleted` retires `e` under `guard`.
        let found = live.then(|| unsafe { EntryRef::unlinked(&e, guard) });
        q.deleted(e, live, guard);
        q.maybe_compact();
        (found, self.take(&mut q))
    }

    /// [`redeem`](Self::redeem) for a value there is no space for: `key` is
    /// removed in its place, in the same hold of the mutex.
    #[cold]
    pub fn redeem_unfit(
        &self,
        hash: u64,
        key: &[u8],
        token: u64,
        now: u64,
        guard: &Guard,
    ) -> (bool, Retired) {
        let mut q = self.q.lock();
        if !q.leases.redeem(hash, key, token, now) {
            return (false, Retired::default());
        }
        if let Some(e) = self.index.remove(&mut q.w, hash, key, guard) {
            let live = !e.expired(now);
            q.deleted(e, live, guard);
            q.maybe_compact();
        }
        (true, self.take(&mut q))
    }

    /// [`getdel`](Self::getdel) of each `(hash, key)`, in order, asking `decide` about
    /// each key first (the length of its live value, or `None` for one
    /// absent or expired): [`Verdict::Take`] removes it, [`Verdict::Keep`]
    /// leaves a live entry where it is, and [`Verdict::Stop`] leaves this
    /// key and those after it untouched and unanswered. `found` hears of
    /// each key answered, in order. Returns what was retired, and whether
    /// it stopped.
    pub fn getdel_while<'k, 'g>(
        &self,
        keys: impl IntoIterator<Item = (u64, &'k [u8])>,
        mut now: impl FnMut() -> u64,
        guard: &'g Guard,
        decide: &mut impl FnMut(Option<usize>) -> Verdict,
        mut found: impl FnMut(Taken<'g>),
    ) -> (Retired, bool) {
        let mut q = self.q.lock();
        let (mut removed, mut stopped) = (false, false);
        for (hash, key) in keys {
            let (mut verdict, mut live) = (Verdict::Take, None);
            let r = self.index.remove_if(&mut q.w, hash, key, guard, |e| {
                if !e.expired_by(&mut now) {
                    live = Some(e.value().len());
                }
                verdict = decide(live);
                // An expired entry is reclaimed unless this is a stop.
                verdict == Verdict::Take || (live.is_none() && verdict == Verdict::Keep)
            });
            if r.is_none() {
                verdict = decide(None);
            }
            if verdict == Verdict::Stop {
                stopped = true;
                break;
            }
            let taken = match r {
                None => {
                    q.leases.cancel(hash);
                    Taken::Missing
                }
                Some(None) => Taken::Kept(live.unwrap_or(0)),
                Some(Some(e)) => {
                    removed = true;
                    q.leases.cancel(hash);
                    let t = match live {
                        // SAFETY: retired below under `guard`, which keeps
                        // the entry alive as long as the reference.
                        Some(_) => Taken::Value(unsafe { EntryRef::unlinked(&e, guard) }),
                        None => Taken::Missing,
                    };
                    q.deleted(e, live.is_some(), guard);
                    t
                }
            };
            found(taken);
        }
        if removed {
            q.maybe_compact();
        }
        (self.take(&mut q), stopped)
    }

    /// [`del`](Self::del) of each `(hash, key)` in turn, in one hold of the
    /// mutex, handing each one's answer to `found` as it is known. Keep
    /// runs short, as for [`store_many`](Self::store_many).
    pub fn del_many<'k>(
        &self,
        keys: impl IntoIterator<Item = (u64, &'k [u8])>,
        mut now: impl FnMut() -> u64,
        guard: &Guard,
        mut found: impl FnMut(bool),
    ) -> Retired {
        let mut q = self.q.lock();
        let mut removed = false;
        for (hash, key) in keys {
            q.leases.cancel(hash);
            let Some(e) = self.index.remove(&mut q.w, hash, key, guard) else {
                found(false);
                continue;
            };
            let live = !e.expired_by(&mut now);
            q.deleted(e, live, guard);
            removed = true;
            found(live);
        }
        if removed {
            q.maybe_compact();
        }
        self.take(&mut q)
    }

    /// The lease side of a read of `key` that found no live entry, or only
    /// `early`, one it drew an early refresh on, at clock reading `now`. In
    /// one hold of the mutex, so no write lands between the look and the
    /// grant: a live entry other than `early` found now (written since the
    /// read looked) is the answer; so is `early` itself while another reader
    /// holds the lease, since that one refreshes it. Otherwise a lease of
    /// `ms` is granted, unless one is out.
    pub fn lease<'g>(
        &self,
        hash: u64,
        key: &[u8],
        early: Option<&Entry>,
        now: u64,
        ms: u64,
        guard: &'g Guard,
    ) -> Result<EntryRef<'g>, Grant> {
        let mut q = self.q.lock();
        let capacity = q.capacity;
        let live = self.index.get(hash, key, guard).filter(|e| !e.expired(now));
        if let Some(e) = live {
            if early.is_none_or(|old| !Entry::ptr_eq(old, &e)) || q.leases.held(hash, key, now) {
                return Ok(e);
            }
            return match q.leases.grant(hash, key, now, ms, capacity) {
                // Not reached (`held` said no lease is out on `key`); an
                // entry to read beats a wait regardless.
                Grant::Wait(_) => Ok(e),
                g => Err(g),
            };
        }
        Err(q.leases.grant(hash, key, now, ms, capacity))
    }

    /// Store `entry` if `token` is the lease out on its key at `now`, which
    /// it takes back: whether it was, and what was retired. Refused, the
    /// entry is dropped and nothing changes.
    pub fn redeem(&self, entry: Entry, token: u64, now: u64, guard: &Guard) -> (bool, Retired) {
        let cx = self.cx(entry.deadline() != 0, || now, guard);
        let mut q = self.q.lock();
        if !q.leases.redeem(entry.hash(), entry.key(), token, now) {
            drop(q);
            return (false, Retired::default());
        }
        self.put::<false>(&mut q, entry, &cx);
        (true, self.take(&mut q))
    }

    /// Store `entry` unless its key holds an entry live at `now`: whether
    /// it was stored, and what was retired. The look and the store are one
    /// hold of the mutex, so of racing adds of a key exactly one stores. An
    /// expired entry counts as absent and is replaced; an entry inside its
    /// early refresh window is live. Stored, it cancels a lease on the key
    /// as any write does; refused, the entry is dropped and nothing changes.
    pub fn add(&self, entry: Entry, now: u64, guard: &Guard) -> (bool, Retired) {
        let cx = self.cx(entry.deadline() != 0, || now, guard);
        let mut q = self.q.lock();
        let live = self.index.get(entry.hash(), entry.key(), guard);
        if live.is_some_and(|e| !e.expired(now)) {
            drop(q);
            return (false, Retired::default());
        }
        self.put::<false>(&mut q, entry, &cx);
        (true, self.take(&mut q))
    }

    /// Give the live entry of `key` a TTL of `ttl_ms` (0 for none), in
    /// place: whether there was one. The value, the entry's place in its
    /// queue, its early refresh window and a lease on the key are left as
    /// they are. An expired entry is absent and stays expired: the clock is
    /// read under the mutex, so no later than any reader that found the
    /// entry expired before it was taken.
    pub fn expire(
        &self,
        hash: u64,
        key: &[u8],
        ttl_ms: u64,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> bool {
        let mut q = self.q.lock();
        let Some(e) = self.index.get(hash, key, guard) else {
            return false;
        };
        let now = now();
        if e.expired(now) {
            return false;
        }
        let deadline = deadline(ttl_ms, || now);
        if deadline != 0 {
            // Before the deadline is visible: a shard with one is crawled.
            self.index.mark_ttl();
            // The bounds the purge and the crawler skip by may only be too
            // low: lower them for a deadline sooner than they allow for. A
            // later deadline, or none, leaves them as safe as they were.
            let fifo = &mut q.fifo[e.queue() as usize];
            let i = fifo
                .find(&e)
                .expect("an entry in the index is in its queue");
            fifo.lower(i, deadline);
            q.soonest = q.soonest.min(deadline);
        }
        e.set_deadline(deadline);
        true
    }

    /// Reclaim `e`, which a reader found expired, if the mutex is free and
    /// `e` is expired still at clock reading `now`: an EXPIRE may have
    /// given it a later deadline since the reader looked, and only the
    /// mutex's holder changes one. A reader never waits for the mutex:
    /// otherwise a queue tail or the crawler gets the entry later.
    #[cold]
    pub fn reclaim(&self, e: &Entry, now: u64, guard: &Guard) -> Retired {
        let Some(mut q) = self.q.try_lock() else {
            return Retired::default();
        };
        if !e.expired(now) {
            return Retired::default();
        }
        // No compaction here: a reader never pays for a queue walk; the
        // next write does it.
        if let Some(h) = self
            .index
            .remove_if_same(&mut q.w, e.hash(), e, None, guard)
        {
            q.mark_dead(h, guard);
            q.expired += 1;
        }
        self.take(&mut q)
    }

    /// Walk up to `budget` queue slots on from where the last call stopped
    /// (RECENT, then FREQUENT, each front to back) and reclaim the
    /// entries expired at clock reading `ms`: out of the index and budget at
    /// once, leaving holes as deletes do. The position survives
    /// pops and compaction between calls; entries moved to a queue the walk
    /// has passed wait for the next pass.
    pub fn crawl(&self, budget: usize, ms: u64, guard: &Guard) -> Crawled {
        let mut c = Crawled::default();
        // Slots read; a block skipped unread counts as one.
        let mut read = 0;
        let index = &self.index;
        let cx = Cx { index, guard, ms };
        let mut q = self.q.lock();
        let expired = q.expired;
        while read < budget {
            let (queue, at) = q.crawl;
            let fifo = &q.fifo[queue as usize];
            let (len, popped) = (fifo.len(), fifo.popped);
            let pos = at.saturating_sub(popped) as usize;
            if pos >= len {
                let next = queue ^ 1;
                q.crawl = (next, q.fifo[next as usize].popped);
                if queue == FREQUENT {
                    c.done = true;
                    break;
                }
                continue;
            }
            let (bound, block_end) = fifo.due(pos);
            if bound >= ms {
                c.scanned += block_end - pos;
                read += 1;
                q.crawl = (queue, popped + block_end as u64);
                continue;
            }
            let end = block_end.min(pos + budget - read);
            let whole = fifo.block_start(pos) && end == block_end;
            let bound = q.reclaim_expired(queue, pos..end, &cx);
            if whole {
                q.fifo[queue as usize].set_due(pos, bound);
            }
            c.scanned += end - pos;
            read += end - pos;
            q.crawl = (queue, popped + end as u64);
        }
        c.expired = (q.expired - expired) as usize;
        q.maybe_compact();
        c.retired = self.take(&mut q);
        c
    }

    /// What the last operation released, with its evictions and
    /// expirations added to the stats on the way: only here, under the
    /// mutex, so the adds need not be locked.
    #[inline]
    fn take(&self, q: &mut Queues) -> Retired {
        let (evicted, expired) = (
            std::mem::take(&mut q.evicted),
            std::mem::take(&mut q.expired),
        );
        add_unshared(&self.stats.evictions, evicted.into());
        add_unshared(&self.stats.expired, expired.into());
        std::mem::take(&mut q.released)
    }

    /// The bytes charged to the shard: over all of a cache's shards, those of
    /// its entries.
    pub fn used_bytes(&self) -> usize {
        self.q.lock().load()
    }

    /// [`used_bytes`](Self::used_bytes), and those of the entries' own
    /// allocations among them (slab chunks, and pages beyond the slab): all but
    /// their slots.
    pub fn usage(&self) -> (usize, usize) {
        // The index's length read under the same lock: a write between the two
        // could otherwise take it past the other.
        let q = self.q.lock();
        let used = q.load();
        let slots = self.index.len() * SLOT_OVERHEAD;
        (used, used.saturating_sub(slots))
    }

    /// Go by the budget there is now. A smaller one is reached by the writes that
    /// follow, each evicting until it fits.
    pub fn refit(&self) {
        let mut q = self.q.lock();
        q.refit();
        q.target = q.target.min(q.common.slice());
    }

    /// Check that what the shard is charged is what its entries add up to: its
    /// parts of its own wide ones.
    #[cfg(test)]
    pub fn check_charged(&self) -> (usize, usize) {
        let q = self.q.lock();
        let (mut bytes, mut wide, mut number, mut unread) = ([0; 2], [0; 2], 0, vec![]);
        for queue in [RECENT, FREQUENT] {
            for e in q.fifo[queue as usize].iter() {
                bytes[queue as usize] += q.weight(e);
                wide[queue as usize] += if e.wide() { q.weight(e) } else { 0 };
                number += e.wide() as usize;
                assert!(queue == RECENT || !e.unread());
                if e.unread() {
                    unread.push(e);
                }
            }
        }
        let sum = wide[0] + wide[1];
        assert_eq!((bytes, sum), (q.bytes, q.wide));
        let large = q.large.as_ref().map_or((0, 0), |l| (l.wide, l.frequent));
        assert_eq!((number, wide[FREQUENT as usize]), large);
        let cost: usize = unread.iter().map(|e| e.cost()).sum();
        let mut unread: Vec<_> = unread.into_iter().map(Listed::new).collect();
        let mut listed: Vec<Listed> = vec![];
        listed.extend(q.unread());
        listed.sort_unstable();
        unread.sort_unstable();
        assert_eq!(listed, unread);
        (sum, cost)
    }

    /// Have the shard, the only one, keep to `capacity` bytes.
    #[cfg(test)]
    pub fn set_capacity(&self, capacity: usize) {
        self.q.lock().common.set_slice(capacity);
        self.refit();
    }

    /// What the shard [holds](Holds), but for the entry at `spared`.
    pub fn holds(&self, spared: usize, now: impl FnOnce() -> u64, guard: &Guard) -> Holds {
        let cx = self.cx(false, now, guard);
        self.q.lock().holds(spared, &cx)
    }

    /// Have entries of the shard give way to the wide one at `spared`: those that
    /// are `next`, no more than `most`. Returns what was retired, what the shard
    /// holds now, and whether anything has changed.
    pub fn give_way(
        &self,
        next: Next,
        spared: usize,
        most: usize,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> (Retired, Holds, bool) {
        let cx = self.cx(false, now, guard);
        let mut q = self.q.lock();
        let mut changed = false;
        if next == Next::Unread {
            if let Some(i) = q.oldest_unread_wide(spared) {
                q.turn_unread(i, &cx);
                changed = true;
            }
        } else {
            for i in 0..most {
                q.refit();
                let next = q.next_queue(&cx);
                let next = next.and_then(|n| q.fifo[n as usize].get(0));
                let wide = next.is_some_and(Entry::wide);
                if !wide && q.used() <= q.capacity || wide && i > 0 {
                    break;
                }
                if q.turn::<true>(spared, i < SWEEP_MAX, &cx) == Turn::None {
                    break;
                }
                changed = true;
                if wide {
                    // There is room for all now, or it is another shard's turn.
                    break;
                }
            }
        }
        q.maybe_compact();
        let holds = q.holds(spared, &cx);
        (self.take(&mut q), holds, changed)
    }

    /// Evict in turn until no more than `to` bytes are charged, `most` entries at
    /// the most. Returns what was retired, and whether there is more to do.
    pub fn shrink(
        &self,
        to: usize,
        most: usize,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> (Retired, bool) {
        let cx = self.cx(false, now, guard);
        let mut q = self.q.lock();
        let mut left = most;
        // Asked again after each: an entry charged to all shards may have left
        // another one meanwhile.
        while left > 0 && q.load() > to && q.replace(&cx) {
            left -= 1;
        }
        (self.take(&mut q), left == 0)
    }

    /// Whether the index is part way through a resize.
    #[cfg(test)]
    pub fn index_migrating(&self, guard: &Guard) -> bool {
        self.index.migrating(guard)
    }

    /// Move `buckets` buckets of an index resize along, or start one if the
    /// index is far too large by now, and go on closing the holes of the
    /// queues, if the mutex is free: for the background thread. Returns
    /// whether either is still under way.
    pub fn migrate(&self, buckets: usize, guard: &Guard) -> bool {
        let Some(mut q) = self.q.try_lock() else {
            return self.index.migrating(guard);
        };
        let busy = self.index.migrate_some(&mut q.w, buckets, guard);
        q.evict_stranded(guard);
        let shrinks = self.index.shrink(&mut q.w, guard);
        let holes = q.maybe_compact();
        drop(q);
        if shrinks {
            // The queues have shed as much, which the allocator keeps.
            heap::trim();
        }
        busy || shrinks || holes
    }

    /// Move the entry at `p`, if it is one of this shard's (`hash` read
    /// from its chunk, which may be stale or another chunk's garbage), into
    /// a chunk outside the evacuating spans. The index and its queue slot
    /// then hold the copy, and the old chunk is freed once readers are
    /// done with it. Returns what was retired: the old entry.
    ///
    /// While room is being made and the shard is over its budget, an entry
    /// nobody has read since it was last looked at is evicted instead. That is
    /// out of its turn, but one has to go in any case, and this one's going
    /// frees the span it is in, where that of the next in turn would leave a
    /// hole somewhere else. And so is any entry if there is no room for a copy
    /// ([`slab::may_move`]). One expired at clock reading `ms` is reclaimed.
    pub fn relocate(&self, hash: u64, p: usize, ms: u64, guard: &Guard) -> Retired {
        let mut q = self.q.lock();
        let Some(old) = self.index.find_ptr(&mut q.w, hash, p, guard) else {
            return Retired::default();
        };
        let queue = old.queue();
        let read = REFERENCED | if queue == RECENT { HALF } else { 0 };
        let cold = old.flags().load(Relaxed) & read == 0;
        let expired = old.expired(ms);
        if expired || !slab::may_move(old.size(), cold, q.over(0)) {
            let note = if queue == FREQUENT { FROM_FREQUENT } else { 0 };
            let note = (!expired).then_some(note);
            let e = self
                .index
                .remove_if_same(&mut q.w, hash, &old, note, guard)
                .expect("just found there");
            match expired {
                true => q.expired += 1,
                false => q.evicted += 1,
            }
            q.mark_dead(e, guard);
            q.maybe_compact();
            return self.take(&mut q);
        }
        // In the index, so built and published: everything in it is as the
        // writer left it.
        let mut new = old.relocated();
        let i = q.fifo[queue as usize]
            .find(&old)
            .expect("an entry in the index is in its queue");
        let Inserted::Replaced(prev) = self.index.insert(&mut q.w, hash, new.twin(), guard) else {
            unreachable!("the key is in the index");
        };
        new.flags().store(prev.flags().load(Relaxed), Relaxed);
        // The copy's chunk may be of another size than the old one's.
        let (was, is) = (q.weight(&prev), q.weight(&new));
        q.bytes[queue as usize] = q.bytes[queue as usize] - was + is;
        if prev.unread() {
            q.relist(&prev, &new);
        }
        q.leaves(&prev, was);
        q.joins(&new, is);
        let v = &mut q.fifo[queue as usize];
        let held = v.slot_mut(i).replace(new).expect("just found there");
        let r = Retired::one(&prev);
        retire_both(Both::new(prev, held), guard);
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::epoch;
    use std::sync::atomic::AtomicBool;

    fn h(k: &[u8]) -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut s = rapidhash::fast::SeedableState::fixed().build_hasher();
        s.write(k);
        s.finish()
    }

    fn key(i: usize) -> Vec<u8> {
        format!("key-{i:06}").into_bytes()
    }

    fn set(s: &Shard, i: usize, vlen: usize) {
        set_ttl(s, i, vlen, 0, 1);
    }

    fn set_all(s: &Shard, keys: std::ops::Range<usize>, vlen: usize) {
        keys.for_each(|i| set(s, i, vlen));
    }

    fn get(s: &Shard, k: &[u8]) -> Option<Vec<u8>> {
        let g = epoch::pin();
        s.get(h(k), k, &g).map(|e| e.value().to_vec())
    }

    fn del(s: &Shard, k: &[u8]) -> bool {
        s.getdel(h(k), k, || 1, &epoch::pin()).0.is_some()
    }

    fn entry<'g>(s: &Shard, i: usize, g: &'g Guard) -> Option<EntryRef<'g>> {
        s.get(h(&key(i)), &key(i), g)
    }

    /// A hit, as `Cache::get` records it.
    fn hit(s: &Shard, i: usize) -> bool {
        let g = epoch::pin();
        entry(s, i, &g).map(|e| e.touch()).is_some()
    }

    /// An entry's hit flags and stage bits in one value.
    fn state(e: &Entry) -> u8 {
        e.flags().load(Relaxed) | e.stage()
    }

    fn state_of(s: &Shard, i: usize) -> u8 {
        let g = epoch::pin();
        state(&entry(s, i, &g).expect("resident"))
    }

    fn queue_of(s: &Shard, i: usize) -> Option<u8> {
        let g = epoch::pin();
        entry(s, i, &g).map(|e| e.queue())
    }

    /// Live entries found by walking the queues, after checking that each
    /// is in the queue it says and that each queue's byte count matches.
    fn walk(q: &Queues) -> usize {
        let mut live = 0;
        for (i, v) in q.fifo.iter().enumerate() {
            let mut bytes = 0;
            for e in v.iter().filter(|e| e.live()) {
                assert_eq!(e.queue() as usize, i, "entry in the wrong queue");
                live += 1;
                bytes += e.cost();
            }
            assert_eq!(
                bytes, q.bytes[i],
                "per-queue accounting must match live entries"
            );
        }
        live
    }

    /// An entry in the way of emptying a span moves, and keeps its place: also
    /// one nobody has read in a shard over its budget, unless room is being
    /// made (`tests/ceiling.rs`).
    #[test]
    fn entries_in_the_way_move() {
        let s = Shard::new(1 << 20);
        (0..100).for_each(|i| set(&s, i, 100));
        (0..50).for_each(|i| assert!(hit(&s, i)));
        s.set_capacity(s.usage().0 / 2);
        let g = epoch::pin();
        for i in 0..100 {
            let (k, hash) = (key(i), h(&key(i)));
            let at = |s: &Shard| s.get(hash, &k, &g).expect("resident").as_ptr() as usize;
            let (before, was) = (at(&s), state_of(&s, i));
            let r = s.relocate(hash, before, 0, &g);
            assert_eq!((r.small, r.large), (1, 0));
            assert_ne!(at(&s), before);
            assert_eq!(state_of(&s, i), was);
        }
        assert_eq!(walk(&s.q.lock()), 100);
    }

    /// An expired entry in the way of emptying a span does not move: it is
    /// reclaimed, not evicted, and leaves no ghost.
    #[test]
    fn expired_entries_in_the_way_go() {
        let s = Shard::new(1 << 20);
        let g = epoch::pin();
        let (k, hash) = (key(1), h(&key(1)));
        set_ttl(&s, 1, 100, 50, 1);
        let at = s.get(hash, &k, &g).expect("resident").as_ptr() as usize;
        s.relocate(hash, at, 51, &g);
        assert!(s.get(hash, &k, &g).is_none());
        assert_eq!(walk(&s.q.lock()), 0);
        assert_eq!(s.index.ghosts(), [0, 0]);
        let stats = &s.stats;
        assert_eq!(
            (stats.expired.load(Relaxed), stats.evictions.load(Relaxed)),
            (1, 0)
        );
    }

    /// Writes and deletes made a run at a time in one hold of the mutex
    /// leave the shard exactly as the same calls one by one do: the same
    /// entries resident, in the same queues and states, the same evicted.
    #[test]
    fn runs_of_writes_and_deletes_match_single_ones() {
        let (a, b) = (Shard::new(200 << 10), Shard::new(200 << 10));
        let g = epoch::pin();
        let mut rng = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let value = [7u8; 300];
        let (mut ms, mut taken) = (1, 0);
        for round in 0..600 {
            let run: Vec<(usize, usize, u64)> = (0..20)
                .map(|_| {
                    let r = next();
                    let deadline = if r % 7 == 0 { ms + 5_000 } else { 0 };
                    (
                        (r % 3_000) as usize,
                        50 + (r >> 20) as usize % 250,
                        deadline,
                    )
                })
                .collect();
            let entries = |s: &[(usize, usize, u64)]| -> Vec<Entry> {
                s.iter()
                    .map(|&(i, n, d)| Entry::new(&key(i), &value[..n], h(&key(i)), d))
                    .collect()
            };
            let ttl = run.iter().any(|r| r.2 != 0);
            a.store_many(entries(&run), ttl, || ms, &g);
            for e in entries(&run) {
                b.store(e, || ms, &g);
            }
            for _ in 0..10 {
                let i = (next() % 3_000) as usize;
                assert_eq!(hit(&a, i), hit(&b, i));
            }
            if round % 5 == 0 {
                let keys: Vec<Vec<u8>> = (0..12).map(|_| key((next() % 3_000) as usize)).collect();
                let mut found = Vec::new();
                a.del_many(
                    keys.iter().map(|k| (h(k), &k[..])),
                    || ms,
                    &g,
                    |f| found.push(f),
                );
                let want: Vec<bool> = keys
                    .iter()
                    .map(|k| b.getdel(h(k), k, || ms, &g).0.is_some())
                    .collect();
                assert_eq!(found, want);
            }
            if round % 5 == 2 {
                let keys: Vec<Vec<u8>> = (0..12).map(|_| key((next() % 3_000) as usize)).collect();
                let mut found = Vec::new();
                a.getdel_while(
                    keys.iter().map(|k| (h(k), &k[..])),
                    || ms,
                    &g,
                    &mut |_| Verdict::Take,
                    |t| {
                        found.push(match t {
                            Taken::Value(e) => Some(e.value().to_vec()),
                            _ => None,
                        })
                    },
                );
                let want: Vec<Option<Vec<u8>>> = keys
                    .iter()
                    .map(|k| b.getdel(h(k), k, || ms, &g).0.map(|e| e.value().to_vec()))
                    .collect();
                assert_eq!(found, want);
                taken += found.iter().flatten().count();
            }
            ms += 100;
        }
        assert!(a.stats.evictions.load(Relaxed) > 1_000);
        assert!(a.stats.expired.load(Relaxed) > 0);
        assert!(taken > 0, "some GETDELs found their key");
        assert_eq!(
            a.stats.evictions.load(Relaxed),
            b.stats.evictions.load(Relaxed)
        );
        assert_eq!(a.stats.expired.load(Relaxed), b.stats.expired.load(Relaxed));
        assert_eq!(walk(&a.q.lock()), walk(&b.q.lock()));
        assert_eq!(a.used_bytes(), b.used_bytes());
        for i in 0..3_000 {
            assert_eq!(queue_of(&a, i), queue_of(&b, i), "key {i}");
            if queue_of(&a, i).is_some() {
                assert_eq!(state_of(&a, i), state_of(&b, i), "key {i}");
            }
        }
    }

    /// An overwrite leaves its queue slot for the next hold of the mutex to
    /// write: whatever that hold is for, it finds the slot written, and a
    /// shard dropped with one unwritten frees each entry once.
    #[test]
    fn an_overwrite_settles_its_slot_in_the_next_hold() {
        let s = Shard::new(1 << 20);
        set_all(&s, 0..100, 50);
        let unwritten = |s: &Shard| s.q.0.lock().pending.is_some();
        for (n, i) in [0, 1, 50, 99].into_iter().enumerate() {
            set(&s, i, 40 + n);
            assert!(unwritten(&s), "left to the next hold");
            assert_eq!(walk(&s.q.lock()), 100);
            assert!(!unwritten(&s));
            // The next hold removes, replaces or walks to that very entry.
            set(&s, i, 60);
            match n {
                0 => assert!(del(&s, &key(i))),
                1 => {
                    let g = epoch::pin();
                    assert!(s.expire(h(&key(i)), &key(i), 5, || 1, &g));
                    assert_eq!(s.crawl(1000, 1000, &g).expired, 1);
                }
                2 => set(&s, i, 70),
                _ => s.set_capacity(s.used_bytes() / 2),
            }
            set(&s, i, 50);
            assert_eq!(walk(&s.q.lock()), s.len());
        }
        set(&s, 7, 1);
        assert!(unwritten(&s) || s.len() < 100);
        let kept = s
            .get(h(&key(99)), &key(99), &epoch::pin())
            .map(|e| (*e).clone());
        set(&s, 99, 9);
        assert!(unwritten(&s));
        drop(s);
        assert_eq!(kept.expect("resident").value().len(), 50);
    }

    #[test]
    fn entry_layout_and_copies() {
        for len in [
            0,
            1,
            31,
            64,
            1000,
            NT_MIN,
            NT_MIN + 33,
            3 * NT_MIN + 7,
            slab::MAX_SLAB + 100, // beyond the slab: pages of its own
        ] {
            let v: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            let e = Entry::new(b"k", &v, 7, 0);
            assert_eq!(e.value(), &v[..]);
            assert_eq!(e.key(), b"k");
            let c = e.clone();
            assert!(Entry::ptr_eq(&e, &c));
            drop(e);
            assert_eq!(c.value(), &v[..]);
        }
    }

    /// The index's and the queue's handles, made and given up without a
    /// locked instruction where they are the only ones, count like any.
    #[test]
    fn two_handles_given_up_at_once_leave_the_others() {
        let rc = |e: &Entry| e.header().rc.load(Relaxed);
        let mut e = Entry::new(b"k", b"v", 7, 0);
        let other = e.twin();
        assert!(Entry::ptr_eq(&e, &other));
        assert_eq!(rc(&e), 2);
        let reader = e.clone();
        drop(Both::new(e, other));
        assert_eq!((rc(&reader), &*reader.value()), (1, &b"v"[..]));

        // With a handle elsewhere already.
        let mut e = reader.clone();
        let other = e.twin();
        assert_eq!(rc(&reader), 3);
        let read = std::thread::spawn(move || {
            let v = reader.value().to_vec();
            drop(reader);
            v
        });
        drop(Both::new(e, other));
        assert_eq!(read.join().unwrap(), b"v");
    }

    #[test]
    fn get_set_del() {
        let s = Shard::new(1 << 20);
        assert!(get(&s, b"a").is_none());
        s.set(b"a", b"1", h(b"a"), 0, || 1, &epoch::pin());
        assert_eq!(get(&s, b"a").as_deref(), Some(&b"1"[..]));
        s.set(b"a", b"2", h(b"a"), 0, || 1, &epoch::pin());
        assert_eq!(get(&s, b"a").as_deref(), Some(&b"2"[..]));
        assert!(del(&s, b"a"));
        assert!(!del(&s, b"a"));
        assert!(get(&s, b"a").is_none());
        assert_eq!(s.used_bytes(), 0);
    }

    #[test]
    fn getdel_takes_the_value_out() {
        let s = Shard::new(1 << 20);
        let g = epoch::pin();
        assert!(s.getdel(h(b"a"), b"a", || 1, &g).0.is_none());
        s.set(b"a", b"1", h(b"a"), 0, || 1, &g);
        let (e, _) = s.getdel(h(b"a"), b"a", || 1, &g);
        assert!(get(&s, b"a").is_none(), "gone from the index");
        assert_eq!(s.used_bytes(), 0, "and from the budget");
        assert_eq!(e.unwrap().value(), b"1", "the pin keeps the value");
        assert!(s.getdel(h(b"a"), b"a", || 1, &g).0.is_none());
        // An expired entry is removed, not handed back.
        set_ttl(&s, 0, 10, 10, 1);
        assert!(s.getdel(h(&key(0)), &key(0), || 10, &g).0.is_none());
        assert_eq!(s.len(), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
    }

    #[test]
    fn respects_capacity() {
        let cap = 100 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..1000, 100);
        assert!(s.used_bytes() <= cap);
        assert!(s.len() <= 100 && s.len() >= 90);
        assert!(get(&s, &key(999)).is_some());
        assert!(get(&s, &key(0)).is_none());
    }

    /// Keys hit throughout a long run of one-off writes stay resident: they
    /// are referenced when they reach RECENT's tail, move to FREQUENT, and
    /// keep being moved on there.
    #[test]
    fn keys_read_through_a_scan_stay() {
        let cap = 100 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..10, 100);
        for i in 10..5000 {
            set(&s, i, 100);
            if i % 20 == 0 {
                for k in 0..10 {
                    hit(&s, k);
                }
            }
        }
        let survivors = (0..10).filter(|&i| get(&s, &key(i)).is_some()).count();
        assert_eq!(survivors, 10, "hot keys should survive a scan");
        assert!((0..10).all(|i| queue_of(&s, i) == Some(FREQUENT)));
    }

    /// The first hit sets `HALF` and the second `REFERENCED`; while the
    /// entry is young every hit is the first.
    #[test]
    fn hits_count_to_two() {
        let s = Shard::new(1 << 20);
        set(&s, 0, 10);
        let g = epoch::pin();
        let e = entry(&s, 0, &g).unwrap();
        assert_eq!(state(&e), YOUNG);
        e.touch();
        assert_eq!(state(&e), YOUNG | HALF);
        e.touch();
        assert_eq!(state(&e), YOUNG | HALF);
        assert!(e.grow_up());
        assert!(!e.grow_up());
        assert_eq!(state(&e), HALF);
        e.touch();
        assert_eq!(state(&e), HALF | REFERENCED);
        e.touch();
        assert_eq!(state(&e), HALF | REFERENCED);
        // Never hit while young: still two.
        e.flags().store(0, Relaxed);
        e.set_stage(ADMITTED_ONCE);
        e.touch();
        assert_eq!(state(&e), ADMITTED_ONCE | HALF);
        e.touch();
        assert_eq!(state(&e), ADMITTED_ONCE | HALF | REFERENCED);
    }

    /// A reader stores the hit flags it computed from an earlier load. If
    /// the writer ended the entry's youth in between, that store must not
    /// bring it back: the entry would never count a second hit again.
    #[test]
    fn a_late_hit_cannot_make_an_entry_young_again() {
        let s = Shard::new(1 << 20);
        set(&s, 0, 10);
        let g = epoch::pin();
        let e = entry(&s, 0, &g).unwrap();
        // The reader's half of a hit: load, then (later) store.
        let loaded = e.flags().load(Relaxed);
        assert!(e.grow_up());
        e.flags().store(loaded | HALF, Relaxed);
        assert_eq!(state(&e), HALF);
        e.touch();
        assert_eq!(state(&e), HALF | REFERENCED);
    }

    /// Youth ends `YOUTH` writes after the entry's own; from then on a
    /// second hit counts. An overwritten entry keeps its place, so its
    /// youth ends when it would have.
    #[test]
    fn youth_ends_after_youth_writes() {
        let s = Shard::new(1 << 20);
        let flags = |i: usize| state_of(&s, i);
        // RECENT long enough for the full `YOUTH`.
        for i in 0..4 * YOUTH {
            set(&s, 5000 + i, 10);
        }
        set_all(&s, 0..3, 10);
        hit(&s, 1);
        set_all(&s, 3..YOUTH, 10);
        assert_eq!([flags(0), flags(1)], [YOUNG, YOUNG | HALF]);
        set(&s, YOUTH, 10);
        assert_eq!([flags(0), flags(1), flags(2)], [0, YOUNG | HALF, YOUNG]);
        set(&s, YOUTH + 1, 10);
        assert_eq!([flags(0), flags(1), flags(2)], [0, HALF, YOUNG]);
        hit(&s, 0);
        hit(&s, 1);
        assert_eq!([flags(0), flags(1)], [HALF, HALF | REFERENCED]);
        // Key 2 is next in line, overwritten or not.
        set(&s, 2, 10);
        assert_eq!([flags(2), flags(3)], [YOUNG | HALF, YOUNG]);
        set(&s, 1000, 10);
        assert_eq!([flags(2), flags(3)], [HALF, YOUNG]);
    }

    #[test]
    fn youth_is_a_quarter_of_a_short_queue() {
        let s = Shard::new(1 << 20);
        for i in 0..3 {
            set(&s, i, 10);
            assert_eq!(state_of(&s, i), YOUNG);
            assert!((0..i).all(|k| state_of(&s, k) == 0), "after {i}");
        }
        set_all(&s, 3..40, 10);
        assert!((0..=30).all(|i| state_of(&s, i) == 0));
        assert!((31..40).all(|i| state_of(&s, i) == YOUNG));
    }

    /// Two hits on an entry count as two as soon as another has been
    /// written, however few the shard holds.
    #[test]
    fn two_hits_count_in_a_shard_of_three() {
        let s = Shard::new(3 * cost_of(10, 100));
        let mut kept = 0;
        for i in 0..200 {
            set(&s, i, 100);
            if i >= 2 {
                hit(&s, i - 1);
                hit(&s, i - 1);
                kept += (queue_of(&s, i - 2) == Some(FREQUENT)) as usize;
            }
        }
        assert!(kept > 150, "{kept} of 198 reached FREQUENT");
    }

    /// When a short RECENT shrinks, its quarter mark jumps back over
    /// entries that were young; they grow up with the next write instead
    /// of staying young to the tail.
    #[test]
    fn youth_follows_a_queue_that_shrinks() {
        let small = cost_of(10, 100);
        let s = Shard::new(40 * small);
        set_all(&s, 0..40, 100);
        assert!((31..40).all(|i| state_of(&s, i) == YOUNG));
        // One large value takes the room of half the queue.
        set(&s, 900, 20 * small);
        let left: Vec<usize> = (0..40).filter(|&i| queue_of(&s, i).is_some()).collect();
        assert!(left.len() < 25 && left.len() > 8, "{} left", left.len());
        // A quarter of them are young, counting the entry just written.
        assert_eq!(state_of(&s, 900), YOUNG);
        let young = left.len() / 4 - 1;
        let (old, new) = left.split_at(left.len() - young);
        assert!(old.iter().all(|&i| state_of(&s, i) == 0), "{left:?}");
        assert!(new.iter().all(|&i| state_of(&s, i) == YOUNG), "{left:?}");
    }

    /// An overwrite puts the new entry in the old one's slot, so the queue
    /// keeps no handle on the old entry and grows by nothing; a delete
    /// leaves a hole. A partition where dead entries waited in their slots
    /// for a sweep held a quarter more memory than its budget.
    #[test]
    fn overwrites_and_deletes_leave_no_dead_entries() {
        let n = 1000;
        let s = Shard::new(n * cost_of(10, 100));
        set_all(&s, 0..n, 100);
        let order = |s: &Shard| -> Vec<Vec<u8>> {
            let q = s.q.lock();
            let recent = &q.fifo[RECENT as usize];
            recent.iter().map(|e| e.key().to_vec()).collect()
        };
        let before = order(&s);
        for round in 0..20 {
            for i in 0..n {
                set(&s, i, 100 - round);
            }
        }
        assert_eq!(order(&s), before);
        for i in (0..n).step_by(3) {
            assert!(del(&s, &key(i)));
        }
        let q = s.q.lock();
        let slots: usize = q.fifo.iter().map(Fifo::len).sum();
        let holes: usize = q.fifo.iter().map(|v| v.holes).sum();
        assert_eq!((slots, holes), (n, n.div_ceil(3)));
        assert_eq!(slots - holes, s.len());
        assert!(q.fifo.iter().flat_map(Fifo::iter).all(Entry::live));
    }

    /// Slots popped off the front while an overwrite makes room for a
    /// larger value can take the old entry's slot with them; the new entry
    /// then joins the back.
    #[test]
    fn an_overwrite_whose_slot_was_popped_joins_the_back() {
        let small = cost_of(10, 100);
        let s = Shard::new(10 * small);
        set_all(&s, 0..10, 100);
        set(&s, 0, 5 * 100);
        assert_eq!(get(&s, &key(0)).map(|v| v.len()), Some(500));
        assert!(s.used_bytes() <= 10 * small);
        let q = s.q.lock();
        let recent = &q.fifo[RECENT as usize];
        assert_eq!(recent.iter().last().unwrap().key(), key(0));
        assert_eq!(recent.holes, 0);
    }

    /// Compaction closes the holes deletes left, which can only bring
    /// a young entry nearer the back of its queue: its youth gets longer,
    /// never skipped.
    #[test]
    fn compaction_keeps_the_young_young() {
        let cost = cost_of(10, 100);
        let s = Shard::new(800 * cost);
        let flags = |i: usize| state_of(&s, i);
        set_all(&s, 0..600, 100);
        // The second oldest of the young entries.
        let k = 600 - YOUTH + 1;
        assert_eq!([flags(k - 2), flags(k - 1)], [0, YOUNG]);
        // Delete more than half of the queue, which compacts: old entries
        // ahead of key `k` and young ones behind it.
        for i in (560..600).chain(100..400) {
            assert!(del(&s, &key(i)));
        }
        set(&s, 9000, 100);
        assert_eq!(s.len(), 261);
        assert_eq!(flags(k), YOUNG);
        let (len, at) = {
            let q = s.q.lock();
            let recent = &q.fifo[RECENT as usize];
            let is_k = |i: &usize| recent.get(*i).is_some_and(|e| e.key() == key(k));
            let at = (0..recent.len()).find(is_k).unwrap();
            (recent.len(), at)
        };
        assert!(len < 601 - 200, "compacted: {len} slots");
        // It was `YOUTH - 1` entries from the back and is nearer now.
        let left = at + YOUTH - len;
        assert!(left > 1, "{left}");
        for i in 0..left {
            set(&s, 1000 + i, 100);
            assert_eq!(flags(k), YOUNG, "after {i} more writes");
        }
        set(&s, 2000, 100);
        assert_eq!([flags(k), flags(k + 1)], [0, YOUNG]);
    }

    /// Until there is evidence for them, entries hit once are evicted like
    /// those never hit, and noted; entries hit twice move to FREQUENT. Any
    /// number of hits right after the write is one hit.
    #[test]
    fn one_hit_entries_wait_for_evidence() {
        let n = 4 * YOUTH;
        let cap = n * cost_of(10, 100);
        let s = Shard::new(cap);
        for i in 0..n {
            set(&s, i, 100);
            if i % 2 == 0 {
                hit(&s, i);
                hit(&s, i);
            }
        }
        // All but the newest are grown up by now. Key 0 gets its second
        // hit, key 1 both of its, key 3 one.
        hit(&s, 0);
        hit(&s, 1);
        hit(&s, 1);
        hit(&s, 3);
        assert_eq!(
            [0, 1, 2, 3, 5].map(|i| state_of(&s, i)),
            [HALF | REFERENCED, HALF | REFERENCED, HALF, HALF, 0]
        );
        set_all(&s, n..2 * n, 100);
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(queue_of(&s, 1), Some(FREQUENT));
        // One hit short again, as every entry that starts a pass there.
        assert_eq!([state_of(&s, 0), state_of(&s, 1)], [HALF, HALF]);
        assert!((2..n).all(|i| queue_of(&s, i).is_none()));
        let q = s.q.lock();
        assert_eq!(q.fifo[FREQUENT as usize].len(), 2);
        // The even keys but key 0, and key 3.
        assert_eq!((q.once_seen, q.once_wanted), (n as u32 / 2, 0));
        assert!(!q.admit_once);
    }

    /// The decision follows the tallies: one-hit entries are admitted
    /// while at least one in `ONCE_ODDS` was wanted again, and old evidence
    /// fades.
    #[test]
    fn judge_follows_the_odds() {
        let s = Shard::new(1 << 20);
        let mut q = s.q.lock();
        let enough = JUDGE_AT.div_ceil(ONCE_ODDS);
        q.judge(0, enough - 1);
        q.judge(JUDGE_AT - 1, 0);
        assert!(!q.admit_once && q.once_seen == JUDGE_AT - 1, "undecided");
        q.judge(1, 0);
        assert!(!q.admit_once, "one short of the odds");
        assert_eq!(q.once_seen, JUDGE_AT / 2);
        assert_eq!(q.once_wanted, (enough - 1) / 2);
        let missing = enough - q.once_wanted;
        q.judge(JUDGE_AT / 2, missing);
        assert!(q.admit_once);
        // Nothing wanted from here on: the old points halve away.
        for _ in 0..3 {
            q.judge(JUDGE_AT / 2, 0);
        }
        assert!(!q.admit_once);
    }

    /// A key written, then read once a while later.
    fn write_then_read(s: &Shard, written: &mut Vec<usize>, k: usize) {
        set(s, k, 100);
        written.push(k);
        if written.len() > 100 {
            hit(s, written[written.len() - 101]);
        }
    }

    /// While keys read once come back after their eviction, one hit earns
    /// a place in FREQUENT.
    #[test]
    fn one_hit_admission_is_earned() {
        let s = Shard::new(2000 * cost_of(10, 100));
        let mut written = Vec::new();
        for k in 0..3000 {
            write_then_read(&s, &mut written, k);
        }
        assert!(!s.q.lock().admit_once, "no key has come back yet");
        assert!(s.q.lock().once_seen > 0);
        // Entries read once come to move to FREQUENT, flagged.
        let mut moved = 0;
        for k in 0..1000 {
            assert!(queue_of(&s, k).is_none());
            write_then_read(&s, &mut written, k);
            if k % 50 == 0 {
                moved += (1000..3000)
                    .filter(|&k| queue_of(&s, k) == Some(FREQUENT))
                    .filter(|&k| state_of(&s, k) & ADMITTED_ONCE != 0)
                    .count();
            }
        }
        assert!(s.q.lock().admit_once);
        assert!(moved > 0);
    }

    /// When the entries moved to FREQUENT on one hit are not read there,
    /// that stops.
    #[test]
    fn one_hit_admission_is_lost() {
        let s = Shard::new(2000 * cost_of(10, 100));
        s.q.lock().admit_once = true;
        let mut written = Vec::new();
        for k in 0..2200 {
            write_then_read(&s, &mut written, k);
        }
        let moved =
            |from: usize| (from..from + 1500).filter(|&k| queue_of(&s, k) == Some(FREQUENT));
        assert!(moved(0).count() > 0);
        assert!(moved(0).all(|k| state_of(&s, k) == HALF | ADMITTED_ONCE));
        for k in 2200..40_000 {
            write_then_read(&s, &mut written, k);
        }
        assert!(!s.q.lock().admit_once);
        assert_eq!(moved(38_000).count(), 0);
    }

    /// A shard of 100 entries, all new and in RECENT, then ten more
    /// writes after key 0 was hit twice.
    fn ten_past_full() -> Shard {
        let s = Shard::new(100 * cost_of(10, 100));
        set_all(&s, 0..100, 100);
        assert!((0..100).all(|i| queue_of(&s, i) == Some(RECENT)));
        hit(&s, 0);
        hit(&s, 0);
        set_all(&s, 100..110, 100);
        s
    }

    /// Entries never hit leave from RECENT's tail in the order they came;
    /// one hit twice moves to FREQUENT instead.
    #[test]
    fn tails_hit_twice_move_to_frequent() {
        let s = ten_past_full();
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(state_of(&s, 0), HALF);
        assert!((1..11).all(|i| get(&s, &key(i)).is_none()));
        assert!((11..110).all(|i| get(&s, &key(i)).is_some()));
    }

    /// A key that comes back after the shard has turned over is a new key,
    /// whether or not the index still holds its ghost.
    #[test]
    fn an_old_ghost_counts_for_nothing() {
        let cap = 100 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..300, 100);
        // 200 evictions, and the index still holds most of their ghosts:
        // more than the shard has entries.
        assert!(s.index.ghosts()[0] > 150);
        let target = s.q.lock().target;
        // The first twenty to go come back as new keys.
        for i in 0..20 {
            set(&s, i, 100);
            assert_eq!(queue_of(&s, i), Some(RECENT));
        }
        assert_eq!(s.q.lock().target, target);
        // The last twenty, fewer than `ghost_life` evictions ago, as keys
        // the shard gave up too early (but for a ghost or two that an
        // insert into the same bucket has taken the slot of).
        assert!(ghost_life(s.index.len()) > 60);
        let mut back = 0;
        for i in 180..200 {
            set(&s, i, 100);
            back += (queue_of(&s, i) == Some(FREQUENT)) as usize;
        }
        assert!(back >= 15, "{back}");
        assert!(s.q.lock().target > target);
    }

    /// Deleted and expired entries leave no ghost: they were not evicted.
    /// That holds for an expired entry whoever reclaims it: the crawler, a
    /// reader, or a write that finds it at a queue's tail.
    #[test]
    fn only_evictions_leave_ghosts() {
        let s = Shard::new(1 << 20);
        set(&s, 0, 100);
        set_ttl(&s, 1, 100, 10, 1);
        set_ttl(&s, 2, 100, 10, 1);
        assert!(del(&s, &key(0)));
        assert_eq!(s.crawl(1, 20, &epoch::pin()).expired, 0, "key 0, dead");
        assert_eq!(s.crawl(1, 20, &epoch::pin()).expired, 1);
        let g = epoch::pin();
        let e = entry(&s, 2, &g).unwrap();
        assert_eq!(s.reclaim(&e, 20, &g).small, 1);
        assert_eq!(s.index.ghosts(), [0, 0]);
        for i in 0..3 {
            set(&s, i, 100);
            assert_eq!(queue_of(&s, i), Some(RECENT));
        }

        let s = Shard::new(10 * cost_of(10, 100));
        set_ttl(&s, 0, 100, 10, 1);
        set_all(&s, 1..10, 100);
        set_ttl(&s, 10, 100, 0, 20);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
        assert_eq!(s.stats.evictions.load(Relaxed), 0);
        assert_eq!(s.index.ghosts(), [0, 0]);
    }

    /// Reclaiming an expired tail is not always room enough: the write
    /// goes on to evict until its entry fits.
    #[test]
    fn a_write_makes_room_beyond_the_expired_tails() {
        let cost = cost_of(10, 100);
        let s = Shard::new(10 * cost);
        set_ttl(&s, 0, 100, 10, 1);
        set_all(&s, 1..10, 100);
        set_ttl(&s, 99, 3 * cost, 0, 20);
        assert!(s.used_bytes() <= 10 * cost, "{}", s.used_bytes());
        assert_eq!(s.stats.expired.load(Relaxed), 1);
        assert!(s.stats.evictions.load(Relaxed) >= 2);
        assert!(get(&s, &key(99)).is_some());
    }

    /// A key written again while the index still holds its ghost enters
    /// FREQUENT, one hit short like an entry moved there, and moves
    /// RECENT's target: up if RECENT gave it up too early, down if FREQUENT
    /// did.
    #[test]
    fn ghost_hits_move_the_target() {
        let (n, cost) = (1000, cost_of(10, 100));
        let cap = n * cost;
        let s = Shard::new(cap);
        let target = || s.q.lock().target;
        assert_eq!(target(), cap * START_PCT / 100);
        // Fill, evict 20 unread keys from RECENT, and bring them back.
        set_all(&s, 0..n + 20, 100);
        assert_eq!(s.index.ghosts(), [20, 0]);
        let before = target();
        set_all(&s, 0..20, 100);
        assert_eq!(target(), before + 20 * ADAPT * cost);
        assert!((0..20).all(|i| queue_of(&s, i) == Some(FREQUENT)));
        assert!((0..20).all(|i| state_of(&s, i) == HALF));
        // They sit unread in FREQUENT. With the target above what RECENT
        // holds, FREQUENT's tails go next; bring those back too.
        s.q.lock().target = cap;
        set_all(&s, 2 * n..2 * n + 20, 100);
        assert!((0..20).all(|i| get(&s, &key(i)).is_none()));
        set_all(&s, 0..20, 100);
        assert!(target() <= cap - 20 * ADAPT * cost, "{}", target());
        assert!(s.used_bytes() <= cap);
    }

    #[test]
    fn an_overwrite_keeps_its_queue_and_counts_as_a_hit() {
        let s = ten_past_full();
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(state_of(&s, 0), HALF);
        set(&s, 0, 100);
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(state_of(&s, 0), HALF | REFERENCED);
        set(&s, 50, 100);
        assert_eq!(queue_of(&s, 50), Some(RECENT));
        assert_eq!(state_of(&s, 50), HALF);
        set(&s, 109, 100);
        assert_eq!(state_of(&s, 109), YOUNG | HALF);
    }

    /// With every entry hit twice, a write moves on at most `SWEEP_MAX`
    /// tails before it evicts one anyway.
    #[test]
    fn a_sweep_is_bounded() {
        let n = 4 * SWEEP_MAX;
        let cap = n * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..n, 100);
        // The newest `YOUTH` are young, and stay one hit short.
        for i in 0..n {
            hit(&s, i);
            hit(&s, i);
        }
        set(&s, n, 100);
        assert_eq!(s.len(), n);
        assert_eq!(s.stats.evictions.load(Relaxed), 1);
        let still = (0..n)
            .filter(|&i| queue_of(&s, i).is_some() && state_of(&s, i) & REFERENCED != 0)
            .count();
        assert_eq!(still, n - YOUTH - SWEEP_MAX - 1);
    }

    /// A one-hit entry evicted because the sweep reached its bound while
    /// one-hit entries were being moved on is tallied like any other: its
    /// key coming back could otherwise count as wanted without the entry
    /// having counted as seen.
    #[test]
    fn a_one_hit_entry_evicted_at_the_sweep_bound_is_tallied() {
        let n = SWEEP_MAX + 2 * YOUTH;
        let s = Shard::new(n * cost_of(10, 100));
        set_all(&s, 0..n, 100);
        for i in 0..=SWEEP_MAX {
            hit(&s, i);
        }
        {
            let mut q = s.q.lock();
            // Evict from RECENT whatever it holds, and move one-hit tails on.
            q.target = 0;
            q.admit_once = true;
            assert_eq!((q.once_seen, q.once_wanted), (0, 0));
        }
        set(&s, n, 100);
        assert!(get(&s, &key(SWEEP_MAX)).is_none(), "evicted, with its hit");
        let q = s.q.lock();
        assert_eq!(q.fifo[FREQUENT as usize].len(), SWEEP_MAX);
        assert_eq!((q.once_seen, q.once_wanted), (1, 0));
    }

    /// A working set that slides through the key space, in a shard twice
    /// its size: nothing in the window is evicted, so every key misses once
    /// and never again. (A fixed small RECENT fails this: new keys are read
    /// again only after it has given them up.)
    #[test]
    fn a_sliding_working_set_that_fits_is_never_evicted() {
        let (window, cost) = (500, cost_of(10, 100));
        let s = Shard::new(2 * window * cost);
        let mut seed = 7u64;
        let mut misses = 0;
        let requests = 200_000;
        for i in 0..requests {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            // Skewed towards the keys about to leave the window.
            let rank = (seed % window as u64).min((seed >> 32) % window as u64) as usize;
            let k = i / 8 + rank;
            if !hit(&s, k) {
                misses += 1;
                set(&s, k, 100);
            }
        }
        let distinct = requests / 8 + window;
        assert!(misses <= distinct, "{misses} misses for {distinct} keys");
    }

    /// A look-aside read as `Cache` does it: a miss writes the key.
    fn access(s: &Shard, k: usize) -> bool {
        let found = hit(s, k);
        if !found {
            set(s, k, 100);
        }
        found
    }

    /// A shard of `n` entries as a long skewed phase leaves it: FREQUENT
    /// full of keys (`10_000..`) that are no longer read, and next to no
    /// RECENT.
    fn after_a_skewed_phase(n: usize) -> Shard {
        let s = Shard::new(n * cost_of(10, 100));
        for i in 0..n {
            set(&s, 10_000 + i, 100);
        }
        // Past their youth for all but the last few, then hit twice.
        for i in 0..n {
            hit(&s, 10_000 + i);
            hit(&s, 10_000 + i);
        }
        s.q.lock().target = 0;
        for i in 0..n {
            set(&s, 20_000 + i, 100);
        }
        assert!(s.q.lock().fifo[FREQUENT as usize].len() > n * 9 / 10);
        s
    }

    /// The case ghosts cannot settle: a new working set, read in a cycle
    /// longer than a ghost counts for, in a shard whose RECENT is a sliver.
    /// Every key would be evicted before its turn came round again, for
    /// ever. Witnesses coming back from the same distance give RECENT the
    /// room: for the cycle, and not for the whole shard.
    #[test]
    fn a_cycle_that_fits_is_kept_once_it_shows() {
        let n = 2000;
        let s = after_a_skewed_phase(n);
        let cycle = n * 9 / 10;
        assert!(cycle as u64 > ghost_life(n));
        let hits: Vec<usize> = (0..5)
            .map(|_| (0..cycle).filter(|&k| access(&s, k)).count())
            .collect();
        assert_eq!(hits[0], 0, "{hits:?}");
        assert!(hits[1] < cycle / 2, "not on the first return: {hits:?}");
        assert_eq!(hits[3..], [cycle, cycle], "{hits:?}");
        assert!((0..cycle).all(|k| queue_of(&s, k).is_some()));
        let room = s.q.lock().target / cost_of(10, 100);
        assert!((cycle..=cycle + cycle / 32 + 2).contains(&room), "{room}");
    }

    /// Witnesses are taken [`WITNESS_GAP`] evictions apart until every slot
    /// holds one, and after that one is replaced when it has been gone for
    /// as many evictions as the shard has entries (one more here, counting
    /// the entry being written).
    #[test]
    fn witnesses_are_taken_apart_and_kept_for_one_turn_of_the_shard() {
        let n = 1000;
        let s = Shard::new(n * cost_of(10, 100));
        let mut next = 0;
        let mut after = |evictions: u64| {
            while s.q.lock().recent_evictions < evictions {
                set(&s, next, 100);
                next += 1;
            }
            let mut at = s.q.lock().witness.map(|w| w.1);
            at.sort();
            at
        };
        let (gap, turn) = (WITNESS_GAP, n as u64 + 1);
        assert_eq!(after(3 * gap), [0, gap, 2 * gap, 3 * gap]);
        assert_eq!(after(4 * gap), [gap, 2 * gap, 3 * gap, 4 * gap]);
        assert_eq!(after(gap + turn - 1), [gap, 2 * gap, 3 * gap, 4 * gap]);
        assert_eq!(after(gap + turn), [2 * gap, 3 * gap, 4 * gap, gap + turn]);
        assert_eq!(after(2 * gap + turn - 1)[3], gap + turn);
        assert_eq!(after(2 * gap + turn)[2..], [gap + turn, 2 * gap + turn]);
    }

    /// One key coming back says no more than a ghost hit does: it takes
    /// [`CYCLE_RETURNS`] in a row from the same distance, give or take a
    /// thirty-second, and one from another distance starts the count
    /// again. A witness gone for longer than the shard could hold says
    /// nothing either way.
    #[test]
    fn a_cycle_takes_witnesses_in_a_row_from_one_distance() {
        let (n, cost) = (1000, cost_of(10, 100));
        let s = Shard::new(n * cost);
        let mut q = s.q.lock();
        q.target = 0;
        let mut back = |age: u64| {
            q.recent_evictions += 5000;
            q.witness[1] = (7, q.recent_evictions - age);
            q.witness_return(1, cost, n);
            assert_eq!(q.witness[1], (0, 0));
            q.target / cost
        };
        assert_eq!([back(900), back(900)], [0, 0]);
        assert_eq!(back(900), 900 + 900 / 32 + 1);
        assert_eq!([back(600), back(1001), back(600)], [929, 929, 929]);
        assert_eq!([back(400), back(410), back(399)], [929, 929, 929]);
        assert_eq!([back(960), back(940)], [929, 929]);
        assert_eq!(back(969), 969 + 969 / 32 + 1);
        assert_eq!(back(999), 1000, "no more than the shard");
        // A slot that holds no witness has nothing to say.
        q.witness_return(0, cost, n);
        assert_eq!(q.cycle_age, 999);
    }

    /// Keys that never come back are a scan, however long: FREQUENT keeps
    /// what it has.
    #[test]
    fn a_scan_is_not_a_cycle() {
        let n = 2000;
        let s = after_a_skewed_phase(n);
        for k in 0..5 * n {
            assert!(!access(&s, k));
        }
        assert_eq!(s.q.lock().target, 0);
        let kept = (0..n).filter(|&i| queue_of(&s, 10_000 + i) == Some(FREQUENT));
        assert!(kept.count() > n * 9 / 10);
    }

    /// A cycle is kept whatever else the shard is doing, as long as both
    /// fit: beside old keys that are still being read, which stay where
    /// they are, and when some of its own keys are read back after their
    /// write, as a request does that checks what it stored.
    #[test]
    fn a_cycle_is_kept_in_a_busy_shard() {
        let n = 2000;
        let cycle = n * 9 / 10;
        let s = after_a_skewed_phase(n);
        let mut hits = 0;
        for round in 0..5 {
            hits = 0;
            for k in 0..cycle {
                hits += access(&s, k) as usize;
                assert!(access(&s, 10_000 + k % 100), "round {round}");
            }
        }
        assert_eq!(hits, cycle);
        assert!((0..100).all(|i| queue_of(&s, 10_000 + i) == Some(FREQUENT)));

        let s = after_a_skewed_phase(n);
        assert!(!s.q.lock().admit_once);
        for _ in 0..5 {
            hits = 0;
            for k in 0..cycle {
                let found = access(&s, k);
                hits += found as usize;
                if !found && k % 4 == 0 {
                    assert!(hit(&s, k));
                }
            }
        }
        assert_eq!(hits, cycle);
    }

    /// A cycle longer than the shard holds cannot be kept, so RECENT is
    /// not grown for it: neither when its keys are gone for longer than a
    /// witness is remembered, nor when RECENT is large enough that they
    /// come back sooner than that.
    #[test]
    fn a_cycle_that_cannot_fit_is_left_alone() {
        let n = 2000;
        let s = after_a_skewed_phase(n);
        for _ in 0..5 {
            for k in 0..n * 13 / 10 {
                assert!(!access(&s, k));
            }
        }
        assert_eq!(s.q.lock().target, 0);

        let s = after_a_skewed_phase(n);
        let half = n / 2 * cost_of(10, 100);
        s.q.lock().target = half;
        // Each key is gone for 1700 evictions: more than a ghost counts
        // for, fewer than a witness is remembered for.
        for _ in 0..5 {
            for k in 0..n * 135 / 100 {
                assert!(!access(&s, k));
            }
        }
        assert_eq!(s.q.lock().target, half);
    }

    #[test]
    fn delete_frees_budget_and_compacts() {
        let cap = 100 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..100, 100);
        for i in 0..100 {
            assert!(del(&s, &key(i)));
        }
        assert_eq!(s.used_bytes(), 0);
        let q = s.q.lock();
        assert_eq!(q.fifo.iter().map(Fifo::entries).sum::<usize>(), 0);
    }

    /// The holes a mass delete leaves are closed a few hundred slots at a
    /// time, not with the mutex held for the whole queue, and by the background
    /// thread if no more deletes come.
    #[test]
    fn holes_are_closed_a_little_at_a_time() {
        const N: usize = if cfg!(miri) { 3_000 } else { 100_000 };
        let s = Shard::new(1 << 30);
        set_all(&s, 0..N, 10);
        let slots = |s: &Shard| s.q.lock().slots();
        assert_eq!(slots(&s), N);
        let mut gone = (0..N).filter(|i| i % 5 != 0);
        while s.q.lock().fifo[RECENT as usize].gap.is_none() {
            assert!(del(&s, &key(gone.next().expect("one to delete"))));
        }
        let g = epoch::pin();
        while s.migrate(1000, &g) {}
        assert!(slots(&s) <= N / 2 + 1, "{} slots", slots(&s));
        let (mut before, mut most) = (slots(&s), 0);
        for i in gone {
            assert!(del(&s, &key(i)));
            let now = slots(&s);
            most = most.max(before - now);
            before = now;
        }
        assert!(most <= 20 * CLOSE_CHUNK, "{most} slots in one hold");
        assert!(before <= 2 * N / 5 + 1, "{before} slots");
        // The rest are there, in the order they came.
        let q = s.q.lock();
        assert_eq!(walk(&q), N / 5);
        let left: Vec<Vec<u8>> = q.fifo[RECENT as usize]
            .iter()
            .map(|e| e.key().to_vec())
            .collect();
        let want: Vec<_> = (0..N).step_by(5).map(key).collect();
        assert!(left == want, "in another order");
    }

    /// Closing holes a few slots at a time, between pushes, pops, deletes and
    /// overwrites, keeps the order of the entries, the slot each one knows,
    /// and the bounds on their deadlines.
    #[test]
    fn a_queue_that_closes_its_holes_keeps_its_order() {
        let (mut fifo, mut spare) = (Fifo::default(), Vec::new());
        // The entries' hashes, which are their numbers.
        let mut want: VecDeque<u64> = VecDeque::new();
        let mut x = 7u64;
        let mut rand = move |n: usize| {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (x >> 33) as usize % n
        };
        let rounds = if cfg!(miri) { 6_000 } else { 200_000 };
        let (mut next, mut closed) = (0, 0);
        for round in 0..rounds {
            // Grows by several blocks, then shrinks, by turns.
            let growing = round / (rounds / 10) % 2 == 0;
            match rand(10) {
                0..7 if growing => {
                    let deadline = if rand(500) == 0 { 1 + rand(1000) } else { 0 };
                    let e = Entry::new(b"k", b"v", next, deadline as u64);
                    fifo.push_back(e, &mut spare);
                    want.push_back(next);
                    next += 1;
                }
                7 => {
                    while fifo.len() > 0 && fifo.get(0).is_none() {
                        fifo.pop_front(&mut spare);
                    }
                    let e = fifo.pop_front(&mut spare);
                    assert_eq!(e.map(|e| e.hash()), want.pop_front());
                }
                0..9 if !want.is_empty() => {
                    // The entry at some slot, or the next after it.
                    let from = rand(fifo.len());
                    let i = (from..fifo.len()).find(|&i| fifo.get(i).is_some());
                    let Some(i) = i else { continue };
                    let e = fifo.take(i).expect("just seen there");
                    if rand(4) == 0 {
                        fifo.fill(i, e);
                    } else {
                        let at = want.binary_search(&e.hash()).expect("pushed");
                        want.remove(at);
                    }
                }
                _ => {
                    if fifo.gap.is_some() || fifo.holes > fifo.len / 2 {
                        closed += u32::from(!fifo.close_holes(1 + rand(40), &mut spare));
                    }
                }
            }
            if round % 256 == 0 {
                assert!(fifo.iter().map(|e| e.hash()).eq(want.iter().copied()));
                assert_eq!(fifo.entries(), want.len());
                for (i, e) in (0..fifo.len()).filter_map(|i| Some((i, fifo.get(i)?))) {
                    assert_eq!(fifo.slot_of(e), Some(i));
                    let bound = fifo.due(i).0;
                    assert!(bound <= e.deadline().wrapping_sub(1));
                }
            }
        }
        assert!(closed > 3, "{closed} times");
    }

    #[test]
    fn replacing_at_full_capacity_evicts_only_the_old_entry() {
        // Ten equal entries fill the shard exactly; overwriting one with a
        // same-sized value must keep the other nine.
        let s = Shard::new(10 * cost_of(key(0).len(), 100));
        set_all(&s, 0..10, 100);
        assert_eq!(s.len(), 10);
        set(&s, 3, 100);
        assert_eq!(s.len(), 10, "replacement must not evict neighbours");
        for i in 0..10 {
            assert!(get(&s, &key(i)).is_some(), "lost key {i}");
        }
    }

    #[test]
    fn shard_layout_separates_reader_and_writer_lines() {
        assert_eq!(std::mem::align_of::<Shard>(), 128);
        assert_eq!(std::mem::size_of::<Shard>() % 128, 0);
        assert_eq!(std::mem::offset_of!(Shard, index), 0);
        assert!(std::mem::offset_of!(Shard, q) >= 256);
    }

    #[test]
    fn evictions_count_capacity_pressure_only() {
        let cap = 100 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..1000, 100);
        let evicted = s.stats.evictions.load(Relaxed);
        assert!(evicted >= 800, "{evicted}");
        // A same-size replacement and a delete are not evictions.
        let before = s.stats.evictions.load(Relaxed);
        set(&s, 999, 100);
        assert!(del(&s, &key(999)));
        assert_eq!(s.stats.evictions.load(Relaxed), before);
    }

    /// Entries a resize has no place for, for colliding hashes, are evicted:
    /// the queues and the budget forget them as the index does.
    #[test]
    fn entries_a_resize_strands_are_evicted() {
        slab::use_small_units();
        let s = Shard::new(1 << 24);
        let g = epoch::pin();
        let far = |tag: u64| (tag * 0x9E37_79B9) & 0xffff_ffff | 1;
        let c = (2..).find(|&t| far(t) & 255 > 200).unwrap();
        let mut hashes: Vec<u64> = (0..16).map(|i| i << 48 | c << 32).collect();
        let hash = |n: u64| h(&n.to_le_bytes());
        let put = |n: usize, hash| s.set(&n.to_le_bytes(), b"v", hash, 0, || 1, &g);
        for (n, &h) in hashes.iter().enumerate() {
            put(n, h);
        }
        // Until a resize to 512 buckets starts, by 1793 entries at the latest.
        while s.len() < 1024 || !s.index_migrating(&g) {
            let n = hashes.len();
            hashes.push(hash(n as u64));
            put(n, hashes[n]);
        }
        for i in 0..200 {
            let tag = if i % 2 == 0 {
                0x101 << 32
            } else {
                0x202 << 32 | far(c)
            };
            hashes.push(i << 48 | tag);
            put(hashes.len() - 1, i << 48 | tag);
        }
        let evicted = s.stats.evictions.load(Relaxed) as usize;
        assert!(evicted > 168, "{evicted}");
        assert_eq!(s.len(), hashes.len() - evicted);
        let left = |s: &Shard| s.q.lock().fifo.iter().map(Fifo::entries).sum::<usize>();
        assert_eq!(left(&s), s.len());
        for (n, &h) in hashes.iter().enumerate() {
            s.getdel(h, &n.to_le_bytes(), || 1, &g);
        }
        assert_eq!((s.len(), left(&s), s.used_bytes()), (0, 0, 0));
    }

    /// Keys forced onto one hash, as a collision attack would: the shard
    /// keeps at most two buckets' worth of them, counts the displaced ones
    /// as evictions, and its byte accounting stays exact.
    #[test]
    fn colliding_keys_stay_bounded() {
        let s = Shard::new(1 << 20);
        let g = epoch::pin();
        for i in 0..1000 {
            s.set(&key(i), &[0; 50], 0xDEAD_BEEF_0000_0001, 0, || 1, &g);
        }
        assert!(s.len() <= 16, "{}", s.len());
        assert_eq!(s.stats.evictions.load(Relaxed), 1000 - s.len() as u64);
        assert_eq!(walk(&s.q.lock()), s.len());
    }

    /// What a retired entry holds until a flush counts its key too: a long
    /// key with a short value is no small retirement.
    #[test]
    fn a_long_key_is_a_large_retirement() {
        let s = Shard::new(16 << 20);
        let g = epoch::pin();
        let k = vec![b'k'; 2 << 20];
        s.set(&k, b"v", h(&k), 0, || 1, &g);
        let r = s.set(&k, b"w", h(&k), 0, || 1, &g);
        assert_eq!((r.small, r.large), (0, 1));
        assert!(r.large_bytes > k.len(), "{}", r.large_bytes);
        s.set(b"k", b"v", h(b"k"), 0, || 1, &g);
        let r = s.set(b"k", b"w", h(b"k"), 0, || 1, &g);
        assert_eq!((r.small, r.large), (1, 0));
    }

    /// The short way out of [`check_fits`] lets nothing pass that its exact
    /// cost would not, right at every limit there is.
    #[test]
    fn check_fits_goes_by_the_exact_cost() {
        let key = vec![0; 300];
        for klen in [0, 1, 7, 8, 16, 299, 300] {
            let key = &key[..klen];
            let whole = slab::MAX_SLAB - HEADER - klen;
            for len in (0..100).chain(whole - 20..whole + 20) {
                let cost = cost_of(klen, len);
                for capacity in cost.saturating_sub(100)..cost + 100 {
                    let exact = check_cost(key, len, capacity);
                    assert_eq!(exact.is_ok(), cost <= capacity);
                    assert_eq!(check_fits(key, len, capacity).is_ok(), exact.is_ok());
                }
            }
        }
    }

    #[test]
    fn check_fits_rejects_oversized() {
        assert!(check_fits(b"k", 100, 1000).is_ok());
        assert!(check_fits(b"k", 5000, 1000).is_err());
    }

    /// `usage` never sees more slots than bytes, however writes interleave
    /// with it (it read the index's length outside the lock, and a write in
    /// between took it past `used`: an overflow in debug builds).
    #[test]
    fn usage_is_consistent_under_writes() {
        let s = Shard::new(1 << 20);
        let stop = AtomicBool::new(false);
        std::thread::scope(|t| {
            t.spawn(|| {
                while !stop.load(Relaxed) {
                    set(&s, 0, 8);
                    del(&s, &key(0));
                }
            });
            // Stops the writer however this thread ends, a failed
            // assertion included.
            let _stop = std::mem::DropGuard::new(&stop, |s| s.store(true, Relaxed));
            let until = std::time::Instant::now() + std::time::Duration::from_millis(500);
            while std::time::Instant::now() < until {
                let (used, own) = s.usage();
                assert!(own <= used);
            }
        });
    }

    #[test]
    fn oversized_entry_is_only_resident() {
        let s = Shard::new(1000);
        set(&s, 0, 100);
        set(&s, 1, 5000);
        assert!(get(&s, &key(0)).is_none());
        assert!(get(&s, &key(1)).is_some());
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn concurrent_stress() {
        let s = std::sync::Arc::new(Shard::new(200 * 1024));
        // Enough under Miri for the index to grow while readers use it.
        let ops = if cfg!(miri) { 2_000 } else { 20_000 };
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for i in 0..ops {
                        let k = (i * 7 + t) % 2000;
                        match i % 10 {
                            0..=6 => {
                                get(&s, &key(k));
                            }
                            7 | 8 => set(&s, k, 64),
                            _ => {
                                del(&s, &key(k));
                            }
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert!(s.used_bytes() <= 200 * 1024);
        assert_eq!(walk(&s.q.lock()), s.len());
    }

    /// `set` with a deadline at clock reading `ms`.
    fn set_ttl(s: &Shard, i: usize, vlen: usize, deadline: u64, ms: u64) {
        s.set(
            &key(i),
            &vec![0u8; vlen],
            h(&key(i)),
            deadline,
            || ms,
            &epoch::pin(),
        );
    }

    #[test]
    fn deadline_round_trips_through_the_header() {
        for d in [0, 1, 0xFFFF_FFFF, 1 << 32, 0x12_3456_789A, MAX_DEADLINE] {
            let e = Entry::new(b"k", b"v", 1, d);
            assert_eq!(e.deadline(), d);
            assert_eq!(e.key(), b"k");
            assert_eq!(e.value(), b"v");
        }
        let none = Entry::new(b"k", b"v", 1, 0);
        assert!(!none.expired(1) && !none.expired(u64::MAX));
        let e = Entry::new(b"k", b"v", 1, 100);
        assert!(!e.expired(1) && !e.expired(99));
        assert!(e.expired(100) && e.expired(101));
    }

    /// Expired entries at the queue tails are reclaimed before any live
    /// entry is evicted, and they count as expired, not evicted.
    #[test]
    fn expired_entries_go_before_live_ones_are_evicted() {
        let cap = 100 * cost_of(key(0).len(), 100);
        let s = Shard::new(cap);
        // Fifty that expire at 10, then fifty that never do: full.
        for i in 0..50 {
            set_ttl(&s, i, 100, 10, 1);
        }
        for i in 50..100 {
            set_ttl(&s, i, 100, 0, 1);
        }
        assert_eq!(s.len(), 100);
        // Past the deadline, fifty more writes fit without an eviction.
        for i in 100..150 {
            set_ttl(&s, i, 100, 0, 20);
        }
        assert_eq!(s.stats.evictions.load(Relaxed), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 50);
        assert_eq!(s.len(), 100);
        assert!((50..150).all(|i| get(&s, &key(i)).is_some()));
        assert!(s.used_bytes() <= cap);
    }

    /// Expired entries behind live ones in their queue, which no tail
    /// reaches, still go before a live entry is evicted.
    #[test]
    fn expired_entries_behind_live_ones_go_before_them() {
        let cap = 100 * cost_of(key(0).len(), 100);
        let s = Shard::new(cap);
        // Fifty that never expire, then fifty that expire at 10: full.
        for i in 0..50 {
            set_ttl(&s, i, 100, 0, 1);
        }
        for i in 50..100 {
            set_ttl(&s, i, 100, 10, 1);
        }
        for i in 100..110 {
            set_ttl(&s, i, 100, 0, 20);
        }
        assert_eq!(s.stats.evictions.load(Relaxed), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 50);
        assert!((0..50).chain(100..110).all(|i| get(&s, &key(i)).is_some()));
        assert_eq!(s.len(), 60);
        assert!(s.used_bytes() <= cap);
        // Nothing left has a deadline, and the purge learnt it: the next
        // writes evict without walking a queue.
        assert_eq!(s.q.lock().soonest, u64::MAX);
        for i in 110..160 {
            set_ttl(&s, i, 100, 0, 30);
        }
        assert_eq!(s.stats.evictions.load(Relaxed), 10);
        assert_eq!(s.len(), 100);
    }

    /// The write whose own replacement purges the queues is not in them
    /// yet; its deadline still counts towards when the next purge is due.
    #[test]
    fn a_purge_does_not_forget_the_deadline_of_the_write_it_serves() {
        let cap = 100 * cost_of(key(0).len(), 100);
        let s = Shard::new(cap);
        // Fifty that never expire, then fifty that expire at 10: full.
        for i in 0..50 {
            set_ttl(&s, i, 100, 0, 1);
        }
        for i in 50..100 {
            set_ttl(&s, i, 100, 10, 1);
        }
        // This one purges those fifty, and expires at 30.
        set_ttl(&s, 100, 100, 30, 20);
        assert_eq!(s.stats.expired.load(Relaxed), 50);
        // Full again, with it behind live entries: past its deadline it goes
        // before any of them.
        for i in 101..150 {
            set_ttl(&s, i, 100, 0, 20);
        }
        assert_eq!(s.len(), 100);
        set_ttl(&s, 150, 100, 0, 40);
        assert_eq!(s.stats.evictions.load(Relaxed), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 51);
        assert!(get(&s, &key(0)).is_some());
    }

    #[test]
    fn deleting_an_expired_entry_reports_it_absent() {
        let s = Shard::new(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        set_ttl(&s, 1, 10, 10, 1);
        let g = epoch::pin();
        assert!(
            s.getdel(h(&key(0)), &key(0), || 9, &g).0.is_some(),
            "live until 10"
        );
        assert!(s.getdel(h(&key(1)), &key(1), || 10, &g).0.is_none());
        assert_eq!(s.len(), 0);
        assert_eq!(s.used_bytes(), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
    }

    /// A reader that found an entry expired does not reclaim it once an
    /// EXPIRE has given it a later deadline: the mutex's holder checks.
    #[test]
    fn a_reader_spares_what_expire_extended() {
        let s = Shard::new(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        let g = epoch::pin();
        let e = entry(&s, 0, &g).unwrap();
        assert!(e.expired(10), "what the reader saw");
        assert!(s.expire(h(&key(0)), &key(0), 1_000, || 9, &g));
        assert_eq!(s.reclaim(&e, 10, &g), Retired::default());
        assert_eq!(s.len(), 1);
        assert_eq!(s.stats.expired.load(Relaxed), 0);
        assert_eq!(entry(&s, 0, &g).unwrap().deadline(), 1_009);
    }

    /// EXPIRE reads the clock with the mutex held, so its reading is no
    /// older than that of a reader that found the entry expired before it
    /// got the mutex: an entry missed is not brought back.
    #[test]
    fn expire_reads_the_clock_under_the_mutex() {
        let s = Shard::new(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        let g = epoch::pin();
        let held = |ms| {
            assert!(s.q.try_lock().is_none(), "read without the mutex");
            ms
        };
        assert!(!s.expire(h(&key(0)), &key(0), 1_000, || held(10), &g));
        assert!(s.expire(h(&key(0)), &key(0), 1_000, || held(9), &g));
        // A miss reads no clock.
        assert!(!s.expire(h(&key(1)), &key(1), 1_000, || unreachable!(), &g));
    }

    /// Only an EXPIRE that gives an entry a deadline marks the shard as
    /// holding one: one that misses, or takes a TTL off, leaves a shard
    /// without TTLs uncrawled, and its writes off the clock.
    #[test]
    fn only_a_deadline_given_marks_the_shard() {
        let s = Shard::new(1 << 20);
        let g = epoch::pin();
        assert!(!s.expire(h(&key(0)), &key(0), 1_000, || 1, &g));
        assert!(!s.has_ttl());
        set(&s, 0, 10);
        assert!(s.expire(h(&key(0)), &key(0), 0, || 1, &g));
        assert!(!s.has_ttl());
        assert!(s.expire(h(&key(0)), &key(0), 1_000, || 1, &g));
        assert!(s.has_ttl());
    }

    #[test]
    fn readers_reclaim_what_they_find_expired() {
        let s = Shard::new(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        let g = epoch::pin();
        let e = entry(&s, 0, &g).unwrap();
        assert!(e.expired(10));
        let r = s.reclaim(&e, 10, &g);
        assert_eq!(r.small, 1);
        assert_eq!((s.len(), s.used_bytes()), (0, 0));
        // A second reader racing for the same entry finds nothing to do.
        assert_eq!(s.reclaim(&e, 10, &g), Retired::default());
        // And never one that is held: the mutex is not waited for.
        set_ttl(&s, 1, 10, 10, 1);
        let e = entry(&s, 1, &g).unwrap();
        let held = s.q.lock();
        assert_eq!(s.reclaim(&e, 10, &g), Retired::default());
        drop(held);
        assert_eq!(s.len(), 1);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
    }

    /// The crawler finds expired entries anywhere in the queues, in chunks,
    /// and leaves the rest; its budget accounting matches the live walk.
    #[test]
    fn crawl_reclaims_expired_entries_in_chunks() {
        let s = Shard::new(1 << 22);
        for i in 0..3000 {
            let deadline = if i % 3 == 0 { 0 } else { 50 + i as u64 % 7 };
            set_ttl(&s, i, 40, deadline, 1);
            if i % 5 == 0 {
                hit(&s, i);
                hit(&s, i);
            }
        }
        // Before the deadlines nothing goes.
        assert_eq!(crawl_pass(&s, 256, 10, || {}), (3000, 0));
        // After them, every expired entry goes and nothing else does.
        assert_eq!(crawl_pass(&s, 100, 100, || {}).1, 2000);
        assert_eq!(s.len(), 1000);
        assert_eq!(s.stats.expired.load(Relaxed), 2000);
        assert!((0..3000).all(|i| get(&s, &key(i)).is_some() == (i % 3 == 0)));
        assert_eq!(walk(&s.q.lock()), 1000);
    }

    /// Run one crawl pass in chunks of `budget` at clock reading `ms`,
    /// calling `between` after every chunk; the slots it looked at and the
    /// entries it reclaimed.
    fn crawl_pass(s: &Shard, budget: usize, ms: u64, mut between: impl FnMut()) -> (usize, usize) {
        let g = epoch::pin();
        let (mut scanned, mut expired) = (0, 0);
        loop {
            let c = s.crawl(budget, ms, &g);
            scanned += c.scanned;
            expired += c.expired;
            if c.done {
                return (scanned, expired);
            }
            between();
        }
    }

    /// Blocks whose entries are all due later, or never, are passed over
    /// unread, each for one slot of the budget; a block with one entry due
    /// is read whole.
    #[test]
    fn a_crawl_skips_blocks_with_nothing_due() {
        let s = Shard::new(1 << 24);
        let n = 5 * BLOCK;
        let soon = 3 * BLOCK + 17;
        for i in 0..n {
            let deadline = match i {
                _ if i == soon => 100,
                _ if i % 2 == 0 => 10_000,
                _ => 0,
            };
            set_ttl(&s, i, 8, deadline, 1);
        }
        let g = epoch::pin();
        let c = s.crawl(16, 50, &g);
        assert!(c.done, "five blocks skipped in a budget of 16");
        assert_eq!((c.scanned, c.expired), (n, 0));
        // An overwrite fills its old slot in the first block: that block
        // is due from the new entry's deadline on.
        set_ttl(&s, 10, 8, 150, 1);
        // Past both deadlines: their blocks are read in chunks, no other.
        let mut calls = 0;
        let (mut scanned, mut expired) = (0, 0);
        loop {
            let c = s.crawl(256, 200, &g);
            calls += 1;
            scanned += c.scanned;
            expired += c.expired;
            if c.done {
                break;
            }
        }
        assert_eq!((scanned, expired), (n, 2));
        assert!(calls <= 2 * BLOCK / 256 + 1, "{calls} calls");
        assert!(get(&s, &key(soon)).is_none() && get(&s, &key(10)).is_none());
        // Past the rest: every block is due, and every entry with a
        // deadline goes.
        assert_eq!(crawl_pass(&s, 256, 20_000, || {}), (n, n / 2 - 1));
        assert_eq!(s.len(), n / 2 - 1);
    }

    /// The crawler's own reclaims make the queues compact under it in a
    /// mass expiry; one pass still reaches every expired entry.
    #[test]
    fn a_crawl_pass_survives_compaction() {
        let s = Shard::new(1 << 20);
        let n = 8000;
        for i in 0..n {
            set_ttl(&s, i, 40, 50, 1);
        }
        assert_eq!(s.len(), n, "all resident");
        assert_eq!(crawl_pass(&s, 256, 100, || {}).1, n);
        assert_eq!(s.len(), 0);
    }

    /// Slots leaving a queue's front between chunks (as replacement pops
    /// them) do not make the pass skip the ones behind them.
    #[test]
    fn a_crawl_pass_survives_pops() {
        let s = Shard::new(1 << 24);
        let n = 8000;
        for i in 0..n {
            set_ttl(&s, i, 40, if i % 2 == 0 { 0 } else { 50 }, 1);
        }
        let (_, expired) = crawl_pass(&s, 256, 100, || {
            // Rotate the front of the queue being crawled to its back.
            let mut q = s.q.lock();
            let queue = q.crawl.0;
            for _ in 0..64 {
                if let Some(e) = q.pop(queue) {
                    q.push(queue, e);
                }
            }
        });
        assert_eq!(expired, n / 2);
        assert_eq!(s.len(), n / 2);
    }

    /// One-off keys pass through RECENT and leave FREQUENT alone, however
    /// many there are; an idle entry leaves FREQUENT when the new keys are
    /// read again and need the room there.
    #[test]
    fn idle_frequent_entries_leave_for_reused_keys() {
        let cap = 400 * cost_of(10, 100);
        let s = Shard::new(cap);
        set_all(&s, 0..400, 100);
        hit(&s, 0);
        hit(&s, 0);
        set_all(&s, 400..4000, 100);
        assert_eq!(queue_of(&s, 0), Some(FREQUENT), "a scan leaves it");
        for i in 4000..5000 {
            set(&s, i, 100);
            // Old enough for two hits to count, and still resident.
            hit(&s, i - 70);
            hit(&s, i - 70);
        }
        assert!(get(&s, &key(0)).is_none(), "an idle entry should leave");
    }
}
