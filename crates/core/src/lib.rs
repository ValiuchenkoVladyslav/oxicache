//! A byte-budgeted cache with adaptive eviction (CAR: ARC's balance between
//! recency and frequency, on CLOCK queues). Keys are hashed once; the top
//! bits pick a shard, which owns both the cuckoo index for its keys and the
//! queues that decide what stays in it. Batch reads pin an epoch once and
//! prefetch every key's candidate buckets before reading any of them.
//!
//! Entries may expire: a write can carry a TTL in milliseconds, kept as a
//! deadline on a coarse monotonic clock in the entry header, which is no
//! larger for it. A lookup that finds an entry with a deadline reads the
//! clock (at most once per call, so once per batch for the `_many` forms)
//! and treats an expired entry as a miss; an entry without one never makes
//! it read the clock. Expired entries are reclaimed wherever a shard meets
//! them: before any live entry is evicted, by a reader that finds one, and
//! by the background walk [`spawn_crawler`] starts for the ones nobody
//! reads. Finding them all before an eviction walks the shard, so it is
//! done at most once per quarter of the shard's entries in writes; in
//! between, only the queue tails are checked. An entry's deadline can be
//! changed in place ([`Cache::expire`], [`Cache::persist`]), as memcached's
//! `touch` does, and read back ([`Cache::ttl`]).
//!
//! A write with a TTL may also ask for probabilistic early refresh (XFetch,
//! see [`Ttl::with_early`]): near its deadline a read of the entry is now
//! and then answered a miss, so that one reader refreshes the key before
//! it expires while the others still hit. The window is kept in the same
//! header, in the bits above the key's length, at no memory cost either.
//!
//! A read that misses may also take a lease on the key
//! ([`Cache::lease_get_in`]): the first reader to miss is handed a token to
//! refill it with ([`Cache::lease_set`]), the others are told to wait, and
//! a write or delete of the key meanwhile voids the token, so a refill
//! computed before an invalidation cannot land after it.
//!
//! A key may also be a rate limit ([`Cache::take_tokens`]): a token bucket
//! kept as GCRA's one number, which is the entry's deadline, so it costs no
//! memory of its own and goes by itself once the bucket is full again.
//! And an integer, as MessagePack has it, may be added to in place of being
//! read and written back ([`Cache::incr`], [`Cache::decr`]).
//!
//! Each shard has an equal slice of the capacity and keeps to it by itself. An
//! entry that is much for one slice is charged to all of them, which then make
//! room for it together: one of up to the whole capacity is taken, however many
//! shards there are (see `shard::common`). If there is no memory for it, as the
//! program needs some too, it is evicted like any other.
//!
//! The capacity bounds the memory the entries make resident, as memcached's
//! limit bounds its slab pages: each entry is charged its allocation and
//! its index and queue slots, and [`Cache::rebalance`] (run by the same
//! thread) takes off the capacity whatever else is resident: chunks free in
//! the slab, memory retired and not freed yet, and what the rest of the
//! process has grown by, so that the process stays within the capacity. In
//! between, whoever takes memory past it first waits for as much to be freed
//! ([`make_room`]), so it is over by a few MiB at most.
//! The slab moves entries out of the spans it empties, so memory freed in
//! one size class serves the others (see `slab`), and entries beyond the
//! slab hold whole pages of their own and nothing around them (`large`).
//!
//! This crate is the engine alone, with no networking or async runtime: the
//! `oxicache-server` crate puts TCP and HTTP front ends on top of it.
//!
//! ```
//! use std::num::NonZeroUsize;
//! use std::sync::Arc;
//!
//! let cache = Arc::new(oxicache_core::Cache::new(
//!     NonZeroUsize::new(64 << 20).unwrap(),
//!     NonZeroUsize::new(4).unwrap(),
//! ));
//! // Reclaims expired entries, and keeps the entries' memory within the
//! // capacity; without it the capacity bounds the entries alone.
//! oxicache_core::spawn_crawler(&cache)?;
//!
//! cache.set(b"key", b"value").unwrap();
//! assert_eq!(cache.get(b"key").unwrap().value(), b"value");
//! # Ok::<(), std::io::Error>(())
//! ```

mod clock;
mod counters;
mod early;
pub mod epoch;
mod heap;
mod large;
mod lease;
mod mem;
mod run;
mod shard;
mod slab;
mod table;

use std::cell::Cell;
use std::hash::{BuildHasher, Hasher};
use std::mem::MaybeUninit;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{
    AtomicUsize,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use counters::Counters;
pub use early::MAX_WINDOW_MS;
pub use large::in_use as large_bytes;
pub use lease::MAX_LEASE_MS;
use parking_lot::Mutex;
use run::{Keys, Shards};
use shard::common::{ADMIT_SHARE, Common};
pub use shard::gcra::{Bucket, MAX_BUCKETS, MAX_FILL_US, TakeError, Tokens};
pub use shard::incr::IncrError;
#[cfg(unix)]
pub use shard::snapshot::{Loaded, Saved, Snapshot};
pub use shard::{Entry, MAX_KEY, TooLarge, Vacant, Value};
use shard::{Holds, Lapse, Next, Retired, Shard, deadline};
pub use slab::{Usage as SlabUsage, flush_thread_cache, usage as slab_usage};
pub use table::EntryRef;
use table::{Candidate, WARM_LINES};

/// Seeded at random, so that nobody outside can choose keys that collide.
#[cfg(not(any(test, feature = "hash-seed")))]
type KeyHash = rapidhash::fast::RandomState;
/// The same hash, seeded at random too unless [`Cache::with_hash_seed`] says
/// otherwise.
#[cfg(any(test, feature = "hash-seed"))]
type KeyHash = rapidhash::fast::SeedableState<'static>;

/// Odd and without a pattern in its bits: 2^64 over the golden ratio.
const SPREAD: u64 = 0x9E37_79B9_7F4A_7C15;

/// The hash the shards and their indexes work with, made from the hasher's.
///
/// rapidhash's fast flavour does no finishing mix. For keys that share a
/// prefix and count upwards its output can favour some shards and crowd
/// some buckets, depending on the secrets the process drew, and keys under
/// eight bytes that differ in length can share the whole hash. Adding the
/// length and folding one more product makes every bit that comes out
/// depend on every bit that went in (`docs/performance.md`, round 26).
#[inline]
fn spread(hash: u64, len: usize) -> u64 {
    let wide = u128::from(hash.wrapping_add(len as u64)) * u128::from(SPREAD);
    wide as u64 ^ (wide >> 64) as u64
}

/// A cache below this capacity has the slab take and give back its memory
/// 256 KiB at a time rather than a huge page at a time, if it is the first
/// cache of the process (the slab is shared).
const SMALL_CACHE: usize = 128 << 20;

/// The most keys one [`Cache::prefetch`] call takes, a bit of its `reads`
/// each.
pub const PREFETCH_MAX: usize = u32::BITS as usize;

/// A key [`Cache::warm`] was given and what it learned of it: its hash, and
/// the slot its entry is most likely in. [`Cache::get_warm`] reads that slot
/// instead of hashing the key and searching the index again, as F14's
/// `prehash` and the probe states of Velox's hash join carry a lookup from
/// its prefetch to its end.
#[derive(Clone, Copy)]
pub struct Warm<'a> {
    key: &'a [u8],
    hash: u64,
    at: Option<Candidate<'a>>,
}

impl<'a> Warm<'a> {
    #[inline]
    pub fn key(&self) -> &'a [u8] {
        self.key
    }
}

/// Keys between one step of a lookup and the next in [`Cache::get_many`]:
/// enough that memory has answered by then, few enough that what it
/// answered is still in the L1 cache.
const STAGE: usize = 16;

/// Room for what one call of [`Cache::warm`] learns of its keys.
pub struct Warmed<'a> {
    /// The first `n` are written. The rest is left as it is: a caller with
    /// two or three keys, or none, does not clear room for all.
    keys: [MaybeUninit<Warm<'a>>; PREFETCH_MAX],
    n: usize,
    /// The first [`of`](Self::of) has not handed out.
    next: usize,
}

impl<'a> Warmed<'a> {
    #[inline]
    pub const fn new() -> Self {
        Self {
            keys: [const { MaybeUninit::uninit() }; PREFETCH_MAX],
            n: 0,
            next: 0,
        }
    }

    /// What was learned of each key, in the order they were given.
    #[inline]
    pub fn all(&self) -> &[Warm<'a>] {
        // SAFETY: the first `n` are written (see `keys`).
        unsafe { self.keys[..self.n].assume_init_ref() }
    }

    /// What was learned of `key`: the slice the last [`Cache::warm`] was
    /// given, not an equal one. Keys are asked for in the order they were
    /// given in, though some may be left out: `None` for one before the
    /// last handed out.
    #[inline]
    pub fn of(&mut self, key: &[u8]) -> Option<&Warm<'a>> {
        // SAFETY: the first `n` are written (see `keys`).
        let keys: &[Warm<'a>] = unsafe { self.keys[..self.n].assume_init_ref() };
        while let Some(w) = keys.get(self.next) {
            self.next += 1;
            if std::ptr::eq(w.key, key) {
                return Some(w);
            }
        }
        None
    }
}

impl Default for Warmed<'_> {
    fn default() -> Self {
        Self::new()
    }
}

/// Writes of a batch [`Cache::set_many`] and [`Cache::del_many`] take at a
/// time, storing those of one shard in one hold of its mutex: enough that
/// a few shards each get several, few enough that a hold stays short for
/// the shard's other writers.
pub const WRITE_RUN: usize = 32;

/// How a write expires: a TTL in milliseconds (0 for none) and, with one,
/// an optional early refresh window. One word, so the batches of writes
/// that carry it are no larger for it; a plain `u64` converts to a TTL
/// without early refresh.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Ttl(u64);

/// Bits of a [`Ttl`] that hold the TTL; the byte above holds the window's
/// code. A longer TTL is beyond [`MAX_DEADLINE`](shard::MAX_DEADLINE) anyway, so as
/// good as none.
const TTL_BITS: u32 = 56;
const TTL_MASK: u64 = (1 << TTL_BITS) - 1;

impl Ttl {
    /// No expiry.
    pub const NONE: Self = Self(0);

    /// Expire `ms` milliseconds after the write; 0 is no expiry.
    #[inline]
    pub const fn ms(ms: u64) -> Self {
        Self(if ms > TTL_MASK { TTL_MASK } else { ms })
    }

    /// Expire `ms` milliseconds after the write, and refresh early with
    /// a window of `early_ms` (XFetch's δ·β: about how long the value takes
    /// to recompute). A read `r` ms before the deadline is answered as a
    /// miss with probability `exp(-r / early_ms)`, each read drawing for
    /// itself, and the entry stays for the reads that hit; a write, as
    /// always, replaces it. The window is kept to within an eighth below,
    /// up to [`MAX_WINDOW_MS`]. Without a TTL (`ms` 0), or with a window of
    /// 0, it is [`Ttl::ms`].
    #[inline]
    pub const fn with_early(ms: u64, early_ms: u64) -> Self {
        let code = if ms == 0 { 0 } else { early::code(early_ms) };
        Self(Self::ms(ms).0 | (code as u64) << TTL_BITS)
    }

    /// The TTL in milliseconds, 0 for none.
    #[inline(always)]
    pub const fn as_ms(self) -> u64 {
        self.0 & TTL_MASK
    }

    /// The early refresh window in milliseconds as kept, 0 for none.
    #[inline]
    pub const fn early_ms(self) -> u64 {
        match self.early_code() {
            0 => 0,
            c => early::window(c),
        }
    }

    #[inline(always)]
    const fn early_code(self) -> u8 {
        (self.0 >> TTL_BITS) as u8
    }

    /// Whether the write expires at all.
    #[inline(always)]
    const fn is_some(self) -> bool {
        self.as_ms() != 0
    }
}

/// What [`Cache::getdel_many_while`]'s `decide` answers for a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Remove it and answer its value (or that it is absent).
    Take,
    /// Leave its live entry where it is, answered [`Taken::Kept`].
    Keep,
    /// Leave it and every key after it untouched and unanswered.
    Stop,
}

/// What [`Cache::getdel_many_while`] did with a key it answered.
pub enum Taken<'g> {
    /// Absent or expired (an expired entry is removed).
    Missing,
    /// Live and kept, as `decide` asked: the length of its value.
    Kept(usize),
    /// Removed: its value, alive as long as the epoch pin.
    Value(EntryRef<'g>),
}

/// What [`Cache::lease_get_in`] answers.
pub enum Leased<'g> {
    /// The value, as a GET would have answered it.
    Hit(EntryRef<'g>),
    /// A miss, and a lease: recompute the value and store it with
    /// [`Cache::lease_set`] and this token (never 0).
    Won(u64),
    /// A miss while another reader holds the lease: ask again in this many
    /// milliseconds (at least 1), by when its value may be in.
    Wait(u32),
    /// A miss and no lease to be had (see [`Cache::lease_get_in`]): as a
    /// GET's miss, recompute and store the value with a plain write.
    Miss,
}

impl From<u64> for Ttl {
    #[inline(always)]
    fn from(ms: u64) -> Self {
        Self::ms(ms)
    }
}

pub struct Cache {
    /// A power of two of them.
    shards: Box<[Shard]>,
    hasher: KeyHash,
    /// Also the most that one entry may cost. That depends on nothing else, not on
    /// how many shards there are nor on what else has memory now, or a value taken
    /// today would be refused tomorrow, and by one server of several.
    capacity: usize,
    /// What the shards have in common: the budget, and the entries charged to
    /// all of them.
    common: Arc<Common>,
    /// GET and DEL counts, on a line per thread rather than per shard.
    counters: Counters,
    /// Resident memory that is not the entries', at the first
    /// [`rebalance`](Self::rebalance): the program itself.
    outside: std::sync::OnceLock<usize>,
    /// Bytes of index and queue slots filled from a snapshot
    /// ([`load`](Self::load)): resident by then, and not the program's.
    loaded: usize,
    /// What is kept back from the budget because the process's peaks were
    /// over what it may come to.
    grown: AtomicUsize,
    /// What the slab's pool held when it last had to grow all the same.
    unfit: AtomicUsize,
    /// The shards' budgets, summed.
    budget: AtomicUsize,
    /// Held to change the budget, from the look at what there is to what comes of
    /// it: one that is found out from less than another has just made of it would
    /// undo that. Not to be taken with a shard's mutex held.
    budgeting: Mutex<()>,
    /// What large entries cost that have been [admitted](Self::admit) and are not
    /// charged to a shard yet.
    arriving: AtomicUsize,
    /// How many have been.
    admitted: AtomicUsize,
    /// What the process may hold, all told: the capacity, and what the
    /// program took at the start. Known once this cache is
    /// [kept](spawn_crawler).
    ceiling: AtomicUsize,
    /// By how much it may be over until the next rebalance, since there was no
    /// way to [make room](Self::make_room): what is in the way is not the
    /// entries'.
    yielded: AtomicUsize,
    /// How much the next [`rebalance`](Self::rebalance) may raise the budget by
    /// at least, if there is a ceiling. Set back whenever
    /// [room is made](Self::make_room) at the budget's cost.
    step: AtomicUsize,
    /// How often room had to be made since the last rebalance.
    rooms: AtomicUsize,
    /// Held by the one thread that [makes room](Self::make_room); the others
    /// that have to wait for it here.
    clearing: Mutex<()>,
    /// Added to the clock, so tests can move time forward.
    #[cfg(any(test, feature = "test-util"))]
    skew: std::sync::atomic::AtomicU64,
    /// Made by [`with_hash_seed`](Self::with_hash_seed).
    #[cfg(any(test, feature = "hash-seed"))]
    repeats: bool,
    /// Dropped last, once the entries are.
    _emptied: Emptied,
}

/// How many caches the process has.
static CACHES: AtomicUsize = AtomicUsize::new(0);

/// Gives the slab's pages back when a cache is dropped: its crawler, which
/// would, stops with it, and a cache made later would be charged for them.
/// One of the [`CACHES`] until then.
struct Emptied;

impl Emptied {
    fn new() -> Self {
        if CACHES.fetch_add(1, Relaxed) > 0 {
            slab::set_ceiling(usize::MAX);
        }
        Self
    }
}

impl Drop for Emptied {
    fn drop(&mut self) {
        CACHES.fetch_sub(1, Relaxed);
        slab::flush_thread_cache();
        slab::maintain(false);
    }
}

/// A point-in-time sum of the per-shard counters, plus the configured budget.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub get_hits: u64,
    pub get_misses: u64,
    pub del_hits: u64,
    pub del_misses: u64,
    /// Live entries evicted to make room, as distinct from deleted or
    /// replaced ones: sustained growth here means the capacity is short.
    pub evictions: u64,
    /// Entries reclaimed because their TTL ran out.
    pub expired: u64,
    pub items: usize,
    pub used_bytes: usize,
    pub capacity: usize,
}

impl Cache {
    /// Build a cache with `capacity` bytes split across `shards` (rounded up
    /// to a power of two) independent shards.
    pub fn new(capacity: NonZeroUsize, shards: NonZeroUsize) -> Self {
        let n = shards.get().next_power_of_two();
        // The shard index is the top log2(n) bits of the hash and must stay
        // clear of the index's tag (bits 32..48).
        assert!(n <= 1 << 16, "at most 65536 shards");
        // More than any machine has, such as `usize::MAX` for no limit: with
        // room for sums and shares of it.
        let capacity = capacity.get().min(1 << 56);
        let common = Arc::new(Common::new(capacity / n, n));
        if capacity < SMALL_CACHE {
            slab::use_small_units();
        }
        slab::keep_for(capacity);
        Self {
            shards: (0..n).map(|_| Shard::one_of(common.clone())).collect(),
            hasher: KeyHash::default(),
            capacity,
            common,
            outside: std::sync::OnceLock::new(),
            loaded: 0,
            grown: Default::default(),
            unfit: AtomicUsize::new(0),
            budget: AtomicUsize::new(first_budget(capacity)),
            budgeting: Mutex::new(()),
            arriving: AtomicUsize::new(0),
            admitted: AtomicUsize::new(0),
            ceiling: AtomicUsize::new(usize::MAX),
            yielded: AtomicUsize::new(0),
            step: AtomicUsize::new(capacity / STEP_SHARE),
            rooms: AtomicUsize::new(0),
            clearing: Mutex::new(()),
            counters: Counters::new(
                std::thread::available_parallelism().map_or(n, |p| p.get().max(n)),
            ),
            #[cfg(any(test, feature = "test-util"))]
            skew: Default::default(),
            #[cfg(any(test, feature = "hash-seed"))]
            repeats: false,
            _emptied: Emptied::new(),
        }
    }

    /// A cache of `capacity` bytes over `shards` shards, for tests.
    #[cfg(any(test, feature = "test-util"))]
    pub fn for_tests(capacity: usize, shards: usize) -> Self {
        Self::new(
            NonZeroUsize::new(capacity).unwrap(),
            NonZeroUsize::new(shards).unwrap(),
        )
    }

    /// A cache whose key hashes follow from `seed`: given the same calls on
    /// one thread, it evicts the same entries every time, on any machine. For
    /// that [`rebalance`](Self::rebalance) leaves out the process's peak
    /// memory, which is the kernel's to say.
    #[cfg(any(test, feature = "hash-seed"))]
    pub fn with_hash_seed(capacity: NonZeroUsize, shards: NonZeroUsize, seed: u64) -> Self {
        let mut state = seed;
        let mut next = || {
            state = state.wrapping_add(SPREAD);
            spread(state ^ state >> 31, 0)
        };
        // Leaked: a few bytes per cache, in tests only.
        let secrets = Box::leak(Box::new(std::array::from_fn(|_| next())));
        let mut cache = Self::new(capacity, shards);
        cache.hasher = KeyHash::custom(next(), secrets);
        cache.repeats = true;
        cache
    }

    /// The process's [peak](heap::peak) since the last call, if it is to
    /// count.
    fn peak(&self) -> Option<usize> {
        #[cfg(any(test, feature = "hash-seed"))]
        if self.repeats {
            return None;
        }
        heap::peak()
    }

    /// The clock reading deadlines are compared with.
    #[inline(always)]
    fn now(&self) -> u64 {
        #[cfg(any(test, feature = "test-util"))]
        return clock::now() + self.skew.load(Relaxed);
        #[cfg(not(any(test, feature = "test-util")))]
        clock::now()
    }

    /// [`now`](Self::now) in microseconds, on the precise clock.
    fn now_us(&self) -> u64 {
        #[cfg(any(test, feature = "test-util"))]
        return clock::now_us() + self.skew.load(Relaxed) * 1000;
        #[cfg(not(any(test, feature = "test-util")))]
        clock::now_us()
    }

    /// Move this cache's clock forward by `ms`, so tests can expire entries
    /// without waiting.
    #[cfg(any(test, feature = "test-util"))]
    pub fn advance(&self, ms: u64) {
        self.skew.fetch_add(ms, Relaxed);
    }

    /// An expired entry a lookup found: reclaim it if that is free and it
    /// is expired still (an EXPIRE may have moved its deadline since).
    #[cold]
    #[inline(never)]
    fn reap(&self, shard: &Shard, e: &Entry, guard: &epoch::Guard) {
        collect(guard, shard.reclaim(e, self.now(), guard));
    }

    #[inline]
    fn locate(&self, key: &[u8]) -> (&Shard, u64) {
        let mut h = self.hasher.build_hasher();
        h.write(key);
        let hash = spread(h.finish(), key.len());
        (self.shard_of(hash), hash)
    }

    /// Look up one key. The returned handle keeps the value alive.
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<Entry> {
        let guard = epoch::pin();
        self.get_in(key, &guard).map(|e| Entry::clone(&e))
    }

    /// Look up one key under the caller's epoch pin. The entry is borrowed,
    /// not cloned: no refcount is touched, and the borrow lives as long as
    /// the pin does, and no longer than the cache: dropping the cache frees
    /// the entries it holds at once, not through the epoch.
    ///
    /// ```compile_fail,E0505
    /// # use std::num::NonZeroUsize;
    /// let guard = oxicache_core::epoch::pin();
    /// let n = |n| NonZeroUsize::new(n).unwrap();
    /// let cache = oxicache_core::Cache::new(n(1 << 20), n(1));
    /// cache.set(b"k", b"v").unwrap();
    /// let e = cache.get_in(b"k", &guard).unwrap();
    /// drop(cache); // would free the entry `e` reads
    /// assert_eq!(e.value(), b"v");
    /// ```
    #[inline]
    pub fn get_in<'g>(&'g self, key: &[u8], guard: &'g epoch::Guard) -> Option<EntryRef<'g>> {
        let (shard, hash) = self.locate(key);
        self.serve(hash, shard.get(hash, key, guard), guard)
    }

    /// [`get_in`](Self::get_in) of a key that [`warm`](Self::warm) was
    /// given, under the same pin. Answers what `get_in` would at this
    /// moment, the writes since included: the slot is read again, and if
    /// the entry is no longer in it the index is searched.
    #[inline]
    pub fn get_warm<'g>(&'g self, w: &Warm<'g>, guard: &'g epoch::Guard) -> Option<EntryRef<'g>> {
        debug_assert_eq!(w.hash, self.locate(w.key).1, "warmed by another cache");
        self.serve(w.hash, self.find_warm(w, guard), guard)
    }

    /// To [`get_warm`](Self::get_warm) several keys, one after another.
    #[inline(always)]
    pub fn reads<'g>(&'g self, guard: &'g epoch::Guard) -> Reads<'g> {
        Reads {
            now: Now::new(self),
            guard,
            asked: 0,
            hits: 0,
        }
    }

    /// The last step of a lookup in [`get_many`](Self::get_many): the entry
    /// `w`'s key is answered with, touched, and not one that is due.
    #[inline(always)]
    fn end<'g>(
        &self,
        w: &Warm<'g>,
        now: &mut Now<'_>,
        guard: &'g epoch::Guard,
    ) -> Option<EntryRef<'g>> {
        let e = self.find_warm(w, guard)?;
        match e.lapse_by(|| now.get()) {
            Lapse::Live => {}
            Lapse::Expired => {
                self.reap(self.shard_of(w.hash), &e, guard);
                return None;
            }
            Lapse::Early => return None,
        }
        e.touch();
        Some(e)
    }

    /// The entry of a warmed key: from the slot it was seen in if it still
    /// is there, else from the index.
    #[inline(always)]
    fn find_warm<'g>(&self, w: &Warm<'g>, guard: &'g epoch::Guard) -> Option<EntryRef<'g>> {
        match w.at.and_then(|at| at.get(w.key)) {
            None => self.shard_of(w.hash).get(w.hash, w.key, guard),
            hit => hit,
        }
    }

    /// The first step of a lookup made ahead: hash `key` and prefetch the
    /// buckets it may be in.
    #[inline(always)]
    fn warm_buckets<'a>(&'a self, key: &'a [u8], guard: &'a epoch::Guard) -> Warm<'a> {
        let (shard, hash) = self.locate(key);
        shard.prefetch(hash, guard);
        Warm {
            key,
            hash,
            at: None,
        }
    }

    /// The second, once the buckets are in: prefetch the entry.
    #[inline(always)]
    fn warm_entry<'a>(&'a self, w: &mut Warm<'a>, guard: &'a epoch::Guard) {
        w.at = self.shard_of(w.hash).prefetch_entries(w.hash, guard);
    }

    /// The answer to a GET of the key with `hash` whose lookup found `found`:
    /// counted, touched, and not an entry that is due.
    #[inline(always)]
    fn serve<'g>(
        &self,
        hash: u64,
        found: Option<EntryRef<'g>>,
        guard: &epoch::Guard,
    ) -> Option<EntryRef<'g>> {
        let Some(e) = found else {
            self.counters.gets(guard, 0, 1);
            return None;
        };
        match e.lapse_by(|| self.now()) {
            Lapse::Live => {}
            lapse => {
                if lapse == Lapse::Expired {
                    self.reap(self.shard_of(hash), &e, guard);
                }
                self.counters.gets(guard, 0, 1);
                return None;
            }
        }
        self.counters.gets(guard, 1, 0);
        e.touch();
        Some(e)
    }

    /// Warm the lookups of `keys` that will follow: the candidate buckets of
    /// every key first, then the entries whose tags match, so the memory
    /// misses of independent keys are in flight together, as in
    /// [`get_many`](Self::get_many). `reads` has bit `i` set if `keys[i]`
    /// will be read, not only written or deleted: then the value's lines
    /// are fetched too. `rewrites` has it set if the entry `keys[i]` has
    /// will be replaced, removed or given a deadline: then so is its slot in
    /// its queue, which that writes to with the shard's mutex held. A hint
    /// only: nothing is read for its value, and at most [`PREFETCH_MAX`]
    /// keys are taken.
    #[inline]
    pub fn prefetch(&self, keys: &[&[u8]], reads: u32, rewrites: u32, guard: &epoch::Guard) {
        self.warm(keys, reads, rewrites, guard, &mut Warmed::new());
    }

    /// [`prefetch`](Self::prefetch), leaving in `warmed` what was learned of
    /// each key for [`get_warm`](Self::get_warm).
    #[inline]
    pub fn warm<'a>(
        &'a self,
        keys: &[&'a [u8]],
        reads: u32,
        rewrites: u32,
        guard: &'a epoch::Guard,
        warmed: &mut Warmed<'a>,
    ) {
        for (w, &key) in warmed.keys.iter_mut().zip(keys) {
            w.write(self.warm_buckets(key, guard));
        }
        let n = keys.len().min(PREFETCH_MAX);
        (warmed.n, warmed.next) = (n, 0);
        // SAFETY: the loop wrote the first `n`.
        let warm = unsafe { warmed.keys[..n].assume_init_mut() };
        for w in &mut *warm {
            self.warm_entry(w, guard);
        }
        // The headers are on their way together, and say how much further
        // each entry goes. By the bits of `reads`, not a branch on each:
        // GETs and SETs come in no order the CPU could learn.
        for i in Keys::first(n).and(reads) {
            if let Some(e) = warm[i].at.and_then(Candidate::entry) {
                e.prefetch_rest();
            }
        }
        if rewrites != 0 {
            self.warm_rewrites(warm, rewrites);
        }
    }

    /// The rest of [`warm`](Self::warm) for keys of which some are
    /// rewritten. Out of line: a pass over GETs alone never comes here.
    #[inline(never)]
    fn warm_rewrites(&self, warm: &[Warm<'_>], rewrites: u32) {
        let mut at = Shards::new();
        let mut old = [const { None }; PREFETCH_MAX];
        let mut found = 0;
        for (i, (o, w)) in old.iter_mut().zip(warm).enumerate() {
            if rewrites >> i & 1 == 1 {
                at.set(i, self.shard_index(w.hash));
                *o = w.at.and_then(Candidate::entry);
                found |= u32::from(o.is_some()) << i;
            }
        }
        self.warm_slots(&at, Keys::of(found), &mut old);
    }

    /// Start the misses of a run of writes, on keys of these hashes, which
    /// are in the shards `at` and whose buckets are prefetched already: the
    /// entries they will most likely replace or remove, with `rest` for
    /// their lines past the first few, and the slots those hold in the
    /// queues ([`Shard::warm_slots`]). Done for all shards before the first
    /// write, so the misses of the whole run overlap.
    #[inline(always)]
    fn warm_run(
        &self,
        at: &Shards,
        hashes: impl Iterator<Item = u64>,
        rest: impl Fn(&Entry),
        guard: &epoch::Guard,
    ) {
        let mut old = [const { None }; WRITE_RUN];
        let (mut n, mut found) = (0, 0);
        for (o, hash) in old.iter_mut().zip(hashes) {
            let shard = &self.shards[at.of(n)];
            *o = shard
                .prefetch_entries(hash, guard)
                .and_then(Candidate::entry);
            found |= u32::from(o.is_some()) << n;
            n += 1;
        }
        for e in old[..n].iter().flatten() {
            rest(e);
        }
        // A run of one has nothing to overlap with.
        if n > 1 {
            self.warm_slots(at, Keys::of(found), &mut old);
        }
    }

    /// [`Shard::warm_slots`] of the entries `found` in `old`, which are in
    /// the shards `at`, those of one shard in one call. Takes them out.
    #[inline]
    fn warm_slots(&self, at: &Shards, mut found: Keys, old: &mut [Option<EntryRef<'_>>; run::MAX]) {
        while let Some((shard, same)) = at.take(&mut found) {
            self.shards[shard].warm_slots(same.filter_map(|i| old[i].take()));
        }
    }

    /// Look up many keys and hand the resolved entries (in key order) to `f`.
    /// One epoch pin covers the batch; no refcounts are touched. The values
    /// are left to `f`, which can fetch each a little ahead of reading it
    /// ([`Entry::prefetch_rest`]): those of a large batch would push each
    /// other out of the cache if all were fetched here.
    ///
    /// A lookup is three steps, each reading what the one before it asked
    /// memory for: hash the key and prefetch its buckets, compare them and
    /// prefetch the entry, compare the key. The steps of different keys
    /// overlap as in a pipeline (`STAGE` keys apart: Chen et al.'s
    /// software-pipelined prefetching), so the misses of a batch of any
    /// length overlap, and no more lines are in flight than the CPU's first
    /// level cache holds.
    #[inline]
    pub fn get_many<'a, I, F, R>(&self, keys: I, f: F) -> R
    where
        I: IntoIterator<Item = &'a [u8]>,
        F: FnOnce(&[Option<EntryRef<'_>>]) -> R,
    {
        /// The keys between their first step and their last.
        const RING: usize = 2 * STAGE;
        let guard = epoch::pin();
        let keys = keys.into_iter();
        let mut ring = [const { MaybeUninit::<Warm<'_>>::uninit() }; RING];
        let mut many: Vec<Option<EntryRef<'_>>> = Vec::new();
        // Tallied locally and added once per batch: a per-key increment on
        // the shared counter lines costs ~4 % server CPU on batch loads.
        let mut hits = 0;
        let mut now = Now::new(self);
        let mut end = |w| {
            let e = self.end(&w, &mut now, &guard);
            hits += u64::from(e.is_some());
            e
        };
        let size = keys.size_hint().0;
        let mut n = 0;
        for key in keys {
            if n >= RING {
                if n == RING {
                    many.reserve_exact(size);
                }
                // SAFETY: written `RING` keys ago.
                many.push(end(unsafe { ring[n % RING].assume_init_read() }));
            }
            ring[n % RING].write(self.warm_buckets(key, &guard));
            if n >= STAGE {
                // SAFETY: written `STAGE` keys ago.
                self.warm_entry(
                    unsafe { ring[(n - STAGE) % RING].assume_init_mut() },
                    &guard,
                );
            }
            n += 1;
        }
        for i in n.saturating_sub(STAGE)..n {
            // SAFETY: the last `RING` keys, or all there were, are written.
            self.warm_entry(unsafe { ring[i % RING].assume_init_mut() }, &guard);
        }
        let last = (n.saturating_sub(RING)..n).map(|i| {
            // SAFETY: as above.
            end(unsafe { ring[i % RING].assume_init_read() })
        });
        // Most batches are short, and allocate nothing.
        let mut few = [const { MaybeUninit::uninit() }; RING];
        let found = if n <= RING {
            for (slot, e) in few.iter_mut().zip(last) {
                slot.write(e);
            }
            // SAFETY: `last` had `n` entries.
            unsafe { few[..n].assume_init_ref() }
        } else {
            many.extend(last);
            &many[..]
        };
        self.counters.gets(&guard, hits, n as u64 - hits);
        f(found)
    }

    /// GET with a lease on a miss (Facebook's memcache leases, NSDI 2013):
    /// of the readers that miss `key`, the first [`Leased::Won`] a lease of
    /// `lease_ms` (clamped to 1..=[`MAX_LEASE_MS`]) and is the one expected
    /// to recompute the value and [`lease_set`](Self::lease_set) it; the
    /// others are told to [`Leased::Wait`] while it is out, rather than all
    /// recomputing. A write or delete of `key` cancels the lease, and the
    /// token with it.
    ///
    /// An entry written with early refresh ([`Ttl::with_early`]) that draws
    /// a refresh wins the lease the same way, but while the lease is out
    /// the other readers get the entry: one reader refreshes it and the
    /// rest keep reading it.
    ///
    /// [`Leased::Miss`] is a miss with no lease: when the leases out on the
    /// shard take up a 64th of its budget (at least 64 KiB), or another key
    /// with the same 64-bit hash holds one. Counted as a GET: a hit, or a
    /// miss.
    pub fn lease_get_in<'g>(
        &'g self,
        key: &[u8],
        lease_ms: u64,
        guard: &'g epoch::Guard,
    ) -> Leased<'g> {
        let (shard, hash) = self.locate(key);
        let mut early = None;
        if let Some(e) = shard.get(hash, key, guard) {
            match e.lapse_by(|| self.now()) {
                Lapse::Live => {
                    self.counters.gets(guard, 1, 0);
                    e.touch();
                    return Leased::Hit(e);
                }
                Lapse::Expired => self.reap(shard, &e, guard),
                Lapse::Early => early = Some(e),
            }
        }
        let r = shard.lease(hash, key, early.as_deref(), self.now(), lease_ms, guard);
        let hit = r.is_ok();
        self.counters.gets(guard, hit as u64, !hit as u64);
        match r {
            Ok(e) => {
                e.touch();
                Leased::Hit(e)
            }
            Err(lease::Grant::Won(t)) => Leased::Won(t),
            Err(lease::Grant::Wait(ms)) => Leased::Wait(ms),
            Err(lease::Grant::None) => Leased::Miss,
        }
    }

    /// Store `value` under `key` as [`set_ex`](Self::set_ex) would, if
    /// `token` is the lease out on `key` from
    /// [`lease_get_in`](Self::lease_get_in): whether it was, and so whether
    /// the value was stored. The lease is taken back either way it can be:
    /// stored, or refused as too large (no refill is coming then), which
    /// removes `key` as for `set_ex`. A token whose lease was cancelled by a
    /// write or delete of `key`, or ran out, changes nothing, however large the
    /// value.
    pub fn lease_set(
        &self,
        token: u64,
        key: &[u8],
        value: &[u8],
        ttl: impl Into<Ttl>,
    ) -> Result<bool, TooLarge> {
        self.ease();
        let guard = epoch::pin();
        let mut now = Now::new(self);
        let mut arriving = Arriving::new(self);
        let (shard, entry) =
            match self.prepare(key, value, ttl.into(), &mut now, &mut arriving, &guard) {
                Ok(prepared) => prepared,
                Err(e) => {
                    let (shard, hash) = self.locate(key);
                    let (held, retired) = shard.redeem_unfit(hash, key, token, now.get(), &guard);
                    collect(&guard, retired);
                    return if held { Err(e) } else { Ok(false) };
                }
            };
        let (stored, retired) = shard.redeem(entry, token, now.get(), &guard);
        drop(arriving);
        self.wrote(retired, &guard);
        Ok(stored)
    }

    /// Store `value` under `key` as [`set_ex`](Self::set_ex) would, unless
    /// `key` is cached: whether it was stored. ADD, a look and a store in
    /// one hold of the shard's mutex, so of several callers racing to add
    /// one key exactly one stores. An expired entry counts as absent; an
    /// entry inside its early refresh window does not. Storing cancels a
    /// lease on `key` as any write does; a refusal changes nothing. An
    /// entry that could never fit is [`TooLarge`] whether or not `key` is
    /// cached, and an entry that is stays: this would not have replaced it.
    pub fn add(&self, key: &[u8], value: &[u8], ttl: impl Into<Ttl>) -> Result<bool, TooLarge> {
        self.ease();
        let guard = epoch::pin();
        let mut now = Now::new(self);
        let mut arriving = Arriving::new(self);
        let (shard, entry) =
            self.prepare(key, value, ttl.into(), &mut now, &mut arriving, &guard)?;
        let (stored, retired) = shard.add(entry, now.get(), &guard);
        drop(arriving);
        self.wrote(retired, &guard);
        Ok(stored)
    }

    /// Add `delta` to the integer under `key` and answer the sum. The value
    /// is a MessagePack integer, as a client stores one; an absent or expired
    /// key counts as 0. One hold of the shard's mutex, so no increment is
    /// lost to another. An existing entry keeps its TTL and early refresh
    /// window; `ttl_ms` (0 for none) is only for one this makes, so a counter
    /// lasts from its first increment.
    ///
    /// Counted as neither a hit nor a miss. It is a write of the key, so it
    /// cancels a lease on it. Refused, for a value that is not an integer or
    /// a sum past `i64`, it changes nothing; for want of space, it removes
    /// `key` as [`set_ex`](Self::set_ex) does.
    #[inline]
    pub fn incr(&self, key: &[u8], delta: i64, ttl_ms: u64) -> Result<i64, IncrError> {
        self.count((i64::checked_add, delta), key, ttl_ms)
    }

    /// Subtract `delta` from the integer under `key` and answer the
    /// difference: [`incr`](Self::incr) downwards, in all else the same. It
    /// goes below 0.
    #[inline]
    pub fn decr(&self, key: &[u8], delta: i64, ttl_ms: u64) -> Result<i64, IncrError> {
        self.count((i64::checked_sub, delta), key, ttl_ms)
    }

    /// The body of [`incr`](Self::incr) and [`decr`](Self::decr).
    #[inline(never)]
    fn count(
        &self,
        change: (shard::incr::Apply, i64),
        key: &[u8],
        ttl_ms: u64,
    ) -> Result<i64, IncrError> {
        shard::check_fits(key, shard::incr::MAX_VALUE, self.capacity)
            .map_err(|e| self.unfit(key, e))?;
        self.ease();
        let guard = epoch::pin();
        let (shard, hash) = self.locate(key);
        let (new, retired) = shard.incr(hash, key, change, ttl_ms, || self.now(), &guard)?;
        self.wrote(retired, &guard);
        Ok(new)
    }

    /// Take a token from every one of `buckets`, or from none if one of
    /// them is empty. A bucket no one has taken from is full, and made by
    /// the take; one whose tokens are all back expires. Its limits are not
    /// kept, so each call goes by the ones it brings. One step whatever
    /// shards the keys are in: of callers racing for a bucket's last token
    /// exactly one gets it. A refused take changes nothing, but that a key
    /// there is no space for is removed, as by [`set_ex`](Self::set_ex).
    ///
    /// Counted as neither a hit nor a miss. A take is a write of its keys,
    /// so it cancels leases on them, and one refused counts as a hit does
    /// towards keeping the buckets. [`expire`](Self::expire) on a bucket
    /// changes when it is full, and [`persist`](Self::persist) fills it.
    #[inline(never)]
    pub fn take_tokens(&self, buckets: &[Bucket<'_>]) -> Result<Tokens, TakeError> {
        self.take_tokens_at(buckets, self.now_us())
    }

    /// [`take_tokens`](Self::take_tokens) at clock reading `now`, in
    /// microseconds.
    fn take_tokens_at(&self, buckets: &[Bucket<'_>], now: u64) -> Result<Tokens, TakeError> {
        let Some(&first) = buckets.first().filter(|_| buckets.len() <= MAX_BUCKETS) else {
            return Err(TakeError::Count(buckets.len()));
        };
        self.ease();
        let guard = epoch::pin();
        let mut found = [(&self.shards[0], 0, first); MAX_BUCKETS];
        for (i, &b) in buckets.iter().enumerate() {
            if b.fill_us().is_none() {
                return Err(TakeError::Limit(i));
            }
            shard::check_fits(b.key, shard::gcra::VALUE, self.capacity)
                .map_err(|e| self.unfit(b.key, e))?;
            let (shard, hash) = self.locate(b.key);
            if found[..i].iter().any(|f| f.1 == hash && f.2.key == b.key) {
                return Err(TakeError::Repeated(i));
            }
            shard.prefetch(hash, &guard);
            found[i] = (shard, hash, b);
        }
        let (tokens, retired) = shard::gcra::take(&found[..buckets.len()], now, &guard)?;
        self.wrote(retired, &guard);
        Ok(tokens)
    }

    /// Give the entry under `key` a TTL of `ttl_ms` from now, 0 for no
    /// expiry, keeping its value: whether `key` is cached. memcached's
    /// `touch`: the deadline is changed in place, in one hold of the
    /// shard's mutex, and nothing else is: not the entry's place in the
    /// eviction queues, not its early refresh window (which applies again
    /// once it has a TTL), not a lease on the key. An expired entry is
    /// absent and stays expired.
    pub fn expire(&self, key: &[u8], ttl_ms: u64) -> bool {
        let guard = epoch::pin();
        let (shard, hash) = self.locate(key);
        shard.expire(hash, key, ttl_ms, || self.now(), &guard)
    }

    /// Take the TTL off the entry under `key`: whether `key` is cached.
    /// [`expire`](Self::expire) with no expiry.
    #[inline]
    pub fn persist(&self, key: &[u8]) -> bool {
        self.expire(key, 0)
    }

    /// The time the entry under `key` has left: `None` if `key` is not
    /// cached, `Some(None)` if it does not expire, otherwise the
    /// milliseconds until it does, at least 1. A look only, as memcached's
    /// `mg <key> t` is without a value: not counted as a hit or a miss, and
    /// no early refresh draw.
    pub fn ttl(&self, key: &[u8]) -> Option<Option<NonZeroU64>> {
        let guard = epoch::pin();
        let (shard, hash) = self.locate(key);
        let e = shard.get(hash, key, &guard)?;
        if e.deadline() == 0 {
            return Some(None);
        }
        let now = self.now();
        // Again after the clock, as in `Entry::lapse_by`.
        let d = e.deadline();
        if d == 0 {
            return Some(None);
        }
        if d <= now {
            self.reap(shard, &e, &guard);
            return None;
        }
        Some(NonZeroU64::new(d - now))
    }

    /// Store `value` under `key` with no expiry.
    #[inline]
    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<(), TooLarge> {
        self.set_ex(key, value, 0)
    }

    /// Store `value` under `key`, expiring as `ttl` says: a number is
    /// milliseconds from now, 0 for no expiry; a [`Ttl`] may also ask for
    /// early refresh.
    ///
    /// An entry there is no space for is refused, and removes what `key` holds:
    /// that is what the caller meant to replace, and nobody is to go on reading
    /// it. So it is for every write that would have replaced it.
    #[inline]
    pub fn set_ex(&self, key: &[u8], value: &[u8], ttl: impl Into<Ttl>) -> Result<(), TooLarge> {
        // Not `set_many` of one: its scratch is a heap allocation per write.
        self.ease();
        let guard = epoch::pin();
        let mut now = Now::new(self);
        let mut arriving = Arriving::new(self);
        let prepared = self.prepare(key, value, ttl.into(), &mut now, &mut arriving, &guard);
        let (shard, entry) = prepared.map_err(|e| self.unfit(key, e))?;
        let retired = shard.store(entry, || now.get(), &guard);
        drop(arriving);
        self.wrote(retired, &guard);
        Ok(())
    }

    /// `key` cannot be written for want of space: remove what it holds.
    #[cold]
    #[inline(never)]
    fn unfit(&self, key: &[u8], e: TooLarge) -> TooLarge {
        let guard = epoch::pin();
        let (shard, hash) = self.locate(key);
        let (_, retired) = shard.del(hash, key, || self.now(), &guard);
        collect(&guard, retired);
        e
    }

    /// An entry for `key` whose value of `len` bytes is written a part at
    /// a time, then stored with [`insert`](Self::insert) like
    /// [`set_ex`](Self::set_ex) would store it, the TTL counting from then.
    /// It counts towards no budget until it is stored.
    ///
    /// Refused too, though it can still be stored whole, while such entries
    /// have half of the address space there is for large ones: a value that is
    /// announced and never written takes no memory, but as much of that as its
    /// length. Neither removes what `key` holds: `set_ex` is to decide.
    pub fn vacant(&self, key: &[u8], len: usize, ttl: impl Into<Ttl>) -> Result<Vacant, TooLarge> {
        self.ease();
        let capacity = self.capacity;
        shard::check_fits(key, len, capacity)?;
        if len > slab::MAX_SLAB && !large::spare(len) {
            let cost = shard::cost_of(key.len(), len);
            return Err(TooLarge { cost, capacity });
        }
        Ok(Vacant::new(key, len, ttl.into()))
    }

    /// Store an entry made with [`vacant`](Self::vacant), of this cache or
    /// another: its key is hashed here.
    ///
    /// Refused, and dropped, and `key` removed as by [`set_ex`](Self::set_ex),
    /// if it is too large for this cache, which one that `vacant` of this cache
    /// has made never is.
    ///
    /// # Panics
    ///
    /// If its value is not all written.
    pub fn insert(&self, v: Vacant) -> Result<(), TooLarge> {
        shard::check_fits(v.key(), v.value_len(), self.capacity)
            .map_err(|e| self.unfit(v.key(), e))?;
        let mut arriving = Arriving::new(self);
        if v.value_len() > slab::MAX_SLAB {
            let cost = shard::cost_of(v.key().len(), v.value_len());
            self.admit(cost, &mut arriving);
        }
        let guard = epoch::pin();
        let (shard, hash) = self.locate(v.key());
        let deadline = deadline(v.ttl.as_ms(), || self.now());
        let retired = shard.store(v.finish(hash, deadline), || self.now(), &guard);
        drop(arriving);
        self.wrote(retired, &guard);
        Ok(())
    }

    /// Store many `(key, value, ttl)` entries under a single epoch pin; a
    /// TTL is as for [`set_ex`](Self::set_ex), 0 is no expiry, and the
    /// others count from one clock reading for the whole call. An entry that is
    /// too large for the cache fails the whole batch before anything is written
    /// or removed. Buckets and tag-matching entries of every key are prefetched
    /// first, so the insert's key-compare misses overlap across the batch instead
    /// of stalling inside a shard's critical section.
    ///
    /// Entries are taken [`WRITE_RUN`] at a time, and those of one run that
    /// fall in the same shard are stored in one hold of its mutex, in their
    /// order: a shard sees its writes in the order given, so the outcome
    /// (what is stored, replaced and evicted) is the one storing them one
    /// by one would have, but for the turn in which shards make room for an
    /// entry charged to all of them.
    pub fn set_many<'a, I, T>(&self, entries: I) -> Result<(), TooLarge>
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8], T)>,
        I::IntoIter: Clone,
        T: Into<Ttl>,
    {
        let entries = entries.into_iter();
        // Up front, so that none fails after earlier ones landed.
        for (k, v, _) in entries.clone() {
            shard::check_fits(k, v.len(), self.capacity)?;
        }
        let mut entries = entries.peekable();
        self.ease();
        let guard = epoch::pin();
        let mut now = Now::new(self);
        let mut retired = Retired::default();
        while entries.peek().is_some() {
            let mut run = [const { None }; WRITE_RUN];
            let mut at = Shards::new();
            let mut arriving = Arriving::new(self);
            let (mut n, mut ttl) = (0, false);
            for (k, v, t) in entries.by_ref().take(WRITE_RUN) {
                let t = t.into();
                let (_, entry) = self.prepare(k, v, t, &mut now, &mut arriving, &guard)?;
                at.set(n, self.shard_index(entry.hash()));
                run[n] = Some(entry);
                ttl |= t.is_some();
                n += 1;
            }
            self.warm_run(
                &at,
                run[..n].iter().flatten().map(Entry::hash),
                |e| e.prefetch_chunk(WARM_LINES),
                &guard,
            );
            let mut left = Keys::first(n);
            while let Some((shard, same)) = at.take(&mut left) {
                let same = same.filter_map(|i| run[i].take());
                let shard = &self.shards[shard];
                let r = shard.store_many(same, ttl, || now.get(), &guard);
                if r.wide != 0 {
                    self.share_out(r.wide);
                }
                retired += r;
            }
        }
        collect(&guard, retired);
        Ok(())
    }

    /// [Make room](Self::make_room) before a write if it is due, and this
    /// thread is not pinned.
    #[inline(always)]
    fn ease(&self) {
        if slab::pressed() {
            make_room();
        }
    }

    /// The rest of a write, which has retired what it has: all shards make room if
    /// it stored an entry that is charged to all of them.
    #[inline(always)]
    fn wrote(&self, mut retired: Retired, guard: &epoch::Guard) {
        if retired.wide != 0 {
            self.share_out(retired.wide);
            retired.wide = 0;
        }
        collect(guard, retired);
    }

    /// Have the shards make room for the entries that are charged to all of them, as
    /// if they were one, but not by evicting the one at `at`, if there is one.
    ///
    /// First of all those give way that are charged to all shards too and that
    /// nobody has read, if such are over their [limit](shard::common). Then it is the
    /// turn of the shard whose entries cost most, out of those that are over their
    /// budget and those where the next to leave is charged to all: one of these
    /// makes room everywhere, so more than one is seldom needed.
    #[cold]
    #[inline(never)]
    fn share_out(&self, at: usize) {
        let common = &*self.common;
        let mut holds: Vec<Holds> = {
            let guard = epoch::pin();
            let now = || self.now();
            let each = common.round().map(|i| (i, &self.shards[i]));
            let mut all: Vec<_> = each.map(|(i, s)| (i, s.holds(at, now, &guard))).collect();
            all.sort_unstable_by_key(|h| h.0);
            all.into_iter().map(|h| h.1).collect()
        };
        // Those that had nothing to give, by which this comes to an end.
        let mut stuck = vec![false; holds.len()];
        while holds.iter().any(|h| h.over(common)) {
            let heaviest = |may: &dyn Fn(&Holds) -> bool| {
                let all = holds.iter().enumerate();
                all.filter(|&(i, h)| !stuck[i] && may(h))
                    .max_by_key(|(_, h)| h.cost)
                    .map(|(i, _)| i)
            };
            let unread = common.unread_over(0);
            let (next, i) = match heaviest(&|h| unread && h.wide_unread) {
                Some(i) => (Next::Unread, Some(i)),
                None => (Next::Turn, heaviest(&|h| h.wide_next || h.over(common))),
            };
            let Some(i) = i else { return };
            let guard = epoch::pin();
            let (retired, left, changed) =
                self.shards[i].give_way(next, at, SHRINK_CHUNK, || self.now(), &guard);
            collect(&guard, retired);
            holds[i] = left;
            stuck[i] = !changed;
        }
    }

    /// Have `shard` [evict](Shard::shrink) down to `to`, a few at a time.
    fn evict(&self, shard: &Shard, to: usize) {
        loop {
            let guard = epoch::pin();
            let (retired, more) = shard.shrink(to, SHRINK_CHUNK, || self.now(), &guard);
            collect(&guard, retired);
            if !more {
                return;
            }
        }
    }

    /// Check that `key` and `value` fit the cache, prefetch the key's bucket,
    /// and build the entry: taking a chunk and copying the value in then
    /// overlaps the bucket miss, which the insert would otherwise wait out.
    /// `arriving` is to live until it is stored.
    #[inline(always)]
    fn prepare(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Ttl,
        now: &mut Now<'_>,
        arriving: &mut Arriving<'_>,
        guard: &epoch::Guard,
    ) -> Result<(&Shard, Entry), TooLarge> {
        shard::check_fits(key, value.len(), self.capacity)?;
        let (shard, hash) = self.locate(key);
        shard.prefetch(hash, guard);
        let deadline = deadline(ttl.as_ms(), || now.get());
        let early = ttl.early_code();
        let entry = Entry::with_early(key, value, hash, deadline, early);
        if value.len() > slab::MAX_SLAB {
            self.admit(shard::cost_of(key.len(), value.len()), arriving);
        }
        Ok((shard, entry))
    }

    /// An entry of `cost` bytes is about to be stored, and has its memory. While
    /// that was not the entries', it was in their way, and the budget may have been
    /// [lowered](Self::fits) for it. If it is still, what there is memory for would
    /// be evicted, this one first of all if it is more than is left. So the budget
    /// goes back up by as much, as far as there is memory.
    ///
    /// Not for one that is little of the capacity, however low the budget is: that
    /// is so because others hold the memory, and [`rebalance`](Self::rebalance)
    /// raises it once they do not. If it is much of what is left, it is
    /// [not kept](shard::common::Common::passes).
    ///
    /// It counts as the entries' from here on, by `arriving`, which is to be dropped
    /// once it is stored. Or whoever looks at what there is before that would find
    /// it in their way still, and lower the budget again.
    #[cold]
    #[inline(never)]
    fn admit(&self, cost: usize, arriving: &mut Arriving<'_>) {
        if cost < self.capacity / ADMIT_SHARE {
            return;
        }
        let _alone = self.budgeting.lock();
        self.admitted.fetch_add(1, Relaxed);
        arriving.add(cost);
        let budget = self.budget.load(Relaxed);
        let (used, live) = self.charged();
        if used + budget / 64 > budget {
            // What is kept back is for what comes and goes, and until now that was
            // this one, for as much as it costs. It is not to be in its own way.
            let kept = self.grown.load(Relaxed);
            self.grown.store(kept.saturating_sub(cost), Relaxed);
            // Not up to the ceiling: room would be made for what is to be spare under
            // it, by evicting what is next in turn, which may be this one.
            let clear = self.fits(used, live).saturating_sub(self.spare());
            let fits = self.affords(used, live).min(clear).min(budget + cost);
            if fits > budget {
                self.set_budget(fits);
            }
        }
    }

    #[inline]
    pub fn del(&self, key: &[u8]) -> bool {
        // Not `del_many` of one: its scratch is a heap allocation per call.
        let guard = epoch::pin();
        let (shard, hash) = self.locate(key);
        let (found, retired) = shard.del(hash, key, || self.now(), &guard);
        self.counters.dels(&guard, found as u64, !found as u64);
        collect(&guard, retired);
        found
    }

    /// Delete `key` and return the value it held: GETDEL, a read and a
    /// delete in one hold of the shard's mutex, so no other writer gets in
    /// between and exactly one caller gets a given value. An expired entry
    /// is removed but answers `None`, as for [`del`](Self::del); counted as
    /// a DEL. The returned handle keeps the value alive.
    #[inline]
    pub fn getdel(&self, key: &[u8]) -> Option<Entry> {
        let guard = epoch::pin();
        self.getdel_in(key, &guard).map(|e| Entry::clone(&e))
    }

    /// [`getdel`](Self::getdel) under the caller's epoch pin. The entry is
    /// borrowed, not cloned: it was retired under the pin, which keeps it
    /// alive as long as the borrow, so no refcount is touched.
    #[inline]
    pub fn getdel_in<'g>(&self, key: &[u8], guard: &'g epoch::Guard) -> Option<EntryRef<'g>> {
        let (shard, hash) = self.locate(key);
        let (found, retired) = shard.getdel(hash, key, || self.now(), guard);
        let hit = found.is_some();
        self.counters.dels(guard, hit as u64, !hit as u64);
        collect(guard, retired);
        found
    }

    /// GETDEL many keys under a single epoch pin, in order, asking
    /// `decide` about each key before it is removed: given the length of
    /// its live value (`None` for a key absent or expired), [`Verdict::Take`]
    /// removes it, [`Verdict::Keep`] leaves it in place, and
    /// [`Verdict::Stop`] ends the call before it. `f` hears of every key
    /// answered, in order; returns how many were.
    ///
    /// Keys are taken [`WRITE_RUN`] at a time and prefetched as for
    /// `del_many`, but a shard's mutex is held only for keys next to one
    /// another: `decide` sees the keys strictly in order, so it can keep a
    /// running budget of what the answers will take.
    pub fn getdel_many_while<'a, I, D, F>(&self, keys: I, mut decide: D, mut f: F) -> usize
    where
        I: IntoIterator<Item = &'a [u8]>,
        D: FnMut(Option<usize>) -> Verdict,
        F: FnMut(Taken<'_>),
    {
        let guard = epoch::pin();
        let mut keys = keys.into_iter().peekable();
        let (mut answered, mut hits, mut misses) = (0, 0, 0);
        let mut retired = Retired::default();
        let mut now = Now::new(self);
        while keys.peek().is_some() {
            let mut run: [(u64, &[u8]); WRITE_RUN] = [(0, &[]); WRITE_RUN];
            let (at, n) = self.take_run(&mut run, &mut keys, Entry::prefetch_rest, &guard);
            let mut found: [Option<Taken<'_>>; WRITE_RUN] = [const { None }; WRITE_RUN];
            let (mut got, mut stop, mut i) = (0, false, 0);
            while i < n && !stop {
                let shard = at.of(i);
                let mut j = i + 1;
                while j < n && at.of(j) == shard {
                    j += 1;
                }
                let (r, stopped) = self.shards[shard].getdel_while(
                    run[i..j].iter().copied(),
                    || now.get(),
                    &guard,
                    &mut decide,
                    |t| {
                        found[got] = Some(t);
                        got += 1;
                    },
                );
                retired += r;
                stop = stopped;
                i = j;
            }
            for t in found[..got].iter_mut().filter_map(Option::take) {
                match t {
                    Taken::Value(_) => hits += 1,
                    Taken::Missing => misses += 1,
                    Taken::Kept(_) => {}
                }
                f(t);
            }
            answered += got;
            if stop {
                break;
            }
        }
        self.counters.dels(&guard, hits, misses);
        collect(&guard, retired);
        answered
    }

    /// Delete many keys under a single epoch pin, reporting each result to
    /// `f`, in order. Buckets and candidate entries are prefetched up front,
    /// and each shard's keys among [`WRITE_RUN`] in a row are deleted in one
    /// hold of its mutex, as in [`set_many`](Self::set_many).
    pub fn del_many<'a, I, F>(&self, keys: I, mut f: F)
    where
        I: IntoIterator<Item = &'a [u8]>,
        F: FnMut(bool),
    {
        let guard = epoch::pin();
        let mut keys = keys.into_iter().peekable();
        let (mut total, mut hits) = (0, 0);
        let mut retired = Retired::default();
        let mut now = Now::new(self);
        while keys.peek().is_some() {
            let mut run: [(u64, &[u8]); WRITE_RUN] = [(0, &[]); WRITE_RUN];
            let (at, n) = self.take_run(&mut run, &mut keys, |_| (), &guard);
            let mut found = 0u32;
            let mut left = Keys::first(n);
            while let Some((shard, same)) = at.take(&mut left) {
                let mut next = same.clone();
                retired += self.shards[shard].del_many(
                    same.map(|i| run[i]),
                    || now.get(),
                    &guard,
                    |hit| found |= u32::from(hit) << next.next().unwrap(),
                );
            }
            hits += u64::from(found.count_ones());
            for i in 0..n {
                f(found >> i & 1 == 1);
            }
            total += n as u64;
        }
        self.counters.dels(&guard, hits, total - hits);
        collect(&guard, retired);
    }

    /// Take the next keys of `keys` into `run` with their hashes, and start
    /// the misses of removing them ([`warm_run`](Self::warm_run), which
    /// `rest` is for): the shards they are in, and how many.
    #[inline(always)]
    fn take_run<'k>(
        &self,
        run: &mut [(u64, &'k [u8]); WRITE_RUN],
        keys: &mut impl Iterator<Item = &'k [u8]>,
        rest: impl Fn(&Entry),
        guard: &epoch::Guard,
    ) -> (Shards, usize) {
        let mut at = Shards::new();
        let mut n = 0;
        // `run` first: a key taken off `keys` has a place in it.
        for (r, k) in run.iter_mut().zip(keys) {
            let (shard, hash) = self.locate(k);
            shard.prefetch(hash, guard);
            at.set(n, self.shard_index(hash));
            *r = (hash, k);
            n += 1;
        }
        self.warm_run(&at, run[..n].iter().map(|r| r.0), rest, guard);
        (at, n)
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(Shard::len).sum()
    }

    /// Sum the counters. Point-in-time, not a snapshot: counters keep
    /// moving while they are read.
    pub fn stats(&self) -> Stats {
        let mut s = Stats {
            capacity: self.capacity,
            ..Stats::default()
        };
        self.counters.add_to(&mut s);
        for shard in &self.shards {
            s.evictions += shard.stats.evictions.load(Relaxed);
            s.expired += shard.stats.expired.load(Relaxed);
            s.items += shard.len();
            s.used_bytes += shard.used_bytes();
        }
        s
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn used_bytes(&self) -> usize {
        self.shards.iter().map(Shard::used_bytes).sum()
    }

    /// The shard `hash` belongs to.
    #[inline(always)]
    fn shard_of(&self, hash: u64) -> &Shard {
        let idx = self.shard_index(hash);
        debug_assert!(idx < self.shards.len());
        // SAFETY: a number below the length, whatever the hash.
        unsafe { self.shards.get_unchecked(idx) }
    }

    /// The top bits of `hash`, as many as number the shards: the high half of
    /// its product with their count, a power of two. A shift by what is left
    /// of 64 bits is two instructions more, one shard being a case of its own
    /// (a shift by all 64), and every key is looked up here twice or more.
    #[inline(always)]
    fn shard_index(&self, hash: u64) -> usize {
        ((u128::from(hash) * self.shards.len() as u128) >> 64) as usize
    }

    /// Fit the process's memory into the capacity.
    ///
    /// The entries are charged what they take themselves: a slab chunk
    /// or, beyond the slab, whole pages, plus their slots. What is resident
    /// besides is taken off the shards' budgets here:
    ///
    /// - of the entries' memory, what holds no entry and cannot take the
    ///   next one either: chunks free in a size class's list or in a
    ///   thread's cache, chunks and pages retired but not freed yet, the
    ///   pages kept warm for the next large entries, and as much of the
    ///   slab's pool as was left when it last could not serve a chunk;
    /// - what the process's peak since the last call (the kernel's own
    ///   mark, `VmHWM`, reset at each call, so nothing in between is
    ///   missed) is over the capacity and what the program was at the first
    ///   call: a quarter of it each time, let go again an eighth of the room
    ///   at a time once the peaks are under. That is room for the buffers of
    ///   requests under way, as much as they turn out to need. A little more
    ///   of it, too, each time room had to be made since the last call.
    ///
    /// So the process settles within the capacity and what the program takes
    /// when it starts: it is not killed for memory because its cache was
    /// given what the machine had left. What grows faster than a call follows
    /// the last is held to that by those who write ([`make_room`]), and the
    /// slab is told the limit too and gives free pages back the moment the
    /// entries' memory passes it (`slab::relieve`).
    ///
    /// Resetting `VmHWM` means it no longer shows the process's peak since
    /// it started.
    ///
    /// First the slab gets to shrink what it holds idle (`slab::maintain`):
    /// it evacuates the spans with the most free chunks, harder while the
    /// cache is full, and the entries in them move ([`relocate`](Self::relocate)).
    ///
    /// The slab is shared by the process, so this assumes one cache uses
    /// it; with more, each counts the others' entries as overhead (the
    /// budgets then never shrink below half), and nobody makes room.
    pub fn rebalance(&self) {
        // What was in the way of making room may have gone by now, and the rest
        // of the program has grown or shrunk.
        self.yielded.store(0, Relaxed);
        self.measure();
        let budget = self.budget.load(Relaxed);
        // Full, or nearly: what the slab holds idle is the entries' loss.
        let full = self.usage().0 + budget / 16 >= budget;
        slab::maintain(full);
        // What that set moving is done with before it is counted: memory on
        // its way back is no reason to give up entries.
        self.relocate();
        // A little of what large entries leave stays resident for the next.
        large::set_warm_limit(large::in_use() / WARM_SHARE);
        let ours = ours();
        let peak = self.peak();
        // That room had to be made at all is a peak too, one cut off: what comes and
        // goes between two calls (values on their way in, say) has to fit under the
        // ceiling, or it is made again and again. Up to a point: past it that is not
        // what is in the way.
        let cut = peak.is_some() && self.rooms.swap(0, Relaxed) > 0;
        if cut {
            // The allocator's free pages are nobody's, too.
            heap::trim();
        }
        // Not before: all that takes some milliseconds, in which the budget may have
        // been [raised](Self::admit) for a large value.
        let _alone = self.budgeting.lock();
        // What the peak is over is kept back a quarter at a time: memory
        // the entries give up takes a few calls to leave the process, and
        // the whole excess each time would be kept back several times over.
        if let Some(peak) = peak {
            let limit = self.capacity + self.base(peak, ours);
            let kept = self.grown.load(Relaxed);
            let kept = if peak > limit {
                kept + (peak - limit) / 4
            } else if !cut {
                kept.saturating_sub((limit - peak) / 8)
            } else if kept < self.capacity / CUT_SHARE {
                kept + self.spare() / 4
            } else {
                kept
            };
            self.grown.store(kept.min(self.capacity / 2), Relaxed);
        }
        if let Some(unfit) = slab::unfit() {
            self.unfit.store(unfit, Relaxed);
        }
        let was = self.budget.load(Relaxed);
        let (used, live) = self.charged();
        // What the entries' memory may come to at any moment: past it (by
        // more than what comes and goes between two calls), the slab gives
        // free pages back at once rather than wait for a unit to empty.
        slab::set_limit(
            self.capacity
                .saturating_sub(used - live)
                .saturating_sub(self.grown.load(Relaxed)),
            (self.capacity / 128).max(1 << 20),
        );
        let fits = self.affords(used, live);
        // Down at once; up a step at a time, and past where it starts only
        // while the entries are at the budget. It starts a sixteenth short
        // of the capacity: a cache's first evictions leave memory that is
        // resident and nobody's until the slab has it back, and the first
        // steps up are taken with that already counted. Up to there it goes
        // back whatever the entries come to: large ones may never fill a
        // shard to its budget, or not fit it at all while it is low.
        let at_budget = used + was / 64 >= was;
        // Under a ceiling it is also lowered for what takes the entries' place
        // for a moment only, and gives it back sooner than it could be refilled
        // like that. So the steps grow there while no room has to be made, and
        // are half of what is missing if that is more.
        let step = match slab::ceiling() {
            usize::MAX => self.capacity / STEP_SHARE,
            _ => {
                let step = self.step.load(Relaxed);
                let next = (2 * step).min(self.capacity / STEP_MAX_SHARE);
                self.step.store(next, Relaxed);
                step.max(fits.saturating_sub(was) / 2)
            }
        };
        let step = was + step;
        let up = if at_budget {
            step
        } else {
            step.min(first_budget(self.capacity)).max(was)
        };
        self.set_budget(fits.min(up));
    }

    /// What may be charged to the entries, given what the capacity has to do for
    /// besides, and what the [ceiling](Self::fits) leaves. They come to `used`
    /// bytes, `live` of them those of their own allocations.
    fn affords(&self, used: usize, live: usize) -> usize {
        // The pool is there for the next entries, whatever their size, but
        // for what is in pieces too short for them: as much as it held when
        // it last had to grow. To count all of it would be to count twice
        // what the entries just gave up: once as theirs, which they may not
        // have back, and again as overhead, for which they give up more.
        let pool = slab::usage().pool;
        let useful = pool.saturating_sub(self.unfit.load(Relaxed));
        let over = ours().saturating_sub(live + useful) + self.grown.load(Relaxed);
        let fits = self.capacity.saturating_sub(over).max(self.capacity / 2);
        fits.min(self.fits(used, live).max(self.least()))
    }

    /// What the program takes itself, of which `resident` bytes were all it had
    /// when this was first asked, `ours` of them the entries'.
    fn base(&self, resident: usize, ours: usize) -> usize {
        *self
            .outside
            .get_or_init(|| resident.saturating_sub(ours + self.loaded))
    }

    /// From now on, keep the process under a ceiling too, between one
    /// [`rebalance`](Self::rebalance) and the next: whoever takes it over has
    /// to [make room](Self::make_room). Only the one cache of a process can:
    /// while there is a second one, it would have to give up its own entries
    /// for the other's.
    fn keep(self: &Arc<Self>) {
        let mut kept = KEPT.lock();
        if CACHES.load(Relaxed) > 1 || std::ptr::eq(kept.as_ptr(), Arc::as_ptr(self)) {
            return;
        }
        *kept = Arc::downgrade(self);
        #[cfg(any(test, feature = "hash-seed"))]
        if self.repeats {
            return;
        }
        if let Some(resident) = heap::resident() {
            let base = self.base(resident, slab::held());
            self.ceiling.store(self.capacity + base, Relaxed);
            self.measure();
        }
    }

    /// Take the process's resident memory as it is now for what the slab and
    /// the large entries are left of the ceiling, and return by how much it is
    /// over (negative while it is under).
    fn measure(&self) -> Option<isize> {
        let ceiling = self.ceiling.load(Relaxed);
        if ceiling == usize::MAX {
            return None;
        }
        if CACHES.load(Relaxed) > 1 {
            slab::set_ceiling(usize::MAX);
            return None;
        }
        let ceiling = ceiling + self.yielded.load(Relaxed);
        let held = slab::held();
        let resident = heap::resident()?;
        slab::set_ceiling(ceiling.saturating_sub(resident.saturating_sub(held)));
        Some(resident as isize - ceiling as isize)
    }

    /// Bring the process back under its ceiling, with some room to spare, and
    /// return once it is: what is free goes back to the kernel, units with
    /// little in them are emptied, and if that is not enough the budget gives
    /// way and entries are evicted now. One thread does the work and the
    /// others wait for it, so that nobody takes memory faster than it is
    /// freed.
    ///
    /// What clients have the server hold for them (values that have arrived in
    /// part, answers they do not read) may come to more than there is to free.
    /// The entries give way down to [some](Self::least) of the capacity, and
    /// from there on the ceiling does, until the next
    /// [`rebalance`](Self::rebalance): nobody is to wait for what will not
    /// happen. So it does if there is no room after [`ROOM_PATIENCE`], as when
    /// somebody stays pinned.
    ///
    /// Must not be called while pinned.
    #[cold]
    #[inline(never)]
    fn make_room(&self) {
        let end = Instant::now() + ROOM_PATIENCE;
        let spare = self.spare() as isize;
        slab::flush_thread_cache();
        // Over the ceiling, and by how much more than the room to spare.
        let short = || {
            let over = self.measure()? + spare;
            (over > 0).then_some(over as usize)
        };
        // What was missing before the last round, what that round was to bring,
        // and how many in a row have not brought half of it.
        let (mut last, mut due, mut tries) = (0usize, 0, 0);
        loop {
            epoch::drain(end);
            if short().is_none() {
                break;
            }
            let _alone = self.clearing.lock();
            let Some(want) = short() else {
                break;
            };
            self.rooms.fetch_add(1, Relaxed);
            large::give_back(want);
            if slab::give_back(want) >= want {
                continue;
            }
            let admitted = self.admitted.load(Relaxed);
            let Some(want) = short() else {
                break;
            };
            tries = match last.saturating_sub(want) < due / 2 {
                true => tries + 1,
                false => 0,
            };
            // With nothing left to free, by as much as there should be to spare.
            // If it only takes long, by no more than it is over already.
            let spent = tries > 0 && self.usage().0 <= self.least();
            if spent || Instant::now() >= end {
                let kept = if spent { 0 } else { spare as usize };
                self.yielded.fetch_add(want.saturating_sub(kept), Relaxed);
                self.measure();
                break;
            }
            last = want;
            due = self.clear(want, tries, admitted);
            epoch::drain(end);
            slab::flush_thread_cache();
            slab::finish();
        }
        slab::eased();
    }

    /// Have up to `want` bytes of the entries' memory come free, and return about
    /// how much that is. `tries` times before it has not brought what it said, and
    /// `admitted` large entries had been when it was found to be missing.
    fn clear(&self, want: usize, tries: usize, admitted: usize) -> usize {
        // Nothing of what is being moved for other reasons: this is to be short.
        slab::finish();
        let most = (self.capacity / MOVES_SHARE).clamp(slab::unit(), 2 * slab::unit());
        // A few units at a time: what is noted about every chunk in them comes
        // to a sixth of theirs if the entries are tiny, and is on top of it all.
        let want = want.min(2 * slab::unit());
        // Room is made by moving entries while much lies free among them. For
        // the rest entries have to go.
        let moved = match tries {
            0 => slab::clear(want, false, most),
            _ => 0,
        };
        let evict = want.saturating_sub(moved);
        let evict = evict.min(self.usage().0.saturating_sub(self.least()));
        // Held until they have gone: a large entry that is admitted has others give
        // way to it, and is not to go for what was missing while it was in their way.
        // If one was since that was found out, the next look is to say what is.
        let alone = self.budgeting.lock();
        let outdated = self.admitted.load(Relaxed) != admitted;
        if evict > 0 && !outdated {
            // The budget was too much, or what goes would be back at once.
            let (used, live) = self.charged();
            let fits = self.fits(used, live).saturating_sub(self.spare());
            if fits < self.budget.load(Relaxed) {
                self.set_budget(fits.max(self.least()));
                self.step.store(self.capacity / STEP_SHARE, Relaxed);
            }
            // First those next in turn, which are worth the least. Small ones may
            // only leave holes in units that stay: if that was not enough, units
            // are emptied, whatever is in them.
            if tries.is_multiple_of(2) {
                self.shrink(evict);
            } else {
                slab::clear(evict, true, most);
            }
        }
        drop(alone);
        // Once, not `relocate`, which goes on with whatever else is worth it:
        // others wait for this.
        self.move_out(|| false);
        match outdated {
            true => moved,
            false => want,
        }
    }

    /// What may be charged to the entries, which come to `used` bytes and `live`
    /// without their slots, with the process under its ceiling, given what
    /// everything else takes now: memory that is in use and not
    /// theirs (values on their way in, and those that have left the cache and
    /// are still being sent, for as long as the client takes to read them), and
    /// what lies free among them. Of that only a usual share counts
    /// ([`IDLE_SHARE`]), and of the slab's memory alone, as large ones have their pages
    /// to themselves: if it is more, entries have just left, and it is on its way back. Less what [`rebalance`](Self::rebalance) has found to be needed
    /// for what comes and goes, and a little ([`MARGIN`]): with the budget right
    /// at the ceiling, a full cache passes it all the time, and
    /// [making room](Self::make_room) costs hits.
    fn fits(&self, used: usize, live: usize) -> usize {
        let ceiling = slab::ceiling();
        if ceiling == usize::MAX {
            return ceiling;
        }
        let (held, slab) = (slab::held(), slab::usage());
        let idle = (slab.free + slab.pool + large::warm()).min(held);
        let others = (held - idle).saturating_sub(live);
        let idle = idle.min(held / IDLE_SHARE);
        let margin = MARGIN.min(self.capacity / 64);
        let taken = others + idle + self.grown.load(Relaxed) + margin;
        (ceiling + (used - live)).saturating_sub(taken)
    }

    /// What making room leaves the entries, whatever it is made for. Not only a
    /// share: threads and connections take a few MiB themselves once there are
    /// some, which may be all that a small cache has.
    fn least(&self) -> usize {
        (self.capacity / LEAST_SHARE).max((self.capacity / 2).min(LEAST_BYTES))
    }

    /// The room that [`make_room`](Self::make_room) leaves under the ceiling.
    fn spare(&self) -> usize {
        (self.capacity / 64).clamp((self.capacity / 32).min(1 << 20), 8 << 20)
    }

    /// Evict about `bytes` of the entries that are next in turn.
    fn shrink(&self, bytes: usize) {
        let wide = self.common.wide();
        for s in self.common.round().map(|i| &self.shards[i]) {
            // What it was charged at first: an entry that is charged to all
            // shards does for all of them once one has evicted it.
            let was = s.usage().0 + wide.saturating_sub(self.common.wide());
            let to = was.saturating_sub(bytes / self.shards.len());
            self.evict(s, to);
        }
    }

    /// Have the shards share `budget`. With [`budgeting`](Self::budgeting) held, once
    /// others may write.
    fn set_budget(&self, budget: usize) {
        self.budget.store(budget, Relaxed);
        self.common.set_slice(budget / self.shards.len());
        self.shards.iter().for_each(Shard::refit);
        // Each shard gets there as it is written to. But where those charged to
        // all leave no room, a write to a shard with none of them cannot make any.
        if self.common.overflows() {
            self.share_out(0);
        }
    }

    /// The bytes charged to the shards' entries, and those of their own
    /// allocations among them (all but their index and queue slots).
    fn usage(&self) -> (usize, usize) {
        self.shards.iter().fold((0, 0), |(u, l), s| {
            let (used, live) = s.usage();
            (u + used, l + live)
        })
    }

    /// [`usage`](Self::usage), and what is [about to be](Self::arriving) part of it.
    fn charged(&self) -> (usize, usize) {
        // Before the shards' own: one that is stored in between is counted twice, and
        // not left out, so the budget is not too low for it.
        let arriving = self.arriving.load(Acquire);
        let (used, live) = self.usage();
        (used + arriving, live + arriving)
    }

    /// Give back to the slab's pool the spans [`relocate`](Self::relocate)
    /// has emptied, once what it retired has been freed.
    pub fn settle(&self) {
        slab::settle();
    }

    /// Move the entries still in evacuating slab spans out of them, so the
    /// spans can go back to the pool (`slab::maintain` picks them).
    /// Returns how many moved.
    ///
    /// The slab has a few spans emptied at a time, so this frees what has
    /// moved, gives those spans back ([`settle`](Self::settle)) and goes on
    /// with the next. A thread that is pinned meanwhile puts an end to that:
    /// what it may be reading is freed by a later call.
    pub fn relocate(&self) -> usize {
        let mut moved = 0;
        loop {
            // Copies take memory before the originals give theirs back: not
            // while there is none.
            let n = self.move_out(slab::pressed);
            moved += n;
            if n > 0 {
                // Retired in one epoch, freed two later.
                for _ in 0..2 {
                    epoch::pin().flush();
                }
                slab::flush_thread_cache();
            }
            if slab::pressed() || !slab::settle() {
                return moved;
            }
        }
    }

    /// If the slab is taking more memory while much of what it has lies idle,
    /// do something about it now ([`relocate`](Self::relocate)) rather than
    /// at the next [`rebalance`](Self::rebalance). The background thread is
    /// woken for it. Returns whether it was due.
    pub fn tidy(&self) -> bool {
        let due = slab::trim_due();
        if due {
            slab::trim();
            self.relocate();
        }
        due
    }

    /// Move the entries out of the spans evacuating now, until `stop` says so.
    fn move_out(&self, stop: impl Fn() -> bool) -> usize {
        slab::with_evacuating(|chunks| {
            let mut moved = 0;
            // A pin does not outlast a few hundred chunks: what moving
            // them retires is freed, and their spans emptied, as it goes.
            for chunks in chunks.chunks(256) {
                if stop() {
                    break;
                }
                let guard = epoch::pin();
                let now = self.now();
                let mut retired = Retired::default();
                for (i, &p) in chunks.iter().enumerate() {
                    // Nothing of a chunk is in the CPU's cache: ask for the
                    // header, and once it is there for what leads to it.
                    if let Some(&next) = chunks.get(i + 8) {
                        table::prefetch_addr(next as *const u8);
                    }
                    if let Some(&next) = chunks.get(i + 4) {
                        // SAFETY: `next` starts a chunk of an evacuating span.
                        let hash = unsafe { shard::Entry::hash_at(next) };
                        self.shard_of(hash).prefetch(hash, &guard);
                    }
                    // SAFETY: `p` starts a chunk of an evacuating span.
                    let hash = unsafe { shard::Entry::hash_at(p) };
                    let r = self.shard_of(hash).relocate(hash, p, now, &guard);
                    moved += (r.small + r.large) as usize;
                    retired += r;
                }
                collect(&guard, retired);
                guard.flush();
            }
            moved
        })
    }

    /// Move every shard's index resize along by a few hundred buckets, and
    /// the closing of the holes in its queues by as many slots, in one short
    /// hold of its mutex each, skipping a shard whose mutex is taken. Returns
    /// whether either is still under way somewhere. Writes move a resize along
    /// themselves, and deletes the holes; this finishes what they have stopped
    /// moving.
    pub fn migrate(&self) -> bool {
        let guard = epoch::pin();
        let mut busy = false;
        for shard in &self.shards {
            busy |= shard.migrate(MIGRATE_CHUNK, &guard);
        }
        busy
    }

    /// A [`Crawler`] for this cache, with every shard due at once.
    fn crawler(&self) -> Crawler {
        Crawler {
            sched: vec![Sched::default(); self.shards.len()].into_boxed_slice(),
        }
    }
}

/// GETs of warmed keys, one after another and with no write by the same
/// caller between them: each is what [`Cache::get_warm`] would be, but the
/// clock is read once for all, and they are counted together when this is
/// dropped.
pub struct Reads<'g> {
    now: Now<'g>,
    guard: &'g epoch::Guard,
    asked: u64,
    hits: u64,
}

impl<'g> Reads<'g> {
    #[inline(always)]
    pub fn get(&mut self, w: &Warm<'g>) -> Option<EntryRef<'g>> {
        let cache = self.now.cache;
        debug_assert_eq!(w.hash, cache.locate(w.key).1, "warmed by another cache");
        let e = cache.end(w, &mut self.now, self.guard);
        self.asked += 1;
        self.hits += u64::from(e.is_some());
        e
    }
}

impl Drop for Reads<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        let counters = &self.now.cache.counters;
        counters.gets(self.guard, self.hits, self.asked - self.hits);
    }
}

/// What the slab and the large entries have resident.
fn ours() -> usize {
    slab::usage().mapped + large::in_use() + large::warm()
}

/// What the entries of a new cache of `capacity` bytes may come to, as the
/// first [`Cache::rebalance`] finds it.
fn first_budget(capacity: usize) -> usize {
    capacity - capacity / 16
}

/// The clock for one call: read when first needed, then reused, so a call
/// that meets no deadline never reads it.
struct Now<'c> {
    cache: &'c Cache,
    ms: u64,
}

impl<'c> Now<'c> {
    #[inline(always)]
    fn new(cache: &'c Cache) -> Self {
        Self { cache, ms: 0 }
    }

    #[inline(always)]
    fn get(&mut self) -> u64 {
        if self.ms == 0 {
            self.ms = self.cache.now();
        }
        self.ms
    }
}

/// What one call has [admitted](Cache::admit) and not stored yet.
struct Arriving<'c> {
    cache: &'c Cache,
    cost: usize,
}

impl<'c> Arriving<'c> {
    #[inline(always)]
    fn new(cache: &'c Cache) -> Self {
        Self { cache, cost: 0 }
    }

    fn add(&mut self, cost: usize) {
        self.cost += cost;
        self.cache.arriving.fetch_add(cost, Relaxed);
    }
}

impl Drop for Arriving<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        if self.cost != 0 {
            // After the shard was charged, for who reads this first.
            self.cache.arriving.fetch_sub(self.cost, Release);
        }
    }
}

/// Buckets of an index resize the background thread moves in one hold of
/// a shard's mutex: some 25 us, a miss per entry overlapped with the next.
const MIGRATE_CHUNK: usize = 256;

/// Queue slots one crawler step looks at in a shard, under its mutex: a
/// few microseconds of holding it.
const CRAWL_CHUNK: usize = 256;
/// Bounds on the wait between two passes over a shard. A pass that finds
/// many expired entries halves the wait, one that finds few doubles it.
const CRAWL_MIN_WAIT: u64 = 1_000;
const CRAWL_MAX_WAIT: u64 = 60_000;
/// How long the crawler thread works at a wakeup while a pass or a resize
/// is under way, a step at a time (each a short hold of a shard's mutex),
/// and how long it then sleeps; and how long it sleeps when neither is.
/// A tenth of a CPU in bursts every 10 ms rather than a step every
/// millisecond: the thread shares the workers' CPUs, and most of what a
/// wakeup a millisecond cost was the wakeup (round 41). Less than a tenth
/// falls behind a cache of millions of short-lived entries.
const CRAWL_BUDGET: Duration = Duration::from_millis(1);
const CRAWL_PAUSE: Duration = Duration::from_millis(10);
const CRAWL_IDLE: Duration = Duration::from_millis(100);
/// How often the crawler thread fits the slab into the budget
/// ([`Cache::rebalance`]).
const REBALANCE_EVERY: Duration = Duration::from_millis(250);
/// The share of the large entries' bytes that may stay resident after
/// their entries are gone, for the large entries that follow (1/64): what
/// that saves in page faults costs that much of the capacity.
const WARM_SHARE: usize = 64;

/// How long one write may be held up to make room for it, at most.
const ROOM_PATIENCE: Duration = Duration::from_millis(50);
/// How far below the ceiling the budget is kept, but no more than 1/64 of the
/// capacity.
const MARGIN: usize = 1 << 20;
/// The share of the slab's memory that may lie free among the entries as a matter of
/// course (1/8).
const IDLE_SHARE: usize = 8;
/// The share of the capacity that may be kept free for what comes and goes
/// (1/16).
const CUT_SHARE: usize = 16;
/// What making room leaves the entries of the capacity at least (1/64), and in
/// bytes, though no more than half of it.
const LEAST_SHARE: usize = 64;
const LEAST_BYTES: usize = 2 << 20;
/// The share of the capacity that may be moved in one go to make room (1/64),
/// but no more than two units: up to that much more is resident meanwhile.
const MOVES_SHARE: usize = 64;
/// The share of the capacity the budget goes up by in one step (1/64), and the
/// most that comes to as the steps grow (1/8).
const STEP_SHARE: usize = 64;
const STEP_MAX_SHARE: usize = 8;
/// Entries evicted in one hold of a shard's mutex to make room.
const SHRINK_CHUNK: usize = 256;

/// The cache whose memory is kept under the ceiling, while it is the only one:
/// the last that was that and had a [crawler](spawn_crawler).
static KEPT: Mutex<Weak<Cache>> = Mutex::new(Weak::new());

/// Look at how much memory the process has resident, and note if that is over
/// what the [kept](spawn_crawler) cache's capacity allows, for [`pressed`] to
/// tell. A microsecond or two: for a server to call every few milliseconds
/// while it is busy, since its own buffers are not counted as they grow.
pub fn measure() {
    let kept = KEPT.lock().upgrade();
    if let Some(cache) = kept {
        cache.measure();
    }
}

/// Whether the process has more memory resident than the kept cache's capacity
/// allows, and [`make_room`] is due. One load of a flag.
#[inline(always)]
pub fn pressed() -> bool {
    slab::pressed()
}

/// Bring the process back under what the [kept](spawn_crawler) cache's
/// capacity allows, and return once it is. For a thread that serves many
/// requests under one [pin](epoch::pin), which must let go of it first: the
/// cache's own calls do this for a thread that is not pinned.
pub fn make_room() {
    if epoch::pinned() {
        return;
    }
    let kept = KEPT.lock().upgrade();
    match kept {
        Some(cache) => cache.make_room(),
        None => slab::set_ceiling(usize::MAX),
    }
}

/// The schedule of the background walk that reclaims expired entries
/// nobody reads (see [`spawn_crawler`]). How often a shard is walked
/// follows how much each pass finds.
struct Crawler {
    sched: Box<[Sched]>,
}

/// One shard's place in the crawl.
#[derive(Clone, Copy, Debug)]
struct Sched {
    /// Clock reading at which the next pass may start.
    due: u64,
    /// Wait between the end of a pass and the start of the next one.
    wait: u64,
    /// Slots looked at and entries reclaimed so far in this pass.
    scanned: usize,
    expired: usize,
}

impl Default for Sched {
    fn default() -> Self {
        Self {
            due: 0,
            wait: CRAWL_MIN_WAIT,
            scanned: 0,
            expired: 0,
        }
    }
}

impl Crawler {
    /// One step: a chunk of every shard whose pass is due. Returns whether
    /// a pass is still under way, i.e. whether to step again soon.
    fn step(&mut self, cache: &Cache) -> bool {
        let now = cache.now();
        let guard = epoch::pin();
        let mut retired = Retired::default();
        let mut busy = false;
        for (shard, s) in cache.shards.iter().zip(self.sched.iter_mut()) {
            if now < s.due || !shard.has_ttl() {
                continue;
            }
            let c = shard.crawl(CRAWL_CHUNK, now, &guard);
            retired += c.retired;
            s.scanned += c.scanned;
            s.expired += c.expired;
            if !c.done {
                busy = true;
                continue;
            }
            // At least one in eight expired: there is more to find, sooner.
            s.wait = if s.expired > 0 && s.expired * 8 >= s.scanned {
                (s.wait / 2).max(CRAWL_MIN_WAIT)
            } else {
                (s.wait * 2).min(CRAWL_MAX_WAIT)
            };
            s.due = now + s.wait;
            s.scanned = 0;
            s.expired = 0;
        }
        collect(&guard, retired);
        busy
    }
}

/// Start the crawler for `cache` on a thread of its own; it stops once the
/// cache is dropped. The crawler finds expired entries that nobody reads:
/// it walks each shard's queues a chunk at a time, so a shard's mutex is
/// never held for long, and reclaims what has expired. Shards that never
/// held an entry with a TTL are never visited, so a cache that does not use
/// TTLs pays nothing for it.
///
/// The same thread fits the cache's memory into its capacity every
/// quarter of a second ([`Cache::rebalance`]), moves entries out of the
/// slab spans that are being emptied ([`Cache::relocate`]), at once when the
/// slab wakes it for that ([`Cache::tidy`]), and finishes index resizes and the
/// closing of queues' holes that writes have stopped moving
/// ([`Cache::migrate`]).
///
/// From here on the process is also kept within the capacity between those
/// quarters of a second: what `cache` writes waits, if need be, for room to be
/// made ([`make_room`]). That is for the only cache of a process: while there is
/// a second one, neither does it.
pub fn spawn_crawler(cache: &Arc<Cache>) -> std::io::Result<std::thread::JoinHandle<()>> {
    let weak = Arc::downgrade(cache);
    cache.keep();
    let mut crawler = cache.crawler();
    std::thread::Builder::new()
        .name("oxicache-crawler".into())
        .spawn(move || {
            let mut tick = Instant::now();
            slab::keep_awake();
            loop {
                let busy = match weak.upgrade() {
                    Some(cache) => {
                        if tick.elapsed() >= REBALANCE_EVERY {
                            tick = Instant::now();
                            // Others may have gone since.
                            cache.keep();
                            cache.rebalance();
                        }
                        // Those who write see to it themselves, but what else
                        // grows may go on when nobody does.
                        if slab::pressed() {
                            cache.make_room();
                        }
                        cache.relocate();
                        let start = Instant::now();
                        let busy = loop {
                            let busy = cache.migrate() | crawler.step(&cache);
                            if !busy || start.elapsed() >= CRAWL_BUDGET {
                                break busy;
                            }
                        };
                        epoch::pin().flush();
                        // This thread frees what moving entries retires and
                        // never allocates from its cache.
                        slab::flush_thread_cache();
                        slab::settle();
                        busy
                    }
                    None => return,
                };
                // Woken early only to tidy up; the rest keeps its own pace.
                let until = Instant::now() + if busy { CRAWL_PAUSE } else { CRAWL_IDLE };
                while let Some(left) = until.checked_duration_since(Instant::now()) {
                    std::thread::park_timeout(left);
                    if slab::trim_due() {
                        let Some(cache) = weak.upgrade() else { return };
                        cache.tidy();
                    }
                }
            }
        })
}

/// Large entries a thread may retire between flushes; under the
/// collector's own cap on an unflushed bag.
const FLUSH_ENTRIES: u32 = 256;
/// Bytes of large entries a thread may retire between flushes, so a few
/// huge values do not sit in a bag for hundreds of requests.
const FLUSH_BYTES: usize = 128 << 10;

/// Small entries a thread may retire between flushes.
const FLUSH_SMALL: u32 = 16;

thread_local! {
    /// What this thread has retired since its last flush.
    static RETIRED: Cell<Retired> = const {
        Cell::new(Retired { small: 0, large: 0, large_bytes: 0, wide: 0 })
    };
}

/// Seal this thread's retired entries and free those of its earlier
/// flushes that no reader can still hold (see [`epoch`]). Without flushing,
/// retired entries wait for the collector's cap on a bag.
///
/// A flush reads the global epoch, scans every thread's slot and may move
/// the epoch on: well under the rest of a write, but each one is a scan of
/// lines other threads write, so retirements are batched. Small entries flush
/// every [`FLUSH_SMALL`]: few enough that their chunks are still in the
/// cache when the next allocations reuse them (an overwrite takes 381 ns
/// against 496 ns flushing each time, an evicting write 484 against 613).
/// Large values are copied with streaming stores and gain nothing from warm
/// chunks, so they wait for [`FLUSH_ENTRIES`] or [`FLUSH_BYTES`].
#[inline]
fn collect(guard: &epoch::Guard, retired: Retired) {
    if retired.small + retired.large == 0 {
        return;
    }
    let mut all = RETIRED.get();
    all += retired;
    RETIRED.set(all);
    if all.small >= FLUSH_SMALL || all.large >= FLUSH_ENTRIES || all.large_bytes >= FLUSH_BYTES {
        RETIRED.set(Retired::default());
        guard.flush();
        slab::yield_thread_cache();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::MAX_DEADLINE;

    /// A value written into a `Vacant` a part at a time is stored as
    /// `set_ex` would store it, replacing what was there; one dropped
    /// unfilled stores nothing, and one too large for the cache is refused
    /// up front.
    #[test]
    fn a_vacant_entry_is_stored_once_filled() {
        let c = Cache::for_tests(1 << 20, 1);
        c.set(b"k", b"old").unwrap();
        let value: Vec<u8> = (0..5000u32).map(|i| i as u8).collect();
        let mut v = c.vacant(b"k", value.len(), 0).unwrap();
        assert_eq!(v.key(), b"k");
        for part in value.chunks(1234) {
            v.extend(part);
        }
        assert_eq!(v.remaining(), 0);
        assert_eq!(
            c.get(b"k").unwrap().value(),
            b"old",
            "not stored before insert"
        );
        c.insert(v).unwrap();
        assert_eq!(c.get(b"k").unwrap().value(), &value[..]);

        let mut v = c.vacant(b"t", 3, 1_000).unwrap();
        v.extend(b"abc");
        c.insert(v).unwrap();
        assert_eq!(c.get(b"t").unwrap().value(), b"abc");
        c.advance(1_001);
        assert!(c.get(b"t").is_none(), "the TTL holds");

        let mut v = c.vacant(b"gone", 10, 0).unwrap();
        v.extend(b"half");
        drop(v);
        assert!(c.get(b"gone").is_none());
        assert!(c.vacant(b"huge", 2 << 20, 0).is_err());
    }

    #[test]
    #[should_panic(expected = "not all written")]
    fn a_vacant_entry_is_not_stored_unfilled() {
        let c = Cache::for_tests(1 << 20, 1);
        let mut v = c.vacant(b"k", 4, 0).unwrap();
        v.extend(b"ab");
        c.insert(v).unwrap();
    }

    /// What a cache takes does not change: a value there was space for when it was
    /// announced is stored, whatever the budget came to meanwhile. One of another
    /// cache's is refused if it is too large for this one, and what its key held
    /// is gone.
    #[test]
    fn a_vacant_entry_that_fit_still_does() {
        let c = Cache::for_tests(8 << 20, 1);
        let big = vec![7u8; (8 << 20) - (64 << 10)];
        let mut v = c.vacant(b"big", big.len(), 0).unwrap();
        for i in 0..1_000u32 {
            c.set(&i.to_be_bytes(), b"v").unwrap();
        }
        c.rebalance();
        v.extend(&big);
        c.insert(v).unwrap();
        assert_eq!(c.get(b"big").unwrap().value(), &big[..]);

        let len = c.len();
        let mut v = Cache::for_tests(16 << 20, 1)
            .vacant(b"big", 9 << 20, 0)
            .unwrap();
        v.extend(&vec![1; 9 << 20]);
        let err = c.insert(v).unwrap_err();
        assert!(err.cost > err.capacity, "{err}");
        assert!(c.get(b"big").is_none());
        assert_eq!(c.len(), len - 1, "nothing evicted");
    }

    /// A `Vacant` made by one cache and stored in another is filed under
    /// the storing cache's hash of its key: found, replaced and deleted
    /// like any entry of its own.
    #[test]
    fn a_vacant_entry_from_another_cache_is_stored_as_its_own() {
        let a = Cache::for_tests(1 << 20, 4);
        let b = Cache::for_tests(1 << 20, 4);
        let mut v = a.vacant(b"key", 3, 0).unwrap();
        v.extend(b"abc");
        b.insert(v).unwrap();
        assert_eq!(b.get(b"key").unwrap().value(), b"abc");
        b.set(b"key", b"xyz").unwrap();
        assert_eq!(b.len(), 1, "replaced, not stored twice");
        assert!(b.del(b"key"));
        assert_eq!((b.len(), b.used_bytes()), (0, 0));
        assert!(a.is_empty());
    }

    /// Run `test`, the body of the test called `name`, in a process of its
    /// own. The slab and the epoch are the process's: beside others, a test
    /// of what the slab does with freed entries waits for every pin another
    /// test holds, and moves the entries of other tests' caches.
    fn alone(name: &str, test: impl FnOnce()) {
        const CHILD: &str = "OXICACHE_TEST_ALONE";
        // Miri starts no processes.
        if cfg!(miri) || std::env::var_os(CHILD).is_some() {
            return test();
        }
        let run = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("tests::{name}")])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&run.stdout);
        assert!(
            run.status.success() && out.contains("1 passed"),
            "{out}{}",
            String::from_utf8_lossy(&run.stderr)
        );
    }

    /// What the background thread does to empty spans: move entries out of
    /// them, free what that retired and give the spans back.
    fn empty_spans(c: &Cache) {
        c.relocate();
        epoch::pin().flush();
        slab::flush_thread_cache();
        c.settle();
    }

    /// Delete nine entries in ten, then let the slab act while a reader
    /// checks the tenths that stay: they are moved out of the spans the
    /// slab evacuates, intact and readable all the while. Returns how many
    /// are somewhere else than they were, whichever call moved them.
    fn thin_out_and_compact(len: usize, entries: u32) -> usize {
        let value = move |i: u32| -> Vec<u8> { (0..len as u32).map(|j| (i ^ j) as u8).collect() };
        let c = Arc::new(Cache::for_tests(256 << 20, 4));
        for i in 0..entries {
            c.set(&i.to_be_bytes(), &value(i)).unwrap();
        }
        for i in 0..entries {
            if i % 10 != 0 {
                assert!(c.del(&i.to_be_bytes()));
            }
        }
        let places = || -> Vec<usize> {
            (0..entries)
                .step_by(10)
                .map(|i| c.get(&i.to_be_bytes()).unwrap().value().as_ptr() as usize)
                .collect()
        };
        let before = places();
        let moved = || {
            let now = places();
            before.iter().zip(&now).filter(|(a, b)| a != b).count()
        };
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let (c, stop) = (c.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Relaxed) {
                    for i in (0..entries).step_by(10) {
                        let e = c.get(&i.to_be_bytes()).expect("kept keys stay");
                        assert_eq!(e.value(), &value(i)[..]);
                    }
                }
            })
        };
        // Deleted entries are freed once the reader lets the epoch move on;
        // keep at it until the slab has acted.
        for _ in 0..500 {
            c.rebalance();
            empty_spans(&c);
            if slab::usage().evacuating == 0 && moved() > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Relaxed);
        reader.join().unwrap();
        for i in (0..entries).step_by(10) {
            assert_eq!(c.get(&i.to_be_bytes()).unwrap().value(), &value(i)[..]);
        }
        assert_eq!(c.len(), entries as usize / 10);
        let (used, live) = c.usage();
        assert_eq!(used, c.used_bytes());
        assert!(live < used);
        moved()
    }

    /// What a cache takes is up to its capacity: not a matter of how many shards it
    /// has, nor of what the budget has come to.
    #[test]
    fn a_value_as_large_as_the_cache_is_taken_by_any_number_of_shards() {
        const CAP: usize = 32 << 20;
        let most = vec![7u8; CAP - (8 << 10)];
        let small = |c: &Cache| {
            for i in 0..20_000u32 {
                c.set(&i.to_be_bytes(), &[1; 100]).unwrap();
            }
        };
        for shards in [1, 2, 4, 16, 64, 256] {
            let c = Cache::for_tests(CAP, shards);
            let takes = |key: &[u8]| {
                c.set(key, &most).unwrap();
                assert_eq!(c.get(key).unwrap().value(), &most[..], "{shards}");
                c.vacant(key, most.len(), 0).unwrap();
                let err = c.set(b"more", &vec![0; CAP]).unwrap_err();
                assert_eq!(err.capacity, CAP);
            };
            small(&c);
            takes(b"new");
            for i in 0..5 {
                takes(&[i]);
                assert!(c.used_bytes() <= CAP, "{} of {shards}", c.used_bytes());
            }
            c.rebalance();
            takes(b"after a rebalance");
            // Less than the value takes: only while room is made for something
            // else, and it is stored all the same.
            c.set_budget(c.least());
            small(&c);
            takes(b"with little left");
            // The next to be stored has it go.
            c.set(b"next", &vec![0; 1 << 20]).unwrap();
            assert!(c.get(b"with little left").is_none());
            check_wide(&c);
        }
    }

    /// A value there is memory for stays, though it takes nearly all there is, the
    /// budget was lowered for it on its way in, and much is kept back for what comes
    /// and goes. What it leaves goes to small ones, for which it is not evicted.
    #[test]
    fn a_value_of_nearly_all_the_cache_stays() {
        alone("a_value_of_nearly_all_the_cache_stays", || {
            let value = vec![7u8; 58 << 20];
            for shards in [1, 4, 64] {
                let c = Cache::for_tests(64 << 20, shards);
                let small = |i: u32| {
                    for j in 0..500 {
                        c.set(&(i * 500 + j).to_be_bytes(), &[1; 100]).unwrap();
                    }
                };
                small(0);
                let mut v = c.vacant(b"big", value.len(), 0).unwrap();
                v.extend(&value);
                c.set_budget(c.least());
                c.grown.store(32 << 20, Relaxed);
                small(1);
                c.insert(v).unwrap();
                for i in 2..30 {
                    small(i);
                    assert!(c.get(b"big").is_some(), "{i} of {shards}");
                    c.rebalance();
                }
                assert_eq!(c.get(b"big").unwrap().value(), &value[..]);
                assert!(c.len() > 10_000, "{} of {shards}", c.len());
                assert!(c.used_bytes() <= 64 << 20, "{}", c.used_bytes());
                check_wide(&c);
                drop(c);
                epoch::pin().flush();
                slab::flush_thread_cache();
            }
        });
    }

    /// Whoever sets the budget between the look at what there is for a large value and
    /// its being stored does not lower it again: its memory is the entries' by then.
    #[test]
    fn the_budget_raised_for_a_value_stays_until_it_is_stored() {
        alone(
            "the_budget_raised_for_a_value_stays_until_it_is_stored",
            || {
                let c = Cache::for_tests(64 << 20, 4);
                let mut v = c.vacant(b"big", 58 << 20, 0).unwrap();
                v.extend(&vec![7u8; 58 << 20]);
                c.set_budget(c.least());
                let cost = shard::cost_of(3, 58 << 20);
                let mut arriving = Arriving::new(&c);
                c.admit(cost, &mut arriving);
                for _ in 0..5 {
                    c.rebalance();
                    let budget = c.budget.load(Relaxed);
                    assert!(budget >= cost, "{budget} for {cost}");
                }
                // Nor does anything go for what was missing before it was admitted.
                let evictions = || c.stats().evictions;
                for i in 0..40_000u32 {
                    c.set(&i.to_be_bytes(), &[1; 100]).unwrap();
                }
                let before = evictions();
                assert!(c.usage().0 > c.least() + (1 << 20));
                c.clear(1 << 20, 2, 0);
                assert_eq!(evictions(), before);
                c.clear(1 << 20, 2, c.admitted.load(Relaxed));
                assert!(evictions() > before);
                drop(arriving);
                assert_eq!(c.arriving.load(Relaxed), 0);
                c.rebalance();
                assert!(c.budget.load(Relaxed) < cost, "it was never stored");
            },
        );
    }

    /// The sums of what the shards are charged are those of their entries, and
    /// all have the same idea of the entries charged to them all. Nobody may be
    /// writing.
    fn check_wide(c: &Cache) {
        let of_all = c.shards.iter().map(Shard::check_charged);
        let (wide, unread) = of_all.fold((0, 0), |(w, u), s| (w + s.0, u + s.1));
        assert_eq!((c.common.wide(), c.common.unread().0), (wide, unread));
    }

    /// An entry much larger than a shard's slice costs all shards the same, and
    /// no more of the small ones than it takes the place of. Once it is gone they
    /// have it all back.
    #[test]
    fn a_wide_entry_costs_every_shard_the_same() {
        const CAP: usize = 64 << 20;
        let c = Cache::for_tests(CAP, 16);
        let fill = |from: u32| {
            for i in from..from + 600_000 {
                c.set(&i.to_be_bytes(), &[1; 100]).unwrap();
            }
        };
        let lens = || -> Vec<usize> { c.shards.iter().map(Shard::len).collect() };
        fill(0);
        let before = lens();
        // Five slices.
        let value = vec![7u8; 20 << 20];
        c.set(b"wide", &value).unwrap();
        assert_eq!(c.get(b"wide").unwrap().value(), &value[..]);
        assert!(c.used_bytes() <= CAP, "{}", c.used_bytes());
        for (was, is) in before.iter().zip(lens()) {
            let left = is as f64 / *was as f64;
            // 44 of 64 MiB.
            assert!((0.67..0.71).contains(&left), "{was} to {is}");
        }
        check_wide(&c);

        // Replaced, it takes nothing more.
        let before = lens();
        c.set(b"wide", &value).unwrap();
        assert_eq!(lens(), before);
        // Deleted, its place goes to small ones again, in every shard.
        assert!(c.del(b"wide"));
        assert_eq!(c.common.wide(), 0);
        fill(1_000_000);
        for s in &c.shards {
            assert!(s.used_bytes() > CAP / 16 - 1_000, "{}", s.used_bytes());
        }
        check_wide(&c);
    }

    /// Entries charged to all shards leave as others do once nobody reads them,
    /// and stay while somebody does.
    #[test]
    fn wide_entries_leave_in_their_turn() {
        let c = Cache::for_tests(64 << 20, 16);
        let value = vec![7u8; 6 << 20];
        c.set(b"read", &value).unwrap();
        for i in 0..5u8 {
            c.set(&[i], &value).unwrap();
        }
        for i in 0..2_000_000u32 {
            c.set(&i.to_be_bytes(), &[1; 100]).unwrap();
            if i % 1_000 == 0 {
                c.get(b"read").expect("read all the time");
            }
        }
        for i in 0..5u8 {
            assert!(c.get(&[i]).is_none(), "{i} was never read");
        }
        check_wide(&c);
    }

    /// While others hold most of the memory, a value that would take much of what is
    /// left to the entries goes again at once: what it replaced is gone, and the
    /// others stay. A smaller one stays, and so does one that is much of the capacity,
    /// for which the budget is raised.
    #[test]
    fn a_large_value_goes_first_while_others_hold_the_memory() {
        let c = Cache::for_tests(16 << 20, 4);
        let value = vec![7u8; 1 << 20];
        c.set_budget(c.least());
        let small = || (0..2_000u32).filter(|i| c.get(&i.to_be_bytes()).is_some());
        for i in 0..2_000u32 {
            c.set(&i.to_be_bytes(), &[1; 100]).unwrap();
        }
        let evictions = || c.stats().evictions;
        let before = evictions();
        let all: [&dyn Fn(); 3] = [
            &|| c.set(b"k", &value).unwrap(),
            &|| c.set_many([(&b"k"[..], &value[..], 0u64)]).unwrap(),
            &|| {
                let mut v = c.vacant(b"k", value.len(), 0).unwrap();
                v.extend(&value);
                c.insert(v).unwrap();
            },
        ];
        for set in all {
            c.set(b"k", b"old").unwrap();
            set();
            assert!(c.get(b"k").is_none());
            check_wide(&c);
        }
        assert_eq!(evictions() - before, 3);
        assert_eq!((small().count(), c.common.wide()), (2_000, 0));

        c.set(b"k", &value[..400 << 10]).unwrap();
        assert!(c.get(b"k").is_some());
        let much = vec![7u8; 3 << 20];
        c.set(b"much", &much).unwrap();
        assert!(c.get(b"much").is_some());
        check_wide(&c);

        // They are done with it.
        c.set_budget(first_budget(16 << 20));
        c.set(b"k", &value).unwrap();
        assert!(c.get(b"k").is_some());
        assert!(c.get(b"much").is_some());
        assert_eq!(small().count(), 2_000);
    }

    /// Large values that nobody reads take the place of each other, not of small
    /// ones that are read all the time. If they start being asked for again they
    /// are kept once more.
    #[test]
    #[cfg_attr(miri, ignore = "too many entries")]
    fn large_values_nobody_reads_give_way_to_each_other() {
        const CAP: usize = 16 << 20;
        // Of less than a slice's eighth, which one shard is charged for, and of more.
        for (shards, len) in [(1, 256 << 10), (4, 256 << 10), (4, 1 << 20), (16, 1 << 20)] {
            let c = Cache::for_tests(CAP, shards);
            let limit = || c.common.unread().1;
            let large = vec![7u8; len];
            let get_or_set = |key: &[u8], value: &[u8]| {
                let hit = c.get(key).is_some();
                if !hit {
                    c.set(key, value).unwrap();
                }
                hit
            };
            // Nearly half of the budget.
            let small = || {
                let hits = (0..50_000u32).filter(|i| get_or_set(&i.to_be_bytes(), &[1; 100]));
                hits.count() as f64 / 50_000.0
            };
            small();
            let at_first = limit();
            let mut kept = 0.0;
            // Most seeds have the limit down after 360, all of them after 480.
            for i in 0..600u64 {
                assert!(!get_or_set(&i.to_be_bytes(), &large));
                if i % 60 == 59 {
                    kept = small();
                }
            }
            assert!(kept > 0.98, "{kept} of the small ones with {shards} shards");
            assert!(limit() < at_first / 8, "{} with {shards} shards", limit());
            check_wide(&c);

            // More than fits besides them, over and over: they come back, so it is
            // for some of the small ones to go.
            let (low, few) = (limit(), (12 << 20) / len as u64);
            for i in 0..30 * few {
                get_or_set(&(i % few).to_le_bytes(), &large);
                if i % 60 == 59 {
                    small();
                }
            }
            assert!(
                limit() > 4 * low,
                "{low} to {} with {shards} shards",
                limit()
            );
            check_wide(&c);
            c.shrink(usize::MAX);
            assert_eq!(c.common.unread().0, 0);
        }
    }

    /// Whatever is done with entries of every size, the budget holds after each
    /// write, and what the shards are charged adds up.
    #[test]
    fn wide_entries_are_accounted_for() {
        const CAP: usize = 2 << 20;
        for (shards, seed) in [(2, 1), (4, 2), (8, 3), (32, 4)] {
            let c = Cache::for_tests(CAP, shards);
            let mut x = seed;
            let mut next = |n: u64| {
                x = spread(x ^ x >> 29, 1);
                x % n
            };
            let buf = vec![7u8; CAP];
            for i in 0..if cfg!(miri) { 300 } else { 30_000 } {
                let key = next(200).to_be_bytes();
                // Every length from none to the most there is, short ones more
                // often.
                let bits = 4 + next(17);
                let len = next(1 << bits) as usize;
                let value = &buf[..len.min(CAP - 8192)];
                match next(20) {
                    0..9 => c.set_ex(&key, value, next(3) * 50).unwrap(),
                    9 => drop(c.add(&key, value, 0).unwrap()),
                    10 => {
                        let other = next(200).to_be_bytes();
                        let batch = [(&key[..], value, 0u64), (&other[..], &buf[..9], 0)];
                        c.set_many(batch).unwrap();
                    }
                    11 => {
                        let mut v = c.vacant(&key, value.len(), 0).unwrap();
                        v.extend(value);
                        c.insert(v).unwrap();
                    }
                    12 => {
                        // A counter's key may be long enough for it, too.
                        let key = &buf[..next(200 << 10) as usize];
                        c.incr(key, 1, 0).unwrap();
                    }
                    13 => drop(c.del(&key)),
                    14 => drop(c.getdel(&key)),
                    15 => drop(c.expire(&key, 1 + next(100))),
                    16 => c.advance(next(30)),
                    17 => drop(c.crawler().step(&c)),
                    18 => {
                        // As the slab does: move whatever is where.
                        let g = epoch::pin();
                        if let Some(e) = c.get_in(&key, &g) {
                            let (s, h) = c.locate(&key);
                            if e.value().len() < 32 << 10 {
                                s.relocate(h, e.as_ptr() as usize, c.now(), &g);
                            }
                        }
                    }
                    _ => drop(c.get(&key)),
                }
                assert!(c.used_bytes() <= CAP, "{} at {i}", c.used_bytes());
                if i % 64 == 0 {
                    check_wide(&c);
                }
            }
            c.shrink(CAP / 2);
            check_wide(&c);
            c.shrink(usize::MAX);
            assert_eq!((c.len(), c.used_bytes(), c.common.wide()), (0, 0, 0));
        }
    }

    /// Making room takes no more than it is asked for, but for the last entry.
    #[test]
    fn shrink_counts_a_wide_entry_once() {
        let c = Cache::for_tests(64 << 20, 16);
        for i in 0..12u8 {
            c.set(&[i], &vec![i; 4 << 20]).unwrap();
        }
        assert_eq!(c.len(), 12);
        c.shrink(1 << 20);
        assert_eq!(c.len(), 11);
        c.shrink(6 << 20);
        assert_eq!(c.len(), 9);
    }

    /// Writers of large and small entries at once keep to the budget together.
    #[test]
    fn wide_entries_from_many_threads() {
        const CAP: usize = 32 << 20;
        let c = Cache::for_tests(CAP, 8);
        std::thread::scope(|s| {
            for t in 0..4u64 {
                let c = &c;
                s.spawn(move || {
                    let value = vec![t as u8; 6 << 20];
                    let mut x = t;
                    for i in 0..400u64 {
                        x = spread(x, 1);
                        let len = (x % (value.len() as u64)) as usize;
                        let key = (x >> 40) % 16;
                        if i % 5 == 4 {
                            c.del(&key.to_be_bytes());
                        } else {
                            c.set(&key.to_be_bytes(), &value[..len]).unwrap();
                        }
                        if let Some(e) = c.get(&key.to_be_bytes()) {
                            let v = e.value();
                            assert!(v.is_empty() || v[0] == v[v.len() - 1]);
                        }
                        for j in 0..200 {
                            c.set(&(i * 1000 + j + t).to_le_bytes(), &[1; 100]).unwrap();
                        }
                    }
                });
            }
        });
        check_wide(&c);
        // The last writers' rounds are done, so every shard has made room.
        assert!(c.used_bytes() <= CAP, "{}", c.used_bytes());
    }

    /// Evicted in turn, down to what each shard may keep and not further.
    #[test]
    fn shrink_evicts_what_it_is_told_to() {
        let c = Cache::for_tests(64 << 20, 4);
        for i in 0..100_000u32 {
            c.set(&i.to_le_bytes(), &[1; 100]).unwrap();
        }
        let before = c.used_bytes();
        c.shrink(before / 4);
        let left = c.used_bytes();
        let quarter = before / 4;
        assert!(left.abs_diff(before - quarter) < 4096, "{before} to {left}");
        c.shrink(usize::MAX);
        assert_eq!(c.used_bytes(), 0);
        assert!(c.is_empty());
    }

    /// A large value that is announced and never sent holds addresses, not
    /// memory; its pages come as its bytes do, and it reads back whole.
    #[test]
    fn a_value_announced_and_not_sent_takes_no_memory() {
        let c = Cache::for_tests(4 << 30, 1);
        let before = large::in_use();
        let stalled: Vec<Vacant> = (0..8u32)
            .map(|i| c.vacant(&i.to_be_bytes(), 256 << 20, 0).unwrap())
            .collect();
        // 2 GiB announced. Other tests' large entries come and go meanwhile,
        // a few MiB of them.
        assert!(large::in_use() < before + (64 << 20), "{}", large::in_use());
        drop(stalled);

        let value: Vec<u8> = (0..300_000u32).map(|i| (i * 7 + i / 251) as u8).collect();
        let mut v = c.vacant(b"parts", value.len(), 0).unwrap();
        v.extend(&value[..10]);
        while v.remaining() > 0 {
            let at = value.len() - v.remaining();
            let (p, room) = v.spare();
            assert!((1..=v.remaining()).contains(&room));
            // No more than has its memory, which is counted.
            assert!(room <= at.max(64 << 10) + large::page(), "{room} at {at}");
            let n = room.min(70_001);
            // SAFETY: `n` bytes of the value are written where it says.
            unsafe {
                std::ptr::copy_nonoverlapping(value[at..].as_ptr(), p, n);
                v.added(n);
            }
        }
        c.insert(v).unwrap();
        assert_eq!(c.get(b"parts").unwrap().value(), &value[..]);
        let half = c.vacant(b"half", value.len(), 0).unwrap();
        drop(half);
        assert!(c.get(b"half").is_none());
    }

    /// A handle kept on one entry in every unit keeps no unit resident once
    /// the cache has emptied: units that cannot be emptied give their free
    /// pages back.
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn held_entries_do_not_keep_empty_units_resident() {
        alone("held_entries_do_not_keep_empty_units_resident", || {
            let c = Cache::for_tests(256 << 20, 4);
            let value = vec![1u8; 3000];
            let n = 70_000u32;
            for i in 0..n {
                c.set(&i.to_be_bytes(), &value).unwrap();
            }
            let held: Vec<Entry> = (0..n)
                .step_by(500)
                .filter_map(|i| c.get(&i.to_be_bytes()))
                .collect();
            let full = slab::usage().mapped;
            for i in 0..n {
                assert!(c.del(&i.to_be_bytes()));
            }
            // What matters is that most of the cache's 200 MiB goes although
            // every unit of it has a held entry.
            let mut low = full;
            for _ in 0..3_000 {
                c.rebalance();
                empty_spans(&c);
                low = low.min(slab::usage().mapped);
                if low + (100 << 20) < full {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(low + (100 << 20) < full, "{full} -> {low}");
            for e in &held {
                assert_eq!(e.value(), &value[..], "held entries stay readable");
            }
        });
    }

    /// A dropped cache's memory goes back to the kernel, whatever the size
    /// of its values.
    #[test]
    #[cfg_attr(miri, ignore = "slow: hundreds of thousands of entries")]
    fn a_dropped_cache_leaves_no_memory_resident() {
        alone("a_dropped_cache_leaves_no_memory_resident", || {
            for len in [100usize, 3000] {
                let c = Cache::for_tests(32 << 20, 4);
                for i in 0..(16 << 20) / len {
                    c.set(&i.to_be_bytes(), &vec![1u8; len]).unwrap();
                }
                assert!(slab::usage().mapped > 14 << 20);
                drop(c);
                let left = slab::usage().mapped;
                assert!(left <= 4 << 20, "{left} bytes of {len} B values");
            }
        });
    }

    /// The slab does not keep the pool to itself while it gives back what a mass
    /// delete left: a write that needs a chunk of it gets in between.
    #[test]
    #[cfg_attr(miri, ignore = "slow: hundreds of thousands of chunks")]
    fn writes_get_in_while_emptied_spans_are_given_back() {
        alone("writes_get_in_while_emptied_spans_are_given_back", || {
            // It may all be done before this thread gets to look.
            let got_in = (0..200).any(|_| {
                let held: Vec<_> = (0..200_000).map(|_| slab::alloc(112).unwrap()).collect();
                for (p, class) in held {
                    slab::free(p, class);
                }
                slab::flush_thread_cache();
                let full = slab::carved_with_the_pool();
                std::thread::scope(|s| {
                    let given_back = s.spawn(|| slab::maintain(false));
                    let mut between = false;
                    while !given_back.is_finished() {
                        let carved = slab::carved_with_the_pool();
                        between |= carved < full && carved > full / 8;
                    }
                    between
                })
            });
            assert!(got_in);
        });
    }

    /// Writers of values of every size keep the capacity in entries: the free
    /// chunks each has cached, of sizes it seldom writes, do not stay in the
    /// spans being emptied.
    #[test]
    #[cfg_attr(miri, ignore = "slow: gigabytes written")]
    fn busy_writers_do_not_keep_spans_from_emptying() {
        alone("busy_writers_do_not_keep_spans_from_emptying", || {
            let c = Cache::for_tests(64 << 20, 4);
            let value = vec![7u8; 60_000];
            // Each write in turn on one of two threads, which only write.
            let mut least = usize::MAX;
            std::thread::scope(|s| {
                let writers: Vec<_> = (0..2u64)
                    .map(|w| {
                        let (go, turns) = std::sync::mpsc::channel::<()>();
                        let (done, dones) = std::sync::mpsc::channel();
                        let (c, value) = (&c, &value);
                        s.spawn(move || {
                            let mut x = w;
                            for () in turns {
                                for _ in 0..60 {
                                    x = x.wrapping_mul(6_364_136_223_846_793_005) + 1;
                                    let len = 100 + (x >> 33) as usize % 59_900;
                                    c.set(&(x << 1 | w).to_be_bytes(), &value[..len]).unwrap();
                                }
                                done.send(()).unwrap();
                            }
                        });
                        (go, dones)
                    })
                    .collect();
                for tick in 0..200 {
                    for (go, dones) in &writers {
                        go.send(()).unwrap();
                        dones.recv().unwrap();
                    }
                    c.rebalance();
                    for _ in 0..4 {
                        empty_spans(&c);
                    }
                    if tick >= 40 {
                        least = least.min(c.used_bytes() >> 20);
                    }
                }
            });
            assert!(least > 48, "{least} MiB of 64");
        });
    }

    /// A span that somebody holds a chunk of, and so cannot be emptied yet,
    /// does not keep the others waiting for as long as it is tried.
    #[test]
    #[cfg_attr(miri, ignore = "slow: hundreds of thousands of entries")]
    fn a_held_entry_does_not_hold_up_the_other_spans() {
        alone("a_held_entry_does_not_hold_up_the_other_spans", || {
            let c = Cache::for_tests(64 << 20, 4);
            let n = 120_000u32;
            for i in 0..n {
                c.set(&i.to_be_bytes(), &[7; 300]).unwrap();
            }
            // One in every span, or nearly, and half of the rest gone.
            let held: Vec<Entry> = (0..n)
                .step_by(500)
                .filter_map(|i| c.getdel(&i.to_be_bytes()))
                .collect();
            for i in (0..n).step_by(2) {
                c.del(&i.to_be_bytes());
            }
            slab::flush_thread_cache();
            let full = slab::usage().mapped;
            // Four seconds of the background thread's are no more than one try.
            for _ in 0..16 {
                c.rebalance();
                for _ in 0..3 {
                    epoch::pin().flush();
                }
                slab::flush_thread_cache();
                c.settle();
            }
            let left = slab::usage();
            assert!(left.free < full / 5, "{full} held, then {left:?}");
            assert_eq!(held.len(), 240);
        });
    }

    /// Nor does it cost more than what is held, while lengths drift and spans
    /// are emptied all the time.
    #[test]
    #[cfg_attr(miri, ignore = "slow: millions of entries")]
    fn held_entries_do_not_take_their_spans_along() {
        alone("held_entries_do_not_take_their_spans_along", || {
            const CAPACITY: usize = 64 << 20;
            let c = Cache::for_tests(CAPACITY, 1);
            let value = [7; 2000];
            let (mut held, mut used, mut looks) = (Vec::new(), 0, 0);
            for i in 0..700_000_u32 {
                let len = 60 + (i / 1000) as usize % 1000 + i as usize % 397;
                c.set(&i.to_be_bytes(), &value[..len]).unwrap();
                if i > 150_000 && i % 500 == 0 && held.len() < 200 {
                    held.extend(c.get(&i.to_be_bytes()));
                }
                c.tidy();
                if i % 20_000 == 0 {
                    c.rebalance();
                    epoch::pin().flush();
                    slab::flush_thread_cache();
                    c.settle();
                    if i > 400_000 {
                        used += c.used_bytes();
                        looks += 1;
                    }
                }
            }
            assert_eq!(held.len(), 200);
            let used = used / looks;
            // Half is as far as the budget goes down.
            assert!(used > CAPACITY / 8 * 5, "{used} bytes in use");
        });
    }

    /// The index of a cache of small entries does not stay once large ones
    /// have taken their place: they would be left half the capacity for good.
    #[test]
    #[cfg_attr(miri, ignore = "slow: hundreds of thousands of entries")]
    fn large_entries_get_what_the_index_of_small_ones_took() {
        alone(
            "large_entries_get_what_the_index_of_small_ones_took",
            || {
                let c = Cache::for_tests(32 << 20, 4);
                let tend = || {
                    c.rebalance();
                    while c.migrate() {}
                    empty_spans(&c);
                };
                for i in 0..600_000u32 {
                    c.set(&i.to_be_bytes(), b"12345678").unwrap();
                    if i % 50_000 == 0 {
                        tend();
                    }
                }
                let value = vec![7u8; 20_000];
                for i in 0..30_000u32 {
                    c.set(&(!i).to_be_bytes(), &value).unwrap();
                    if i % 200 == 0 {
                        tend();
                    }
                }
                let used = c.used_bytes() >> 20;
                assert!(used > 23, "{used} MiB of 32");
            },
        );
    }

    /// Values of ~45 KiB, whose chunks go back to the slab's pool when
    /// freed: the pool then holds far more than chunks take from it, and
    /// the emptiest of the slab's units are evacuated.
    #[test]
    fn rebalance_empties_sparse_units() {
        alone("rebalance_empties_sparse_units", || {
            assert!(thin_out_and_compact(45_000, 2_000) > 0, "nothing moved");
        });
    }

    /// Values of ~300 bytes, whose chunks only their own size class takes
    /// again: the spans with the most of them free are evacuated.
    #[test]
    fn rebalance_moves_entries_out_of_sparse_spans() {
        alone("rebalance_moves_entries_out_of_sparse_spans", || {
            assert!(thin_out_and_compact(300, 60_000) > 0, "nothing moved");
        });
    }

    #[test]
    fn spreads_across_shards() {
        let c = Cache::for_tests(64 << 20, 12);
        assert_eq!(c.shards.len(), 16);
        for i in 0..10_000u32 {
            c.set(i.to_string().as_bytes(), b"v").unwrap();
        }
        assert_eq!(c.len(), 10_000);
        assert!(
            c.shards.iter().all(|s| s.len() > 300),
            "hash should distribute keys evenly"
        );
        assert_eq!(
            c.get(b"42").map(|e| e.value().to_vec()).as_deref(),
            Some(&b"v"[..])
        );
        assert!(c.del(b"42"));
        assert_eq!(c.len(), 9_999);
    }

    /// The cache's hasher with secrets under which it favours shards: of
    /// these keys it gives one shard in sixteen 136 % of its share and
    /// another 64 %.
    #[test]
    fn spread_evens_out_a_hasher_that_favours_shards() {
        const SECRETS: [u64; 7] = [
            0xd317_144e_6b63_2723,
            0xc182_f916_c2e9_a4cd,
            0xebb5_6669_c1fa_a520,
            0x3f69_e6af_45bb_9f36,
            0x0375_9da6_fa34_d9e7,
            0x07af_1621_1f13_d3e9,
            0x1cb2_c380_9d43_6cdf,
        ];
        let state = rapidhash::fast::SeedableState::custom(0x1a65_e967_a314_9ac5, &SECRETS);
        let mut shards = [0u32; 16];
        for i in 0..100_000 {
            let key = format!("user:{i}");
            let mut h = state.build_hasher();
            h.write(key.as_bytes());
            shards[(spread(h.finish(), key.len()) >> 60) as usize] += 1;
        }
        // 6250 each on average, and 77 is one standard deviation.
        assert!(
            shards.iter().all(|n| (5850..=6650).contains(n)),
            "{shards:?}"
        );
    }

    /// What `bench/hitratio` compares runs by.
    #[test]
    fn one_hash_seed_evicts_the_same_entries_every_time() {
        let left = |seed| {
            let size = NonZeroUsize::new(1 << 20).unwrap();
            let c = Cache::with_hash_seed(size, NonZeroUsize::new(2).unwrap(), seed);
            let keys = (0..20_000).map(|i| format!("k{i}"));
            for (i, k) in keys.clone().enumerate() {
                c.set(k.as_bytes(), &[0; 100]).unwrap();
                c.get(format!("k{}", i / 2).as_bytes());
            }
            assert!(c.stats().evictions > 0);
            keys.filter(|k| c.get(k.as_bytes()).is_some())
                .collect::<Vec<_>>()
        };
        assert_eq!(left(1), left(1));
        assert_ne!(left(1), left(2));
    }

    /// The hasher alone gives some pairs of these one hash, eighty or so
    /// under most seeds: a key of some length and a key one byte longer.
    #[test]
    fn keys_of_different_lengths_get_different_hashes() {
        let c = Cache::for_tests(1 << 20, 16);
        let mut hashes: Vec<u64> = (0..100_000)
            .map(|i| c.locate(format!("k{i}").as_bytes()).1)
            .collect();
        hashes.sort_unstable();
        hashes.dedup();
        assert_eq!(hashes.len(), 100_000);
    }

    #[test]
    fn get_many_in_order() {
        let c = Cache::for_tests(1 << 20, 1);
        c.set(b"k", b"v").unwrap();
        let seen: Vec<Option<Vec<u8>>> = c.get_many([&b"k"[..], &b"x"[..], &b"k"[..]], |es| {
            es.iter()
                .map(|e| e.as_ref().map(|e| e.value().to_vec()))
                .collect()
        });
        assert_eq!(seen, vec![Some(b"v".to_vec()), None, Some(b"v".to_vec())]);
    }

    /// Keys there and not, twice over, with values that end in the first
    /// lines, past them, and past what is prefetched at all.
    #[test]
    fn prefetch_changes_nothing() {
        let c = Cache::for_tests(1 << 20, 2);
        let lens = [0, 1, 100, 191, 192, 1535, 1536, 9_000];
        let keys: Vec<Vec<u8>> = (0..PREFETCH_MAX + 8)
            .map(|i| (i % 12).to_string().into_bytes())
            .collect();
        for (k, len) in keys.iter().zip(lens) {
            c.set(k, &vec![k[0]; len]).unwrap();
        }
        let guard = epoch::pin();
        let refs: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
        for n in [0, 1, 2, 12, keys.len()] {
            for reads in [0, 1, !0, 0x5555_5555] {
                for rewrites in [0, 1, !0, 0x3333_3333] {
                    c.prefetch(&refs[..n], reads, rewrites, &guard);
                }
            }
        }
        let s = c.stats();
        assert_eq!((s.get_hits, s.get_misses), (0, 0));
        for (i, k) in keys[..12].iter().enumerate() {
            let e = c.get_in(k, &guard);
            if let Some(e) = &e {
                e.prefetch_rest();
            }
            let want = lens.get(i).map(|&len| vec![k[0]; len]);
            assert_eq!(e.map(|e| e.value().to_vec()), want);
        }
    }

    /// A key warmed and then written is answered as the write left it, under
    /// the same pin: replaced, deleted, stored where there was none, or
    /// moved to a larger table with its slot given to another.
    #[test]
    fn a_warmed_get_sees_the_writes_since() {
        for grow in [0, 40, 3_000] {
            let c = one_shard(4 << 20);
            let keys: Vec<Vec<u8>> = (0..400u32)
                .map(|i| format!("key{i}").into_bytes())
                .collect();
            for k in keys.iter().step_by(4).chain(keys.iter().skip(1).step_by(4)) {
                c.set(k, b"old").unwrap();
            }
            let guard = epoch::pin();
            for (r, run) in keys.chunks(PREFETCH_MAX).enumerate() {
                let refs: Vec<&[u8]> = run.iter().map(|k| &k[..]).collect();
                let mut warmed = Warmed::new();
                c.warm(&refs, !0, 0, &guard, &mut warmed);
                let mut want = Vec::new();
                for (i, k) in refs.iter().enumerate() {
                    // By fours: there and written, there, absent and
                    // written, absent.
                    let there = i % 4 < 2;
                    want.push(match (i % 4 % 2, i / 4 % 2) {
                        (0, 0) => {
                            c.set(k, b"new").unwrap();
                            Some(&b"new"[..])
                        }
                        (0, _) => {
                            assert_eq!(c.del(k), there);
                            None
                        }
                        _ => there.then_some(&b"old"[..]),
                    });
                }
                for i in 0..grow {
                    c.set(format!("more{r}-{i}").as_bytes(), b"x").unwrap();
                }
                for (i, k) in refs.iter().enumerate() {
                    // Leaving some out: the rest are still found.
                    if i % 5 == 4 {
                        continue;
                    }
                    let w = warmed.of(k).expect("warmed");
                    let e = c.get_warm(w, &guard).map(|e| e.value().to_vec());
                    assert_eq!(e.as_deref(), want[i], "{i} of run {r}");
                }
                assert!(warmed.of(refs[0]).is_none(), "handed out in order");
            }
        }
    }

    /// `get_many` of any length answers as so many `get`s, in order: across
    /// the lengths where its steps start to overlap and to wrap around.
    #[test]
    fn get_many_of_any_length() {
        let c = one_shard(1 << 20);
        for i in (0..200u32).filter(|i| i % 3 != 0) {
            let ttl = if i % 7 == 0 { 50 } else { 0 };
            c.set_ex(&i.to_be_bytes(), &[i as u8; 5], ttl).unwrap();
        }
        c.advance(60);
        let keys: Vec<[u8; 4]> = (0..200u32).map(|i| (i * 37 % 200).to_be_bytes()).collect();
        for n in (0..=70).chain([128, 200]) {
            let before = c.stats();
            let got: Vec<Option<Vec<u8>>> = c.get_many(keys[..n].iter().map(|k| &k[..]), |es| {
                es.iter()
                    .map(|e| e.as_ref().map(|e| e.value().to_vec()))
                    .collect()
            });
            let s = c.stats();
            let hits = got.iter().flatten().count() as u64;
            assert_eq!(s.get_hits - before.get_hits, hits);
            assert_eq!(s.get_misses - before.get_misses, n as u64 - hits);
            let want: Vec<Option<Vec<u8>>> = keys[..n]
                .iter()
                .map(|k| c.get(k).map(|e| e.value().to_vec()))
                .collect();
            assert_eq!(got, want, "{n} keys");
        }
    }

    /// Runs of writes look at the entries they will replace before taking
    /// the shard's mutex, while other threads replace, delete and evict the
    /// same ones.
    #[test]
    fn runs_warm_entries_others_are_removing() {
        let (rounds, cap) = if cfg!(miri) {
            (6, 16 << 10)
        } else {
            (2_000, 64 << 10)
        };
        let c = Cache::for_tests(cap, 2);
        let keys: Vec<[u8; 2]> = (0..400u16).map(u16::to_be_bytes).collect();
        std::thread::scope(|s| {
            for t in 0..3 {
                let (c, keys) = (&c, &keys);
                s.spawn(move || {
                    for r in 0..rounds {
                        let from = (r * 7 + t * 5) % (keys.len() - WRITE_RUN);
                        let run = keys[from..from + WRITE_RUN].iter().map(|k| &k[..]);
                        match (r + t) % 3 {
                            0 => c.del_many(run, |_| ()),
                            1 => {
                                c.getdel_many_while(
                                    run,
                                    |_| Verdict::Take,
                                    |t| {
                                        if let Taken::Value(e) = t {
                                            assert!(e.value().iter().all(|&b| b == e.key()[1]));
                                        }
                                    },
                                );
                            }
                            _ => c.set_many(run.map(|k| (k, &[][..], 0u64))).unwrap(),
                        }
                        for k in &keys[from..from + WRITE_RUN] {
                            c.set(k, &vec![k[1]; 100 + r % 200]).unwrap();
                        }
                    }
                });
            }
        });
        for k in &keys {
            let e = c.get(k);
            assert!(e.is_none_or(|e| e.value().iter().all(|&b| b == k[1])));
        }
    }

    #[test]
    fn getdel_returns_what_it_deleted() {
        let c = Cache::for_tests(1 << 20, 2);
        assert!(c.getdel(b"a").is_none());
        c.set(b"a", b"1").unwrap();
        assert_eq!(c.getdel(b"a").unwrap().value(), b"1");
        assert!(c.get(b"a").is_none());
        assert!(c.getdel(b"a").is_none());
        c.set_ex(b"t", b"2", 10).unwrap();
        c.advance(10);
        assert!(c.getdel(b"t").is_none(), "expired is not there");
        // Many at once, across shards, a key taken twice answering once.
        for i in 0..40u32 {
            c.set(&i.to_be_bytes(), &(i * 3).to_le_bytes()).unwrap();
        }
        let keys: Vec<[u8; 4]> = (0..40u32).chain([7, 99]).map(|i| i.to_be_bytes()).collect();
        let mut got = Vec::new();
        c.getdel_many_while(
            keys.iter().map(|k| &k[..]),
            |_| Verdict::Take,
            |t| {
                got.push(match t {
                    Taken::Value(e) => Some(u32::from_le_bytes((*e.value()).try_into().unwrap())),
                    _ => None,
                })
            },
        );
        let want: Vec<Option<u32>> = (0..40).map(|i| Some(i * 3)).chain([None, None]).collect();
        assert_eq!(got, want);
        assert!(c.is_empty());
        let s = c.stats();
        assert_eq!((s.del_hits, s.del_misses), (41, 5));
        assert_eq!((s.items, s.used_bytes), (0, 0));
    }

    #[test]
    fn stats_sum_across_shards() {
        let c = Cache::for_tests(1 << 20, 2);
        c.set(b"a", b"1").unwrap();
        c.set(b"b", b"2").unwrap();
        assert!(c.get(b"a").is_some());
        assert!(c.get(b"nope").is_none());
        c.get_many([&b"a"[..], &b"b"[..], &b"x"[..]], |_| ());
        assert!(c.del(b"a"));
        assert!(!c.del(b"a"));
        let s = c.stats();
        assert_eq!((s.get_hits, s.get_misses), (3, 2));
        assert_eq!((s.del_hits, s.del_misses), (1, 1));
        assert_eq!(s.items, 1);
        assert_eq!(s.capacity, 1 << 20);
        assert!(s.used_bytes > 0);
        assert_eq!(s.evictions, 0);
    }

    fn one_shard(cap: usize) -> Cache {
        Cache::for_tests(cap, 1)
    }

    #[test]
    fn entries_expire_after_their_ttl() {
        let c = one_shard(1 << 20);
        c.set_ex(b"t", b"v", 60_000).unwrap();
        c.set(b"p", b"v").unwrap();
        c.set_ex(b"z", b"v", 0).unwrap();
        assert!(c.get(b"t").is_some());
        c.advance(59_000);
        assert!(c.get(b"t").is_some());
        c.advance(2_000);
        assert!(c.get(b"t").is_none(), "past its TTL");
        assert!(c.get(b"p").is_some() && c.get(b"z").is_some(), "no TTL");
        // The reader reclaimed it: gone from the index and the budget.
        assert_eq!(c.len(), 2);
        let s = c.stats();
        assert_eq!((s.expired, s.evictions), (1, 0));
        assert_eq!((s.get_hits, s.get_misses), (4, 1));
    }

    /// ADD stores only into an absent key: a lock taken once is held until
    /// it is deleted or runs out.
    #[test]
    fn add_stores_only_what_is_absent() {
        let c = one_shard(1 << 20);
        assert_eq!(c.add(b"lock", b"a", 1_000), Ok(true));
        assert_eq!(c.add(b"lock", b"b", 1_000), Ok(false));
        assert_eq!(
            c.get(b"lock").unwrap().value(),
            b"a",
            "a refusal changes nothing"
        );
        // Released by a delete...
        assert!(c.del(b"lock"));
        assert_eq!(c.add(b"lock", b"b", 60_000), Ok(true));
        assert_eq!(c.get(b"lock").unwrap().value(), b"b");
        // ...or by its TTL: an expired entry is absent, whether or not it
        // has been reclaimed yet. The machine's clock runs too, so the look
        // before the deadline is well before it.
        c.advance(50_000);
        assert_eq!(c.add(b"lock", b"c", 0), Ok(false));
        c.advance(10_000);
        assert_eq!(c.add(b"lock", b"c", 0), Ok(true));
        assert_eq!(c.get(b"lock").unwrap().value(), b"c");
        assert_eq!(c.len(), 1);
        // A plain write still replaces what an ADD stored.
        c.set(b"lock", b"d").unwrap();
        assert_eq!(c.get(b"lock").unwrap().value(), b"d");
        // Too large either way: whether the key is cached is not asked.
        assert!(c.add(b"lock", &vec![0; 2 << 20], 0).is_err());
        assert!(c.add(b"other", &vec![0; 2 << 20], 0).is_err());
        assert!(c.get(b"other").is_none());
        // Counted as nothing: the only miss is the GET's, the only delete
        // the DEL's.
        let s = c.stats();
        assert_eq!((s.get_misses, s.del_hits + s.del_misses), (1, 1));
    }

    /// An entry inside its early refresh window is live to ADD: the draw
    /// that makes a reader miss it is a reader's, not a writer's.
    #[test]
    fn add_sees_an_entry_in_its_refresh_window() {
        let c = one_shard(1 << 20);
        // 10 s left, so that a slow run does not outlast it, of a window in
        // which a reader then misses 99 times in 100.
        c.set_ex(b"e", b"v", Ttl::with_early(1_000_000, 1_000_000))
            .unwrap();
        c.advance(990_000);
        for _ in 0..100 {
            assert_eq!(c.add(b"e", b"w", 0), Ok(false));
        }
    }

    /// Of many threads racing to add one key, exactly one stores.
    #[test]
    fn racing_adds_store_once() {
        let c = Arc::new(one_shard(1 << 20));
        for round in 0..50u32 {
            let key = round.to_le_bytes();
            let wins: usize = std::thread::scope(|s| {
                let hs: Vec<_> = (0..8u8)
                    .map(|i| {
                        let c = &c;
                        s.spawn(move || c.add(&key, &[i], 0).unwrap() as usize)
                    })
                    .collect();
                hs.into_iter().map(|h| h.join().unwrap()).sum()
            });
            assert_eq!(wins, 1, "round {round}");
        }
    }

    #[test]
    fn a_plain_set_clears_a_ttl_and_a_set_ex_adds_one() {
        let c = one_shard(1 << 20);
        c.set_ex(b"k", b"1", 1_000).unwrap();
        c.set(b"k", b"2").unwrap();
        c.advance(10_000);
        assert_eq!(c.get(b"k").unwrap().value(), b"2");
        c.set_ex(b"k", b"3", 1_000).unwrap();
        c.advance(10_000);
        assert!(c.get(b"k").is_none());
    }

    #[test]
    fn batches_see_expiry() {
        let c = one_shard(1 << 20);
        c.set_many([
            (&b"a"[..], &b"1"[..], 1_000),
            (b"b", b"2", 0),
            (b"c", b"3", 5_000),
        ])
        .unwrap();
        c.advance(2_000);
        let seen: Vec<bool> = c.get_many([&b"a"[..], b"b", b"c"], |es| {
            es.iter().map(Option::is_some).collect()
        });
        assert_eq!(seen, [false, true, true]);
        c.advance(4_000);
        let mut found = Vec::new();
        c.del_many([&b"a"[..], b"b", b"c"], |f| found.push(f));
        assert_eq!(found, [false, true, false], "expired keys are not deleted");
        assert!(c.is_empty());
        let s = c.stats();
        assert_eq!((s.del_hits, s.del_misses), (1, 2));
        assert_eq!(s.expired, 2);
    }

    #[test]
    fn getdel_while_decides_in_order() {
        let c = Cache::for_tests(1 << 20, 4);
        let keys: Vec<[u8; 4]> = (0..70u32).map(|i| i.to_be_bytes()).collect();
        for (i, k) in keys.iter().enumerate() {
            c.set(k, &vec![b'v'; i + 1]).unwrap();
        }
        c.set_ex(b"old", b"x", 10).unwrap();
        c.advance(10);
        // Keep odd lengths, stop at key 60: the lengths decide sees are in
        // key order whatever shards the keys fall in.
        let mut asked = Vec::new();
        let mut got = Vec::new();
        let order: Vec<&[u8]> = [&b"old"[..], b"none"]
            .into_iter()
            .chain(keys.iter().map(|k| &k[..]))
            .collect();
        let n = c.getdel_many_while(
            order.iter().copied(),
            |len| {
                asked.push(len);
                match len {
                    Some(61) => Verdict::Stop,
                    Some(l) if l % 2 == 1 => Verdict::Keep,
                    _ => Verdict::Take,
                }
            },
            |t| {
                got.push(match t {
                    Taken::Missing => None,
                    Taken::Kept(l) => Some(Err(l)),
                    Taken::Value(e) => Some(Ok(e.value().len())),
                })
            },
        );
        assert_eq!(n, 62);
        let want_asked: Vec<Option<usize>> =
            [None, None].into_iter().chain((1..=61).map(Some)).collect();
        assert_eq!(asked, want_asked);
        let want: Vec<_> = [None, None]
            .into_iter()
            .chain((1..=60).map(|l| Some(if l % 2 == 1 { Err(l) } else { Ok(l) })))
            .collect();
        assert_eq!(got, want);
        for (i, k) in keys.iter().enumerate() {
            let l = i + 1;
            assert_eq!(c.get(k).is_some(), l % 2 == 1 || l > 60, "key {i}");
        }
        let s = c.stats();
        assert_eq!((s.del_hits, s.del_misses), (30, 2));
    }

    /// Batches longer than a run, over several shards: every shard's
    /// writes are made in the order given, so the last write of a key wins
    /// wherever it falls, and each DEL answers as it would alone (a key
    /// deleted twice is found once), in order.
    #[test]
    fn batches_grouped_by_shard_keep_order() {
        let c = Cache::for_tests(1 << 20, 4);
        let keys: Vec<Vec<u8>> = (0..70).map(|i| format!("k{i}").into_bytes()).collect();
        let mut sets: Vec<(&[u8], Vec<u8>, u64)> =
            keys.iter().map(|k| (&k[..], k.clone(), 0)).collect();
        // k0 written again in the second and third runs, k1 later in its own.
        sets.push((&keys[0], b"second".to_vec(), 0));
        sets.insert(40, (&keys[1], b"mid".to_vec(), 0));
        sets.push((&keys[0], b"last".to_vec(), 0));
        sets.push((&keys[2], b"brief".to_vec(), 1_000));
        c.set_many(sets.iter().map(|(k, v, t)| (*k, &v[..], *t)))
            .unwrap();
        assert_eq!(c.len(), 70);
        assert_eq!(c.get(&keys[0]).unwrap().value(), b"last");
        assert_eq!(c.get(&keys[1]).unwrap().value(), b"mid");
        assert_eq!(c.get(&keys[69]).unwrap().value(), b"k69");
        c.advance(2_000);
        assert!(c.get(&keys[2]).is_none(), "the last write's TTL holds");

        let mut dels: Vec<&[u8]> = keys.iter().step_by(2).map(|k| &k[..]).collect();
        dels.insert(5, &keys[4]);
        dels.push(b"missing");
        dels.push(&keys[68]);
        let mut found = Vec::new();
        c.del_many(dels.iter().copied(), |f| found.push(f));
        let mut want = vec![true; 35];
        want[1] = false; // k2 expired
        want.insert(5, false); // k4 deleted already, at 2
        want.push(false);
        want.push(false);
        assert_eq!(found, want);
        assert_eq!(c.len(), 35);
        let s = c.stats();
        assert_eq!((s.del_hits, s.del_misses), (34, 4));
    }

    /// "No limit", as a program that embeds the cache may say it.
    #[test]
    fn the_largest_capacity_there_is() {
        let c = Cache::for_tests(usize::MAX, 2);
        c.set(b"k", b"v").unwrap();
        c.rebalance();
        assert_eq!(c.get(b"k").unwrap().value(), b"v");
    }

    /// The entry header holds key and value lengths as `u32`: a longer
    /// value is too large however big the shard, not a panic.
    #[test]
    fn values_past_u32_are_too_large() {
        let c = one_shard(1 << 40);
        let len = u32::MAX as usize + 1;
        let err = c.vacant(b"k", len, 0).unwrap_err();
        assert!(err.cost > err.capacity, "{err}");
        assert!(c.vacant(b"k", usize::MAX, 0).is_err());
        assert!(c.vacant(b"k", 1 << 20, 0).is_ok());
    }

    /// Keys share their header word with the early refresh code: a longer
    /// one is too large, not a panic.
    #[test]
    fn keys_past_the_header_are_too_large() {
        let c = one_shard(1 << 30);
        let long = vec![b'k'; MAX_KEY + 1];
        let err = c
            .set_ex(&long, b"v", Ttl::with_early(1_000, 100))
            .unwrap_err();
        assert!(err.cost > err.capacity, "{err}");
        assert!(c.vacant(&long, 1, 0).is_err());
        let longest = vec![b'k'; MAX_KEY];
        c.set_ex(&longest, b"v", Ttl::with_early(60_000, 1_000))
            .unwrap();
        let e = c.get(&longest).unwrap();
        assert_eq!((e.key(), &*e.value()), (&longest[..], &b"v"[..]));
        assert!(e.early() > 0);
    }

    #[test]
    fn ttls_pack_a_window() {
        assert_eq!(Ttl::from(5), Ttl::ms(5));
        assert_eq!((Ttl::NONE.as_ms(), Ttl::NONE.early_ms()), (0, 0));
        let t = Ttl::with_early(60_000, 1_000);
        assert_eq!(t.as_ms(), 60_000);
        assert!((875..=1_000).contains(&t.early_ms()), "{}", t.early_ms());
        // No TTL, no window; a window of 0 is none; huge TTLs stay TTLs.
        assert_eq!(Ttl::with_early(0, 1_000), Ttl::NONE);
        assert_eq!(Ttl::with_early(10, 0), Ttl::ms(10));
        assert_eq!(Ttl::ms(u64::MAX).early_ms(), 0);
        assert!(Ttl::ms(u64::MAX).as_ms() > MAX_DEADLINE);
        assert_eq!(
            Ttl::with_early(u64::MAX, u64::MAX).early_ms(),
            MAX_WINDOW_MS
        );
    }

    /// Far from its deadline an entry with a window always hits; within a
    /// few windows of it, some reads miss and the entry stays for the
    /// others; past it, it is gone as any other.
    #[test]
    fn early_refresh_misses_some_reads_near_the_deadline() {
        let c = one_shard(1 << 20);
        // A long window: the machine's clock runs on while the reads are
        // counted, and what it moves is little of this.
        c.set_ex(b"e", b"v", Ttl::with_early(600_000, 10_000))
            .unwrap();
        c.set_ex(b"t", b"v", 600_000).unwrap();
        assert_eq!(
            c.get(b"e").unwrap().early(),
            Ttl::with_early(1, 10_000).early_ms()
        );
        assert_eq!(c.get(b"t").unwrap().early(), 0);
        let hits = |k: &[u8], n| (0..n).filter(|_| c.get(k).is_some()).count();
        assert_eq!(hits(b"e", 1_000), 1_000, "60 windows out: never");
        // 5 s out with a ~10 s window: about e^-0.5 of reads miss.
        c.advance(595_000);
        let n = hits(b"e", 4_000);
        assert!((2_000..2_800).contains(&(4_000 - n)), "{n} hits");
        assert_eq!(hits(b"t", 1_000), 1_000, "no window, no early miss");
        // The batch path draws too, and early misses reclaim nothing.
        let seen = (0..2_000)
            .filter(|_| c.get_many([&b"e"[..]], |es| es[0].is_some()))
            .count();
        assert!((600..1_050).contains(&seen), "{seen} batch hits");
        assert_eq!(c.len(), 2);
        let s = c.stats();
        assert_eq!(s.expired, 0);
        assert_eq!(s.get_hits + s.get_misses, 1_002 + 4_000 + 1_000 + 2_000);
        c.advance(10_000);
        assert_eq!(hits(b"e", 10), 0);
        assert_eq!(c.stats().expired, 1);
    }

    fn lease(c: &Cache, k: &[u8], ms: u64) -> Result<Vec<u8>, Leased<'static>> {
        let guard = epoch::pin();
        match c.lease_get_in(k, ms, &guard) {
            Leased::Hit(e) => Ok(e.value().to_vec()),
            Leased::Won(t) => Err(Leased::Won(t)),
            Leased::Wait(w) => Err(Leased::Wait(w)),
            Leased::Miss => Err(Leased::Miss),
        }
    }

    fn won(c: &Cache, k: &[u8], ms: u64) -> u64 {
        match lease(c, k, ms) {
            Err(Leased::Won(t)) => t,
            _ => panic!("no lease won"),
        }
    }

    fn waits(c: &Cache, k: &[u8]) -> bool {
        matches!(lease(c, k, 1_000), Err(Leased::Wait(_)))
    }

    /// One reader of a missing key wins the lease; the rest wait until its
    /// value lands, and then read it.
    #[test]
    fn a_miss_leases_the_key_to_one_reader() {
        let c = one_shard(1 << 20);
        let t = won(&c, b"k", 1_000);
        assert!(waits(&c, b"k") && waits(&c, b"k"));
        assert!(c.get(b"k").is_none(), "a plain GET is a plain miss");
        assert_eq!(c.lease_set(t, b"k", b"v", 0), Ok(true));
        assert_eq!(lease(&c, b"k", 1_000).ok(), Some(b"v".to_vec()));
        // Taken back: the token stores nothing a second time.
        assert_eq!(c.lease_set(t, b"k", b"w", 0), Ok(false));
        assert_eq!(c.get(b"k").unwrap().value(), b"v");
        let s = c.stats();
        assert_eq!((s.get_hits, s.get_misses), (2, 4));
    }

    /// The point of the token: a refill computed before an invalidation
    /// cannot land after it.
    #[test]
    fn a_delete_or_write_cancels_the_lease() {
        let c = one_shard(1 << 20);
        let t = won(&c, b"k", 1_000);
        // DEL of a key that is not there still cancels.
        assert!(!c.del(b"k"));
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        assert!(c.get(b"k").is_none());
        // ...and the next reader wins a new lease at once.
        let t = won(&c, b"k", 1_000);
        c.set(b"k", b"fresh").unwrap();
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        assert_eq!(c.get(b"k").unwrap().value(), b"fresh");
        // GETDEL and the batch forms cancel too.
        c.del(b"k");
        let t = won(&c, b"k", 1_000);
        assert!(c.getdel(b"k").is_none());
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        let t = won(&c, b"k", 1_000);
        c.del_many([&b"k"[..]], |_| {});
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        let t = won(&c, b"k", 1_000);
        c.getdel_many_while([&b"k"[..]], |_| Verdict::Take, |_| {});
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        let t = won(&c, b"k", 1_000);
        c.set_many([(&b"k"[..], &b"x"[..], 0)]).unwrap();
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        assert_eq!(c.get(b"k").unwrap().value(), b"x");
        // An ADD that stores cancels; one refused leaves it alone (a lease
        // is out only on a key with no live entry, or an entry being
        // refreshed early, and ADD refuses only the latter).
        c.del(b"k");
        let t = won(&c, b"k", 1_000);
        assert_eq!(c.add(b"k", b"added", 0), Ok(true));
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
        assert_eq!(c.get(b"k").unwrap().value(), b"added");
        // Other keys' writes leave a lease alone.
        c.del(b"k");
        let t = won(&c, b"k", 1_000);
        c.set(b"j", b"1").unwrap();
        c.del(b"i");
        assert_eq!(c.lease_set(t, b"k", b"v", 0), Ok(true));
    }

    /// A holder that never comes back blocks the key no longer than its
    /// lease: then the next reader wins, and the old token is void.
    #[test]
    fn a_lease_runs_out() {
        let c = one_shard(1 << 20);
        let t = won(&c, b"k", 100);
        assert!(waits(&c, b"k"));
        c.advance(100);
        let u = won(&c, b"k", 100);
        assert_ne!(t, u);
        assert_eq!(c.lease_set(t, b"k", b"v", 0), Ok(false));
        assert_eq!(c.lease_set(u, b"k", b"v", 60_000), Ok(true));
        assert_eq!(c.get(b"k").unwrap().value(), b"v");
        // An expired entry is a miss like any other.
        c.advance(60_000);
        let _ = won(&c, b"k", 100);
    }

    /// The wait grows with how long the lease has been out.
    #[test]
    fn the_wait_follows_the_lease_age() {
        let c = one_shard(1 << 20);
        let from = c.now();
        won(&c, b"k", 60_000);
        let to = c.now();
        // The machine's clock runs too: the age is to the millisecond
        // between the readings around the calls.
        let check = || {
            let asked = c.now();
            let Err(Leased::Wait(wait)) = lease(&c, b"k", 60_000) else {
                panic!("the lease is out");
            };
            let mut ages = asked - to..=c.now() - from;
            assert!(
                ages.any(|age| u64::from(wait) == age.clamp(1, 60_000 - age)),
                "{wait}"
            );
        };
        check();
        c.advance(300);
        check();
        // No longer than what is left of the lease.
        c.advance(49_700);
        check();
    }

    /// A refill too large to store gives the lease back.
    #[test]
    fn a_refill_too_large_gives_the_lease_back() {
        let c = one_shard(1 << 20);
        let t = won(&c, b"k", 10_000);
        assert!(c.lease_set(t, b"k", &vec![0; 2 << 20], 0).is_err());
        let _ = won(&c, b"k", 10_000);
    }

    /// A write there is no space for removes what it would have replaced, and
    /// cancels a lease on it as any write does. One that would not have replaced
    /// it leaves it.
    #[test]
    fn a_write_with_no_space_removes_what_it_was_to_replace() {
        let c = one_shard(1 << 20);
        let large = vec![0; 2 << 20];
        c.set(b"other", b"v").unwrap();
        let refused = |write: &dyn Fn()| {
            c.set(b"k", b"old").unwrap();
            let deleted = c.stats().del_hits;
            write();
            assert_eq!(c.stats().del_hits, deleted, "nobody sent a DEL");
            assert!(c.get(b"other").is_some());
            c.get(b"k").is_none()
        };
        assert!(refused(&|| _ = c.set(b"k", &large).unwrap_err()));
        assert!(refused(&|| {
            c.set_ex(b"k", &large, Ttl::with_early(60_000, 1_000))
                .unwrap_err();
        }));
        assert!(!refused(&|| _ = c.add(b"k", &large, 0).unwrap_err()));
        // Whether to store it is for `set_ex` to say, or one by one.
        assert!(!refused(&|| _ = c.vacant(b"k", large.len(), 0).unwrap_err()));
        let both = [(&b"n"[..], &b"v"[..], 0), (b"k", &large, 0)];
        assert!(!refused(&|| _ = c.set_many(both).unwrap_err()));

        c.del(b"k");
        let t = won(&c, b"k", 10_000);
        c.set(b"k", &large).unwrap_err();
        assert_eq!(c.lease_set(t, b"k", b"stale", 0), Ok(false));
    }

    /// With the lease, that is, and without it nothing is touched.
    #[test]
    fn a_refill_with_no_space_removes_the_key_if_it_has_the_lease() {
        let c = one_shard(1 << 20);
        let large = vec![0; 2 << 20];
        c.set_ex(b"k", b"old", Ttl::with_early(60_000, 1_000))
            .unwrap();
        c.advance(59_900);
        let t = loop {
            if let Err(Leased::Won(t)) = lease(&c, b"k", 10_000) {
                break t;
            }
        };
        assert_eq!(c.lease_set(t + 1, b"k", &large, 0), Ok(false));
        assert!(c.ttl(b"k").is_some());
        c.lease_set(t, b"k", &large, 0).unwrap_err();
        assert!(c.ttl(b"k").is_none());
        c.set(b"k", b"new").unwrap();
        assert_eq!(c.lease_set(t, b"k", &large, 0), Ok(false));
        assert_eq!(c.get(b"k").unwrap().value(), b"new");
    }

    /// The same for what is changed in place, if its key leaves room for a value
    /// but not for the one it would have.
    #[test]
    fn a_change_with_no_space_removes_the_key() {
        let c = one_shard(1 << 20);
        let long = (0..1 << 20)
            .rev()
            .find(|&n| shard::check_fits(&vec![0; n], 1, c.capacity).is_ok())
            .unwrap();
        let key = vec![0; long];
        c.set(&key, &[1]).unwrap();
        c.incr(&key, 1, 0).unwrap_err();
        assert!(c.get(&key).is_none());
        c.set(&key, &[1]).unwrap();
        let bucket = |key| Bucket {
            key,
            capacity: 1,
            refill_us: 1_000,
        };
        c.take_tokens(&[bucket(b"b"), bucket(&key)]).unwrap_err();
        assert!(c.get(&key).is_none());
        assert!(c.get(b"b").is_none(), "nothing was taken");
    }

    /// With early refresh, the reader that draws a refresh wins the lease
    /// and the others go on reading the entry until it is refreshed.
    #[test]
    fn early_refresh_takes_a_lease_and_the_rest_keep_reading() {
        let c = one_shard(1 << 20);
        c.set_ex(b"e", b"old", Ttl::with_early(60_000, 1_000))
            .unwrap();
        // 100 ms out: nearly every read draws a refresh.
        c.advance(59_900);
        let mut token = None;
        let mut hits = 0;
        for _ in 0..1_000 {
            match lease(&c, b"e", 5_000) {
                Ok(v) => {
                    assert_eq!(v, b"old");
                    hits += 1;
                }
                Err(Leased::Won(t)) => {
                    assert!(token.is_none(), "won twice");
                    token = Some(t);
                }
                Err(_) => panic!("no wait or miss while there is an entry"),
            }
        }
        assert_eq!(hits, 999);
        let t = token.unwrap();
        assert_eq!(c.lease_set(t, b"e", b"new", 60_000), Ok(true));
        assert_eq!(lease(&c, b"e", 5_000).ok(), Some(b"new".to_vec()));
    }

    /// Readers that drew a refresh of the same entry, one of whom has stored
    /// the new value before the other asks for the lease: that one reads it.
    #[test]
    fn a_refreshed_value_is_not_leased_for_the_draw_before() {
        let c = one_shard(1 << 20);
        c.set_ex(b"e", b"old", Ttl::with_early(60_000, 1_000))
            .unwrap();
        let guard = epoch::pin();
        let (shard, hash) = c.locate(b"e");
        let drew = shard.get(hash, b"e", &guard).unwrap();
        let ask = || shard.lease(hash, b"e", Some(&drew), c.now(), 5_000, &guard);
        let Err(lease::Grant::Won(t)) = ask() else {
            panic!("no lease won");
        };
        assert_eq!(c.lease_set(t, b"e", b"new", 0), Ok(true));
        match ask() {
            Ok(e) => assert_eq!(e.value(), b"new"),
            Err(g) => panic!("{g:?} for a value just stored"),
        }
    }

    /// EXPIRE sets, replaces and (with 0) takes off a TTL, PERSIST takes it
    /// off, TTL reads it back; none of them finds an absent or expired key.
    #[test]
    fn expire_persist_and_ttl() {
        let c = one_shard(1 << 20);
        assert!(!c.expire(b"k", 100));
        assert!(!c.persist(b"k"));
        assert_eq!(c.ttl(b"k"), None);
        c.set(b"k", b"v").unwrap();
        assert_eq!(c.ttl(b"k"), Some(None));
        // The machine's clock runs too: the deadline, and the TTL read back,
        // are to the millisecond between the readings around each call.
        let expire = |ttl| {
            let from = c.now();
            assert!(c.expire(b"k", ttl));
            (from + ttl, c.now() + ttl)
        };
        let check = |(first, last): (u64, u64)| {
            let from = c.now();
            let left = c.ttl(b"k").unwrap().unwrap().get();
            let to = c.now();
            assert!((first - to..=last - from).contains(&left), "{left}");
        };
        let deadline = expire(100_000);
        check(deadline);
        c.advance(40_000);
        check(deadline);
        // Later, then sooner: the last one counts.
        expire(1_000_000);
        let deadline = expire(60_000);
        c.advance(50_000);
        assert_eq!(c.get(b"k").unwrap().value(), b"v", "the value is kept");
        check(deadline);
        assert!(c.persist(b"k"));
        assert_eq!(c.ttl(b"k"), Some(None));
        c.advance(1_000_000);
        assert_eq!(c.get(b"k").unwrap().value(), b"v");
        assert!(c.expire(b"k", 60_000));
        assert!(c.expire(b"k", 0), "0 is no expiry, as in a SETEX");
        assert_eq!(c.ttl(b"k"), Some(None));
        // Past the deadline: absent to all three, and no TTL brings it back.
        assert!(c.expire(b"k", 5));
        c.advance(5);
        assert!(!c.expire(b"k", 1_000));
        assert!(!c.persist(b"k"));
        assert_eq!(c.ttl(b"k"), None);
        assert!(c.get(b"k").is_none());
        // A TTL as long as the clock allows, or longer, is kept as the
        // latest deadline.
        c.set(b"k", b"v").unwrap();
        assert!(c.expire(b"k", u64::MAX));
        assert!(c.ttl(b"k").unwrap().is_some());
        // Looks and TTL changes are not reads: no hit or miss counted.
        let s = c.stats();
        assert_eq!((s.get_hits, s.get_misses), (2, 1));
    }

    /// A reader that saw the old deadline pass and goes to reclaim the
    /// entry after an EXPIRE extended it leaves it be: the EXPIRE that
    /// answered true holds.
    #[test]
    fn a_reader_racing_expire_does_not_reclaim_the_entry() {
        let c = one_shard(1 << 20);
        // The clock is the machine's, plus `advance`: 10 s to the deadline,
        // so that a slow run does not reach it before the EXPIRE.
        c.set_ex(b"k", b"v", 10_000).unwrap();
        let guard = epoch::pin();
        let (shard, hash) = c.locate(b"k");
        let seen = shard.get(hash, b"k", &guard).unwrap();
        assert!(c.expire(b"k", 3_600_000));
        // The reader looked at the old deadline, before the store, and
        // reclaims after it.
        c.advance(10_000);
        c.reap(shard, &seen, &guard);
        assert_eq!(c.get(b"k").unwrap().value(), b"v");
        assert_eq!(c.stats().expired, 0);
    }

    /// An entry given a deadline in place is reclaimed like one written
    /// with it: by the crawler in a shard that had no TTL before, and in
    /// blocks whose bounds the crawler had set for later deadlines.
    #[test]
    fn the_crawler_reclaims_what_expire_gave_a_deadline() {
        let c = Cache::for_tests(64 << 20, 4);
        let mut crawler = c.crawler();
        for i in 0..8_000u32 {
            c.set(format!("p{i}").as_bytes(), b"v").unwrap();
        }
        assert!(!crawler.step(&c), "no shard has a TTL entry");
        for i in (0..8_000u32).step_by(2) {
            assert!(c.expire(format!("p{i}").as_bytes(), 1_000));
        }
        c.advance(1_000);
        while crawler.step(&c) {}
        assert_eq!(c.len(), 4_000);
        assert_eq!(c.stats().expired, 4_000);

        // Bounds set for an hour from now, then a deadline far sooner.
        for i in 0..8_000u32 {
            c.set_ex(format!("q{i}").as_bytes(), b"v", 3_600_000)
                .unwrap();
        }
        c.advance(CRAWL_MAX_WAIT);
        while crawler.step(&c) {}
        assert_eq!(c.len(), 12_000);
        for i in (0..8_000u32).step_by(4) {
            assert!(c.expire(format!("q{i}").as_bytes(), 10));
        }
        c.advance(CRAWL_MAX_WAIT);
        while crawler.step(&c) {}
        assert_eq!(c.len(), 10_000);
        assert_eq!(c.stats().expired, 6_000);
    }

    /// A shard's purge before an eviction finds an entry EXPIRE made due
    /// sooner than anything it had seen, and reclaims it rather than evict
    /// a live one.
    #[test]
    fn eviction_reclaims_what_expire_made_due_first() {
        let c = one_shard(1 << 20);
        let v = [0u8; 1_000];
        let mut i = 0u32;
        while c.stats().evictions == 0 {
            c.set(&i.to_le_bytes(), &v).unwrap();
            i += 1;
        }
        let n = c.len();
        // The newest half, which eviction reaches last, made due at once.
        let first = i - n as u32 / 2;
        for k in first..i {
            assert!(c.expire(&k.to_le_bytes(), 1));
        }
        c.advance(1);
        let evicted = c.stats().evictions;
        for k in i..i + n as u32 / 4 {
            c.set(&k.to_le_bytes(), &v).unwrap();
        }
        let s = c.stats();
        assert!(s.expired > 0, "nothing reclaimed");
        assert!(
            s.evictions - evicted < n as u64 / 8,
            "{} evicted while expired entries waited",
            s.evictions - evicted
        );
    }

    /// EXPIRE leaves a lease on the key alone, as memcached's touch leaves
    /// its win token: the refill still lands, and readers still wait or
    /// read meanwhile. The early refresh window stays with the entry.
    #[test]
    fn expire_leaves_a_lease_and_the_window_alone() {
        let c = one_shard(1 << 20);
        c.set_ex(b"e", b"old", Ttl::with_early(60_000, 1_000))
            .unwrap();
        c.advance(59_900);
        let t = loop {
            if let Err(Leased::Won(t)) = lease(&c, b"e", 5_000) {
                break t;
            }
        };
        assert!(c.expire(b"e", 60_000));
        assert!(c.get(b"e").unwrap().early() > 0, "the window is kept");
        assert!(c.persist(b"e"));
        assert!(c.get(b"e").unwrap().early() > 0);
        // Without a deadline the window draws nothing: every read hits.
        for _ in 0..1_000 {
            assert_eq!(lease(&c, b"e", 5_000).ok(), Some(b"old".to_vec()));
        }
        assert_eq!(c.lease_set(t, b"e", b"new", 0), Ok(true));
        assert_eq!(c.get(b"e").unwrap().value(), b"new");
    }

    /// A refresh is an ordinary write: it replaces the entry, window and all.
    #[test]
    fn writes_replace_the_window() {
        // 60 s is over 37 windows: no read here can draw an early miss.
        let c = one_shard(1 << 20);
        c.set_ex(b"k", b"1", Ttl::with_early(60_000, 500)).unwrap();
        c.set_ex(b"k", b"2", 60_000).unwrap();
        assert_eq!(c.get(b"k").unwrap().early(), 0);
        c.set_many([(&b"k"[..], &b"3"[..], Ttl::with_early(60_000, 500))])
            .unwrap();
        assert!(c.get(b"k").unwrap().early() > 0);
        c.set(b"k", b"4").unwrap();
        assert_eq!(c.get(b"k").unwrap().early(), 0);
        let mut v = c.vacant(b"k", 1, Ttl::with_early(60_000, 500)).unwrap();
        v.extend(b"5");
        c.insert(v).unwrap();
        let e = c.get(b"k").unwrap();
        assert_eq!((&*e.value(), e.key()), (&b"5"[..], &b"k"[..]));
        assert!(e.early() > 0 && e.deadline() > 0);
    }

    /// A TTL too long for the header is as good as none.
    #[test]
    fn huge_ttls_saturate() {
        let c = one_shard(1 << 20);
        c.set_ex(b"k", b"v", u64::MAX).unwrap();
        assert_eq!(c.get(b"k").unwrap().deadline(), MAX_DEADLINE);
        c.advance(1 << 39);
        assert!(c.get(b"k").is_some());
        assert_eq!(deadline(10, || 5), 15);
        assert_eq!(deadline(10, || u64::MAX - 1), MAX_DEADLINE);
        assert_eq!(deadline(0, || unreachable!()), 0);
    }

    /// An entry larger than the cache is refused, rather than stored at the cost of
    /// every other entry.
    #[test]
    fn an_entry_larger_than_the_cache_is_refused() {
        let c = Cache::for_tests(8 << 20, 1);
        for i in 0..1_000u32 {
            c.set(&i.to_be_bytes(), b"v").unwrap();
        }
        let big = vec![0u8; 8 << 20];
        assert!(c.set(b"big", &big).is_err());
        assert!(c.vacant(b"big", big.len(), 0).is_err());
        assert!(c.set_many([(&b"big"[..], &big[..], 0u64)]).is_err());
        assert_eq!(c.len(), 1_000, "nothing evicted");
        assert!(c.set(b"small", &big[..(8 << 20) - 8192]).is_ok());
    }

    /// A budget that memory outside the entries once squeezed comes back for
    /// entries so large that a few of them leave the cache short of it.
    #[test]
    fn a_squeezed_budget_comes_back_for_large_entries() {
        alone("a_squeezed_budget_comes_back_for_large_entries", || {
            let c = Cache::for_tests(64 << 20, 4);
            c.set_budget(32 << 20);
            let large = vec![1u8; 3 << 20];
            for i in 0..200u32 {
                c.set(&i.to_be_bytes(), &large).unwrap();
                epoch::pin().flush();
                c.rebalance();
            }
            let budget = c.budget.load(Relaxed);
            assert!(budget > 56 << 20, "{budget} of {}", c.capacity);
        });
    }

    /// The crawler reclaims expired entries nobody reads, and a cache
    /// without TTLs gives it nothing to do.
    #[test]
    fn crawler_reclaims_unread_expired_entries() {
        let c = Cache::for_tests(64 << 20, 4);
        let mut crawler = c.crawler();
        for i in 0..5_000u32 {
            c.set(format!("p{i}").as_bytes(), b"v").unwrap();
        }
        assert!(!crawler.step(&c), "no shard has a TTL entry");
        // One deadline for all, a second off once they are written, however
        // long that takes.
        let deadline = c.now() + 600_000;
        for i in 0..20_000u32 {
            let ttl = deadline - c.now();
            c.set_ex(format!("t{i}").as_bytes(), b"v", ttl).unwrap();
        }
        c.advance(deadline - 1_000 - c.now());
        let used = c.used_bytes();
        // Nothing expired yet: one pass over every shard reclaims nothing.
        while crawler.step(&c) {}
        assert_eq!(c.len(), 25_000);
        // Having found nothing, the next pass waits twice the minimum, even
        // though the entries have expired meanwhile.
        assert!(crawler.sched.iter().all(|s| s.wait == 2 * CRAWL_MIN_WAIT));
        c.advance(1_500);
        assert!(!crawler.step(&c));
        assert_eq!(c.len(), 25_000);
        c.advance(1_000);
        let mut steps = 1;
        while crawler.step(&c) {
            steps += 1;
        }
        assert!(steps >= 20_000 / 4 / CRAWL_CHUNK, "chunked: {steps} steps");
        assert_eq!(c.len(), 5_000);
        assert_eq!(c.stats().expired, 20_000);
        assert!(c.used_bytes() < used / 3);
        // Having found plenty, each shard is due again at the minimum wait.
        assert!(crawler.sched.iter().all(|s| s.wait == CRAWL_MIN_WAIT));
        // A pass that finds nothing backs off.
        c.advance(CRAWL_MIN_WAIT);
        while crawler.step(&c) {}
        assert!(crawler.sched.iter().all(|s| s.wait == 2 * CRAWL_MIN_WAIT));
    }

    /// A resize that writes stopped moving along, in a cache that is only
    /// read from then on, is finished by what the background thread runs.
    #[test]
    fn a_resize_no_write_moves_is_finished_in_the_background() {
        let c = Cache::for_tests(256 << 20, 1);
        let g = epoch::pin();
        let mut i = 0u32;
        while !c.shards[0].index_migrating(&g) {
            c.set(&i.to_le_bytes(), b"v").unwrap();
            i += 1;
        }
        drop(g);
        while c.migrate() {}
        let g = epoch::pin();
        assert!(!c.shards[0].index_migrating(&g));
        for k in 0..i {
            assert!(c.get_in(&k.to_le_bytes(), &g).is_some(), "{k} lost");
        }
    }

    /// The crawler thread, working in bursts, reclaims a mass of expired
    /// entries nobody reads within a few passes.
    #[test]
    fn spawned_crawler_reclaims_in_the_background() {
        alone("spawned_crawler_reclaims_in_the_background", || {
            let c = Arc::new(Cache::for_tests(64 << 20, 4));
            let t = spawn_crawler(&c).unwrap();
            for i in 0..100_000u32 {
                c.set_ex(&i.to_le_bytes(), b"v", 50).unwrap();
            }
            let end = Instant::now() + Duration::from_secs(20);
            // Not until the cache is empty: the last hold of a mutex is counted
            // when it ends, which is after its last entry has left.
            while c.stats().expired < 100_000 && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(20));
            }
            assert!(c.is_empty(), "{} left", c.len());
            assert_eq!(c.stats().expired, 100_000);
            drop(c);
            t.join().unwrap();
        });
    }

    /// Replacing large values retires them in batches; enough of them must
    /// reach the flush threshold and hand the bag to the collector.
    #[test]
    fn large_retirements_are_batched_then_flushed() {
        let c = Cache::for_tests(64 << 20, 1);
        let big = vec![1u8; 2048];
        for _ in 0..(FLUSH_ENTRIES + 8) {
            c.set(b"k", &big).unwrap();
        }
        let huge = vec![2u8; FLUSH_BYTES / 2 + 1];
        for _ in 0..3 {
            c.set(b"h", &huge).unwrap();
        }
        assert_eq!(c.len(), 2);
    }
}
