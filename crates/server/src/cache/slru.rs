//! One shard of the segmented LRU, modelled on memcached's (1.5+ default,
//! `items.c`): the cuckoo [`Index`] for a slice of the key space plus three
//! queues, HOT, WARM and COLD, guarded with the index's single writer by one
//! mutex.
//!
//! - New entries enter HOT. HOT and WARM are capped at 20 % and 40 % of the
//!   shard's live bytes, and at an idle age of 0.2x / 2x that of the COLD
//!   tail; past either cap their tail drops to COLD. Eviction takes the COLD
//!   tail.
//! - An entry needs two hits to become ACTIVE (the first only marks it
//!   FETCHED); after that one hit keeps it active. An active HOT tail moves to
//!   WARM, an active WARM tail goes back to the WARM head, an active COLD entry
//!   moves to WARM. Every move clears ACTIVE.
//!
//! Reads never take the mutex: they hit the index and set the hit flags with
//! relaxed atomics. memcached moves a COLD hit to WARM through a per-thread
//! bump buffer that its maintainer thread drains; here the move happens when
//! the entry reaches the COLD tail, which keeps reads lock-free and every
//! queue a plain FIFO. The maintainer's HOT/WARM juggling runs inline after
//! each write. Ages are counted in writes to the shard, not seconds.
//!
//! Entries are immutable once created apart from those flags; removing one
//! marks it dead and it is skipped lazily when it reaches the head of its
//! queue. Dead bytes are tracked and the queues are compacted when they
//! accumulate.

use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::atomic::{
    AtomicU8, AtomicU32, AtomicU64, AtomicUsize,
    Ordering::{Acquire, Relaxed, Release},
};

use crossbeam_epoch::Guard;
use parking_lot::Mutex;

use super::key::Key;
use super::slab;
use super::table::{EntryRef, Index, Writer, retire};

/// Approximate per-entry bookkeeping overhead in bytes (Arc, atomics, index slot).
const ENTRY_OVERHEAD: usize = 128;

/// memcached's `hot_lru_pct` / `warm_lru_pct`: share of live bytes HOT and
/// WARM may hold before their tails drop to COLD.
const HOT_PCT: usize = 20;
const WARM_PCT: usize = 40;
/// memcached's `hot_max_factor` (0.2) and `warm_max_factor` (2.0) as
/// fractions: an entry idle longer than this multiple of the COLD tail's
/// age drops to COLD.
const HOT_AGE: (u32, u32) = (1, 5);
const WARM_AGE: (u32, u32) = (2, 1);
/// Entries one `lru_pull_tail` call looks at, as in memcached.
const PULL_TRIES: usize = 5;
/// Cap on HOT/WARM juggling rounds per write (memcached's maintainer: 500).
const JUGGLE_MAX: usize = 500;

/// Hit flags (`Meta::flags`).
const FETCHED: u8 = 1;
const ACTIVE: u8 = 2;

/// Queue an entry is in (`Meta::lru`); `DEAD` once it left the index.
const DEAD: u8 = 0;
const HOT: u8 = 1;
const WARM: u8 = 2;
const COLD: u8 = 3;

/// An entry whose cost exceeds the byte budget of the shard it hashes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("entry of {cost} bytes exceeds the per-shard capacity of {capacity} bytes")]
pub struct TooLarge {
    pub cost: usize,
    pub capacity: usize,
}

/// What a write handed to the epoch collector, split by size class because
/// the cache flushes small retirements eagerly and batches large ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Retired {
    /// Entries whose value is shorter than [`NT_MIN`].
    pub small: usize,
    /// Entries with values of at least [`NT_MIN`], and their total cost.
    pub large: usize,
    pub large_bytes: usize,
}

impl Retired {
    #[inline]
    fn one(e: &Entry) -> Self {
        let cost = e.cost();
        if e.value().len() < NT_MIN {
            Self {
                small: 1,
                ..Self::default()
            }
        } else {
            Self {
                large: 1,
                large_bytes: cost,
                small: 0,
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
    }
}

/// Per-entry metadata stored in front of the key and value bytes.
pub struct Meta {
    key: Key,
    hash: u64,
    /// [`FETCHED`] / [`ACTIVE`]; set by readers, cleared under the mutex.
    flags: AtomicU8,
    /// [`HOT`], [`WARM`], [`COLD`] or [`DEAD`]; written under the mutex.
    lru: AtomicU8,
    /// Shard clock at the last write or activating hit (memcached `it->time`).
    time: AtomicU32,
    /// Slab class of the allocation, or [`GLIBC_CLASS`] for an entry too
    /// large for the slab, so `Drop` knows where to return it.
    class: u8,
}

/// Allocation header of an entry: refcount, value length, metadata. The
/// value bytes follow immediately; the header is 64 bytes, so they start on
/// a cache line of their own.
#[repr(C)]
struct Header {
    rc: AtomicUsize,
    len: usize,
    meta: Meta,
}

const HEADER: usize = std::mem::size_of::<Header>();
const _: () = assert!(HEADER == 64, "entry header must be exactly one cache line");
/// Values at least this long are copied with non-temporal stores: their
/// destination is a cold, recycled chunk, and streaming past the cache
/// avoids a read-for-ownership per line (2-3x faster on 1-4 KiB copies).
const NT_MIN: usize = 1024;

/// A cached item: refcount, metadata, key and value live in one allocation
/// (plus one more for keys longer than [`super::key::INLINE`]) so a hit
/// touches one or two adjacent cache lines. Thin (one pointer) so an index
/// slot can hold it, immutable once built, atomically refcounted.
pub struct Entry(NonNull<Header>);

// SAFETY: the allocation is immutable after construction apart from atomics.
unsafe impl Send for Entry {}
unsafe impl Sync for Entry {}

impl AsRef<[u8]> for Entry {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.value()
    }
}

impl Clone for Entry {
    #[inline]
    fn clone(&self) -> Self {
        let old = self.header().rc.fetch_add(1, Relaxed);
        if old > isize::MAX as usize {
            std::process::abort();
        }
        Self(self.0)
    }
}

impl Drop for Entry {
    #[inline]
    fn drop(&mut self) {
        if self.header().rc.fetch_sub(1, Release) != 1 {
            return;
        }
        std::sync::atomic::fence(Acquire);
        let len = self.header().len;
        let class = self.meta().class;
        // SAFETY: last handle; nobody else can observe the allocation.
        unsafe {
            std::ptr::drop_in_place(self.0.as_ptr());
            if class == GLIBC_CLASS {
                std::alloc::dealloc(self.0.as_ptr() as *mut u8, glibc_layout(len));
            } else {
                slab::free(self.0.cast(), class);
            }
        }
    }
}

/// [`Meta::class`] value of an entry allocated by the global allocator
/// because it is larger than the slab serves ([`slab::MAX_SLAB`]).
const GLIBC_CLASS: u8 = u8::MAX;

/// Layout of a beyond-the-slab entry: exact size, natural alignment.
#[inline]
fn glibc_layout(len: usize) -> std::alloc::Layout {
    std::alloc::Layout::from_size_align(HEADER + len, std::mem::align_of::<Header>())
        .expect("entry size overflow")
}

impl Entry {
    pub(super) fn new(key: Key, value: &[u8], hash: u64) -> Self {
        // The slab serves every size it covers 64-byte aligned from huge
        // pages; only entries beyond it go to the global allocator.
        let (p, class) = if let Some((p, class)) = slab::alloc(HEADER + value.len()) {
            (p.cast::<Header>(), class)
        } else {
            let layout = glibc_layout(value.len());
            // SAFETY: `layout` is nonzero-sized.
            let p = unsafe { std::alloc::alloc(layout) } as *mut Header;
            let Some(p) = NonNull::new(p) else {
                std::alloc::handle_alloc_error(layout)
            };
            (p, GLIBC_CLASS)
        };
        // SAFETY: the chunk holds `HEADER + value.len()` bytes; the header
        // is written before use and the value bytes are fully initialised
        // by `copy_value`.
        unsafe {
            p.as_ptr().write(Header {
                rc: AtomicUsize::new(1),
                len: value.len(),
                meta: Meta {
                    key,
                    hash,
                    flags: AtomicU8::new(0),
                    lru: AtomicU8::new(HOT),
                    time: AtomicU32::new(0),
                    class,
                },
            });
            copy_value(p.as_ptr().cast::<u8>().add(HEADER), value);
            Self(p)
        }
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: valid for the life of any handle.
        unsafe { self.0.as_ref() }
    }

    #[inline]
    fn meta(&self) -> &Meta {
        &self.header().meta
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        self.meta().key.as_slice()
    }

    #[inline]
    pub fn value(&self) -> &[u8] {
        // SAFETY: `len` initialised bytes follow the header.
        unsafe {
            std::slice::from_raw_parts(self.0.as_ptr().cast::<u8>().add(HEADER), self.header().len)
        }
    }

    /// Hint the CPU to fetch this entry's header and the first few data lines.
    #[inline]
    pub fn prefetch(&self) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            let p = self.0.as_ptr() as *const i8;
            let lines = (self.header().len / 64).min(3) + 1;
            // SAFETY: prefetch is a pure hint; it never faults or dereferences.
            unsafe {
                for i in 0..lines {
                    _mm_prefetch(p.add(i * 64), _MM_HINT_T0);
                }
            }
        }
    }

    /// Hint the CPU to fetch only the header line: enough for `live`,
    /// `freq` and [`cost`](Self::cost), which is all a queue walk reads —
    /// [`prefetch`](Self::prefetch) would pull value lines in for nothing.
    #[inline]
    pub(super) fn prefetch_header(&self) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: prefetch is a pure hint; it never faults or dereferences.
        unsafe {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            _mm_prefetch(self.0.as_ptr() as *const i8, _MM_HINT_T0);
        }
    }

    #[inline]
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.0 == b.0
    }

    #[inline]
    fn cost(&self) -> usize {
        self.key().len() + self.value().len() + ENTRY_OVERHEAD
    }

    #[inline]
    pub(super) fn hash(&self) -> u64 {
        self.meta().hash
    }

    #[inline]
    pub(super) fn into_raw(self) -> *const std::ffi::c_void {
        let p = self.0.as_ptr() as *const std::ffi::c_void;
        std::mem::forget(self);
        p
    }

    /// # Safety
    /// `p` must come from [`Entry::into_raw`] and the handle must not be
    /// reconstructed more times than it was leaked (use `ManuallyDrop` for
    /// borrowed views).
    #[inline]
    pub(super) unsafe fn from_raw(p: *const std::ffi::c_void) -> Self {
        Self(unsafe { NonNull::new_unchecked(p as *mut Header) })
    }

    #[inline]
    pub(super) fn as_ptr(&self) -> *const std::ffi::c_void {
        self.0.as_ptr() as *const std::ffi::c_void
    }

    #[inline]
    fn flags(&self) -> &AtomicU8 {
        &self.meta().flags
    }

    #[inline]
    fn lru(&self) -> &AtomicU8 {
        &self.meta().lru
    }

    #[inline]
    fn live(&self) -> bool {
        self.lru().load(Relaxed) != DEAD
    }

    #[inline]
    fn age(&self, now: u32) -> u32 {
        now.wrapping_sub(self.meta().time.load(Relaxed))
    }

    /// Record a hit (memcached `do_item_bump`): the first marks the entry
    /// FETCHED, the next makes it ACTIVE. Activating a HOT or WARM entry
    /// refreshes its age; a COLD one keeps it until the tail walk moves it.
    #[inline]
    pub(super) fn touch(&self, now: u32) {
        let f = self.flags().load(Relaxed);
        if f & ACTIVE != 0 {
            return;
        }
        if f & FETCHED == 0 {
            self.flags().fetch_or(FETCHED, Relaxed);
            return;
        }
        self.flags().fetch_or(ACTIVE, Relaxed);
        if self.lru().load(Relaxed) != COLD {
            self.meta().time.store(now, Relaxed);
        }
    }

    /// Clear ACTIVE, reporting whether it was set.
    #[inline]
    fn take_active(&self) -> bool {
        self.flags().fetch_and(!ACTIVE, Relaxed) & ACTIVE != 0
    }
}

/// Copy `src` to `dst`, streaming large values past the cache.
///
/// # Safety
/// `dst` must be valid for `src.len()` writes.
#[inline]
unsafe fn copy_value(dst: *mut u8, src: &[u8]) {
    #[cfg(target_arch = "x86_64")]
    if src.len() >= NT_MIN && std::is_x86_feature_detected!("avx") {
        return unsafe { copy_nontemporal(dst, src) };
    }
    unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), dst, src.len()) }
}

/// # Safety
/// `dst` must be valid for `src.len()` writes; requires AVX.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
unsafe fn copy_nontemporal(dst: *mut u8, src: &[u8]) {
    use std::arch::x86_64::{__m256i, _mm_sfence, _mm256_loadu_si256, _mm256_stream_si256};
    const V: usize = 32;
    let head = dst.align_offset(V).min(src.len());
    let body = (src.len() - head) / V * V;
    unsafe {
        std::ptr::copy_nonoverlapping(src.as_ptr(), dst, head);
        let (s, d) = (src.as_ptr().add(head), dst.add(head));
        let mut i = 0;
        while i < body {
            let v = _mm256_loadu_si256(s.add(i) as *const __m256i);
            _mm256_stream_si256(d.add(i) as *mut __m256i, v);
            i += V;
        }
        _mm_sfence();
        let done = head + body;
        std::ptr::copy_nonoverlapping(src.as_ptr().add(done), dst.add(done), src.len() - done);
    }
}

struct Queues {
    /// Proof of exclusive index write access; lives inside the mutex.
    w: Writer,
    /// HOT, WARM, COLD, indexed by `lru - 1`; head is the tail end in
    /// memcached's terms (the next entry to leave).
    q: [VecDeque<Entry>; 3],
    /// Bytes of live entries in each queue.
    bytes: [usize; 3],
    /// Bytes of live entries across all queues.
    used: usize,
    /// Bytes held by dead entries still sitting in a queue.
    dead_bytes: usize,
}

impl Queues {
    #[inline]
    fn queue(&mut self, lru: u8) -> &mut VecDeque<Entry> {
        &mut self.q[lru as usize - 1]
    }

    /// Pop dead entries off the head of `lru`, returning what that released.
    fn skip_dead(&mut self, lru: u8) -> Retired {
        let mut r = Retired::default();
        while let Some(e) = self.queue(lru).front() {
            if e.live() {
                break;
            }
            let e = self.queue(lru).pop_front().unwrap();
            self.dead_bytes -= e.cost();
            r += Retired::one(&e);
        }
        r
    }

    /// Append `e` (already popped from its queue) to `to`, updating the
    /// per-queue byte counts.
    fn relink(&mut self, e: Entry, to: u8) {
        let cost = e.cost();
        let from = e.lru().load(Relaxed);
        self.bytes[from as usize - 1] -= cost;
        self.bytes[to as usize - 1] += cost;
        e.lru().store(to, Relaxed);
        self.queue(to).push_back(e);
    }
}

/// Per-shard operation counters, summed by [`Cache::stats`](super::Cache::stats).
/// On a line pair of their own (the alignment, inside the 128-aligned
/// [`Shard`]) so the hits readers write never touch the index or queue lines.
#[derive(Default)]
#[repr(align(128))]
pub(super) struct ShardStats {
    pub(super) get_hits: AtomicU64,
    pub(super) get_misses: AtomicU64,
    pub(super) del_hits: AtomicU64,
    pub(super) del_misses: AtomicU64,
    pub(super) evictions: AtomicU64,
}

impl ShardStats {
    /// Add a batch's worth of GET outcomes; zeros skip the shared line.
    #[inline]
    pub(super) fn count_gets(&self, hits: u64, misses: u64) {
        if hits > 0 {
            self.get_hits.fetch_add(hits, Relaxed);
        }
        if misses > 0 {
            self.get_misses.fetch_add(misses, Relaxed);
        }
    }

    /// Add a batch's worth of DEL outcomes; zeros skip the shared line.
    #[inline]
    pub(super) fn count_dels(&self, hits: u64, misses: u64) {
        if hits > 0 {
            self.del_hits.fetch_add(hits, Relaxed);
        }
        if misses > 0 {
            self.del_misses.fetch_add(misses, Relaxed);
        }
    }
}

/// Aligned so consecutive shards in the cache's slice never share a cache
/// line (at 128 bytes, also not an adjacent-line prefetch pair): one shard's
/// writer counters must not evict the line another shard's readers need.
/// Field order keeps the index's reader-hot line first and the mutex, queues
/// and budgets (writer-only) after it, with the stats line last.
#[repr(C, align(128))]
pub struct Shard {
    index: Index,
    q: Mutex<Queues>,
    capacity: usize,
    /// Logical clock: one tick per write, the unit of every age.
    clock: AtomicU32,
    pub(super) stats: ShardStats,
}

/// What one look at a queue's tail did.
#[derive(PartialEq, Eq)]
enum Pull {
    /// Nothing moved: the tail is within its limits or the queue is empty.
    Idle,
    /// Entries moved between queues.
    Moved,
}

impl Shard {
    /// `capacity` is the byte budget of live entries.
    pub fn new(capacity: usize) -> Self {
        Self {
            index: Index::new(),
            q: Mutex::new(Queues {
                w: Writer::new(),
                q: Default::default(),
                bytes: [0; 3],
                used: 0,
                dead_bytes: 0,
            }),
            capacity,
            clock: AtomicU32::new(0),
            stats: ShardStats::default(),
        }
    }

    /// The shard clock, for [`Entry::touch`].
    #[inline]
    pub(super) fn now(&self) -> u32 {
        self.clock.load(Relaxed)
    }

    #[inline]
    pub fn prefetch(&self, hash: u64, guard: &Guard) {
        self.index.prefetch(hash, guard);
    }

    #[inline]
    pub fn prefetch_entries(&self, hash: u64, guard: &Guard) {
        self.index.prefetch_entries(hash, guard);
    }

    #[inline]
    pub fn get<'g>(&self, hash: u64, key: &[u8], guard: &'g Guard) -> Option<EntryRef<'g>> {
        self.index.get(hash, key, guard)
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Whether an entry for `key`/`value` can ever be resident here. Every
    /// shard has the same capacity, so one shard answers for all.
    pub fn check_fits(&self, key: &[u8], value: &[u8]) -> Result<(), TooLarge> {
        let cost = key.len() + value.len() + ENTRY_OVERHEAD;
        if cost > self.capacity {
            return Err(TooLarge {
                cost,
                capacity: self.capacity,
            });
        }
        Ok(())
    }

    /// Insert or replace. Returns what was retired (replaced or evicted)
    /// under `guard`. Callers are expected to have run
    /// [`check_fits`](Self::check_fits); an oversized entry is stored anyway
    /// and simply evicts everything else.
    pub fn set(&self, key: &[u8], value: &[u8], hash: u64, guard: &Guard) -> Retired {
        let entry = Entry::new(Key::new(key), value, hash);
        let cost = entry.cost();
        let mut retired = Retired::default();

        let mut q = self.q.lock();
        let now = self.clock.load(Relaxed).wrapping_add(1);
        self.clock.store(now, Relaxed);
        entry.meta().time.store(now, Relaxed);
        // Replace first: the old entry's budget is released before deciding
        // how much to evict, so overwriting a key at full capacity does not
        // evict `cost` bytes of neighbours on top of the entry it replaces.
        // The new entry is not in any queue yet, so eviction cannot reach it.
        if let Some(old) = self.index.insert(&mut q.w, hash, entry.clone(), guard) {
            self.kill(&mut q, &old);
            retired += Retired::one(&old);
            retire(old, guard);
        }
        // memcached `do_item_alloc_pull`: evict the COLD tail; with COLD
        // empty, drain HOT (then WARM) into it and try again.
        while q.used + cost > self.capacity {
            if let Some(r) = self.evict_cold(&mut q, now, guard) {
                retired += r;
            } else if self.pull(&mut q, HOT, 0, 0, now) == Pull::Idle
                && self.pull(&mut q, WARM, 0, 0, now) == Pull::Idle
            {
                break;
            }
        }
        q.used += cost;
        q.bytes[HOT as usize - 1] += cost;
        q.queue(HOT).push_back(entry);
        retired += self.juggle(&mut q, now);
        self.maybe_compact(&mut q);
        retired
    }

    /// Remove `key`, returning what was retired if it was present.
    pub fn del(&self, hash: u64, key: &[u8], guard: &Guard) -> Option<Retired> {
        let mut q = self.q.lock();
        let e = self.index.remove(&mut q.w, hash, key, guard)?;
        self.kill(&mut q, &e);
        let r = Retired::one(&e);
        retire(e, guard);
        self.maybe_compact(&mut q);
        Some(r)
    }

    pub fn used_bytes(&self) -> usize {
        self.q.lock().used
    }

    /// Mark an entry removed from the index as dead and release its budget.
    fn kill(&self, q: &mut Queues, e: &Entry) {
        let lru = e.lru().swap(DEAD, Relaxed);
        if lru != DEAD {
            let cost = e.cost();
            q.bytes[lru as usize - 1] -= cost;
            q.used -= cost;
            q.dead_bytes += cost;
        }
    }

    /// The maintainer thread's juggle (memcached `lru_maintainer_juggle`):
    /// keep HOT and WARM within their byte shares and idle ages, and move
    /// active COLD tails up to WARM.
    fn juggle(&self, q: &mut Queues, now: u32) -> Retired {
        let retired = q.skip_dead(COLD);
        // With COLD empty there is no age to compare against, so only the
        // byte shares apply. (memcached takes 0 there, which its one-second
        // clock makes harmless; with a per-write clock it would drain HOT
        // and WARM into COLD on every write until COLD fills.)
        let (hot_age, warm_age) = match q.queue(COLD).front() {
            Some(e) => {
                let cold = e.age(now) as u64;
                (
                    (cold * HOT_AGE.0 as u64 / HOT_AGE.1 as u64) as u32,
                    (cold * WARM_AGE.0 as u64 / WARM_AGE.1 as u64).min(u32::MAX as u64) as u32,
                )
            }
            None => (u32::MAX, u32::MAX),
        };
        let total = q.used;
        for _ in 0..JUGGLE_MAX {
            let mut more = self.pull(q, HOT, total, hot_age, now) == Pull::Moved
                || self.pull(q, WARM, total, warm_age, now) == Pull::Moved;
            more |= self.pull_cold(q, now) == Pull::Moved;
            if !more {
                break;
            }
        }
        retired
    }

    /// One `lru_pull_tail` on HOT or WARM: rescue active tails (HOT ones to
    /// WARM, WARM ones back to the WARM head), and drop the tail to COLD once
    /// the queue holds more than its share of `total` live bytes or the tail
    /// has been idle longer than `max_age`. `total == 0` drains it.
    fn pull(&self, q: &mut Queues, lru: u8, total: usize, max_age: u32, now: u32) -> Pull {
        let pct = if lru == HOT { HOT_PCT } else { WARM_PCT };
        let limit = total * pct / 100;
        let mut moved = Pull::Idle;
        for _ in 0..PULL_TRIES {
            // Dead entries hold no budget; dropping them is not a move.
            let _ = q.skip_dead(lru);
            let over = q.bytes[lru as usize - 1] > limit;
            let Some(e) = q.queue(lru).front() else {
                break;
            };
            if e.take_active() {
                let e = q.queue(lru).pop_front().unwrap();
                q.relink(e, WARM);
                moved = Pull::Moved;
                if lru == HOT {
                    break;
                }
            } else if over || e.age(now) > max_age {
                let e = q.queue(lru).pop_front().unwrap();
                q.relink(e, COLD);
                return Pull::Moved;
            } else {
                break;
            }
        }
        moved
    }

    /// `lru_pull_tail` on COLD without evicting: an active tail moves to
    /// WARM. This is where a COLD hit gets the move memcached's bump buffer
    /// gives it.
    fn pull_cold(&self, q: &mut Queues, now: u32) -> Pull {
        let _ = q.skip_dead(COLD);
        match q.queue(COLD).front() {
            Some(e) if e.take_active() => {
                let e = q.queue(COLD).pop_front().unwrap();
                e.meta().time.store(now, Relaxed);
                q.relink(e, WARM);
                Pull::Moved
            }
            _ => Pull::Idle,
        }
    }

    /// Evict the COLD tail, first moving any active tails up to WARM (the
    /// bump memcached would already have applied). `Some` reports what was
    /// released (dead entries popped on the way count); `None` means COLD
    /// held nothing to evict.
    fn evict_cold(&self, q: &mut Queues, now: u32, guard: &Guard) -> Option<Retired> {
        let mut retired = q.skip_dead(COLD);
        while self.pull_cold(q, now) == Pull::Moved {
            retired += q.skip_dead(COLD);
        }
        let Some(e) = q.queue(COLD).pop_front() else {
            return (retired != Retired::default()).then_some(retired);
        };
        let cost = e.cost();
        if let Some(h) = self.index.remove_if_same(&mut q.w, e.hash(), &e, guard) {
            retire(h, guard);
        }
        e.lru().store(DEAD, Relaxed);
        q.bytes[COLD as usize - 1] -= cost;
        q.used -= cost;
        self.stats.evictions.fetch_add(1, Relaxed);
        retired += Retired::one(&e);
        Some(retired)
    }

    /// Drop dead entries eagerly once they hold a quarter of the budget.
    fn maybe_compact(&self, q: &mut Queues) {
        if q.dead_bytes <= self.capacity / 4 {
            return;
        }
        for v in &mut q.q {
            compact(v);
        }
        q.dead_bytes = 0;
    }
}

/// Stable in-place removal of dead entries. Each liveness check
/// dereferences an entry, so the walk prefetches a few headers ahead to
/// overlap the misses.
fn compact(q: &mut VecDeque<Entry>) {
    const AHEAD: usize = 8;
    let s = q.make_contiguous();
    let n = s.len();
    let mut w = 0;
    for i in 0..n {
        if let Some(e) = s.get(i + AHEAD) {
            e.prefetch_header();
        }
        // SAFETY: `w <= i < n == s.len()`.
        unsafe {
            if s.get_unchecked(i).live() {
                let p = s.as_mut_ptr();
                std::ptr::swap(p.add(w), p.add(i));
                w += 1;
            }
        }
    }
    q.truncate(w);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_epoch as epoch;

    fn shard(cap: usize) -> Shard {
        Shard::new(cap)
    }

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
        s.set(&key(i), &vec![0u8; vlen], h(&key(i)), &epoch::pin());
    }

    fn get(s: &Shard, k: &[u8]) -> Option<Vec<u8>> {
        let g = epoch::pin();
        s.get(h(k), k, &g).map(|e| e.value().to_vec())
    }

    fn del(s: &Shard, k: &[u8]) -> bool {
        s.del(h(k), k, &epoch::pin()).is_some()
    }

    /// A hit, as `Cache::get` records it.
    fn hit(s: &Shard, i: usize) -> bool {
        let g = epoch::pin();
        s.get(h(&key(i)), &key(i), &g)
            .map(|e| e.touch(s.now()))
            .is_some()
    }

    fn queue_of(s: &Shard, i: usize) -> Option<u8> {
        let g = epoch::pin();
        s.get(h(&key(i)), &key(i), &g)
            .map(|e| e.lru().load(Relaxed))
    }

    /// Live entries and bytes found by walking the queues, per queue.
    fn walk(q: &Queues) -> [(usize, usize); 3] {
        let mut out = [(0, 0); 3];
        for (i, v) in q.q.iter().enumerate() {
            for e in v.iter().filter(|e| e.live()) {
                assert_eq!(
                    e.lru().load(Relaxed) as usize,
                    i + 1,
                    "entry in the wrong queue"
                );
                out[i].0 += 1;
                out[i].1 += e.cost();
            }
        }
        out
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
            slab::MAX_SLAB + 100, // beyond the slab: global-allocator path
        ] {
            let v: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            let e = Entry::new(Key::new(b"k"), &v, 7);
            assert_eq!(e.value(), &v[..]);
            assert_eq!(e.key(), b"k");
            let c = e.clone();
            assert!(Entry::ptr_eq(&e, &c));
            drop(e);
            assert_eq!(c.value(), &v[..]);
        }
    }

    #[test]
    fn get_set_del() {
        let s = shard(1 << 20);
        assert!(get(&s, b"a").is_none());
        s.set(b"a", b"1", h(b"a"), &epoch::pin());
        assert_eq!(get(&s, b"a").as_deref(), Some(&b"1"[..]));
        s.set(b"a", b"2", h(b"a"), &epoch::pin());
        assert_eq!(get(&s, b"a").as_deref(), Some(&b"2"[..]));
        assert!(del(&s, b"a"));
        assert!(!del(&s, b"a"));
        assert!(get(&s, b"a").is_none());
        assert_eq!(s.used_bytes(), 0);
    }

    #[test]
    fn respects_capacity() {
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..1000 {
            set(&s, i, 100);
        }
        assert!(s.used_bytes() <= cap);
        assert!(s.len() <= 100 && s.len() >= 90);
        assert!(get(&s, &key(999)).is_some());
        assert!(get(&s, &key(0)).is_none());
    }

    /// Keys hit throughout a long run of one-off writes stay resident: they
    /// go active, leave HOT for WARM, and keep being rescued there.
    #[test]
    fn hot_keys_survive_scan() {
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..10 {
            set(&s, i, 100);
        }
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
        assert!((0..10).all(|i| queue_of(&s, i) == Some(WARM)));
    }

    /// One hit only marks an entry FETCHED; it takes a second to activate.
    #[test]
    fn activation_needs_two_hits() {
        let s = shard(1 << 20);
        set(&s, 0, 10);
        let flags = || {
            let g = epoch::pin();
            s.get(h(&key(0)), &key(0), &g)
                .unwrap()
                .flags()
                .load(Relaxed)
        };
        assert_eq!(flags(), 0);
        hit(&s, 0);
        assert_eq!(flags(), FETCHED);
        hit(&s, 0);
        assert_eq!(flags(), FETCHED | ACTIVE);
    }

    /// Entries never hit flow HOT -> COLD and out; a COLD entry hit twice is
    /// moved to WARM instead of being evicted.
    #[test]
    fn cold_hit_moves_to_warm() {
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..60 {
            set(&s, i, 100);
        }
        assert_eq!(queue_of(&s, 0), Some(COLD), "unhit entries drop to COLD");
        hit(&s, 0);
        hit(&s, 0);
        for i in 60..200 {
            set(&s, i, 100);
        }
        assert_eq!(queue_of(&s, 0), Some(WARM));
        assert!(get(&s, &key(1)).is_none(), "unhit COLD entries are evicted");
    }

    /// HOT and WARM stay within their byte shares once the shard is full.
    #[test]
    fn segments_respect_their_shares() {
        let cap = 1000 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..20_000 {
            set(&s, i % 3000, 100);
            hit(&s, (i * 7) % 600);
        }
        let q = s.q.lock();
        let slack = ENTRY_OVERHEAD + 10 + 100;
        assert!(q.bytes[HOT as usize - 1] <= q.used * HOT_PCT / 100 + slack);
        assert!(q.bytes[WARM as usize - 1] <= q.used * WARM_PCT / 100 + slack);
        assert!(q.bytes[COLD as usize - 1] > 0);
    }

    #[test]
    fn delete_frees_budget_and_compacts() {
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..100 {
            set(&s, i, 100);
        }
        for i in 0..100 {
            assert!(del(&s, &key(i)));
        }
        assert_eq!(s.used_bytes(), 0);
        let q = s.q.lock();
        assert!(
            q.dead_bytes <= cap / 4,
            "compaction should bound dead bytes"
        );
        assert!(q.q.iter().map(VecDeque::len).sum::<usize>() <= 25);
    }

    #[test]
    fn replacing_at_full_capacity_evicts_only_the_old_entry() {
        // Ten equal entries fill the shard exactly; overwriting one with a
        // same-sized value must keep the other nine.
        let s = shard(10 * (key(0).len() + 100 + ENTRY_OVERHEAD));
        for i in 0..10 {
            set(&s, i, 100);
        }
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
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        for i in 0..1000 {
            set(&s, i, 100);
        }
        let evicted = s.stats.evictions.load(Relaxed);
        assert!(evicted >= 800, "{evicted}");
        // A same-size replacement and a delete are not evictions.
        let before = s.stats.evictions.load(Relaxed);
        set(&s, 999, 100);
        assert!(del(&s, &key(999)));
        assert_eq!(s.stats.evictions.load(Relaxed), before);
    }

    #[test]
    fn check_fits_rejects_oversized() {
        let s = shard(1000);
        assert!(s.check_fits(b"k", &[0; 100]).is_ok());
        assert!(s.check_fits(b"k", &[0; 5000]).is_err());
    }

    #[test]
    fn oversized_entry_is_only_resident() {
        let s = shard(1000);
        set(&s, 0, 100);
        set(&s, 1, 5000);
        assert!(get(&s, &key(0)).is_none());
        assert!(get(&s, &key(1)).is_some());
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn concurrent_stress() {
        let s = std::sync::Arc::new(shard(200 * 1024));
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for i in 0..20_000 {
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
        let q = s.q.lock();
        let per = walk(&q);
        for (i, &(_, bytes)) in per.iter().enumerate() {
            assert_eq!(
                bytes, q.bytes[i],
                "per-queue accounting must match live entries"
            );
        }
        assert_eq!(per.iter().map(|p| p.1).sum::<usize>(), q.used);
        assert_eq!(s.len(), per.iter().map(|p| p.0).sum::<usize>());
    }

    /// An entry idle much longer than the COLD tail has been leaves WARM
    /// even while WARM is under its byte share.
    #[test]
    fn idle_warm_entries_age_out() {
        let cap = 100 * (ENTRY_OVERHEAD + 10 + 100);
        let s = shard(cap);
        // Fill first: the byte shares are of live bytes, so in a near-empty
        // shard a single WARM entry is already over WARM's 40 %.
        for i in 1..200 {
            set(&s, i, 100);
        }
        set(&s, 0, 100);
        hit(&s, 0);
        hit(&s, 0);
        for i in 200..230 {
            set(&s, i, 100);
        }
        assert_eq!(queue_of(&s, 0), Some(WARM));
        for i in 230..2000 {
            set(&s, i, 100);
        }
        assert!(get(&s, &key(0)).is_none(), "idle WARM entry should age out");
    }
}
