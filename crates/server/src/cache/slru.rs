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
//!
//! An entry may carry a deadline (milliseconds on the [`clock`](super::clock),
//! in header bytes that were padding, so a TTL costs no memory). Readers
//! treat an entry past it as absent. It is reclaimed — removed from the
//! index, its budget released, counted as expired rather than evicted —
//! wherever the shard next meets it: at the tail of any queue (so an expired
//! entry always goes before a live one is evicted), when a reader finds it
//! and the mutex is free, or when the crawler ([`Shard::crawl`]) walks past.

use std::collections::VecDeque;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::sync::atomic::{
    AtomicBool, AtomicU8, AtomicU32, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

use crossbeam_epoch::Guard;
use parking_lot::Mutex;

use super::slab;
use super::table::{EntryRef, Index, Inserted, Writer, retire};

/// memcached's `hot_lru_pct` / `warm_lru_pct`: share of live bytes HOT and
/// WARM may hold before their tails drop to COLD.
const HOT_PCT: usize = 20;
const WARM_PCT: usize = 40;
/// memcached's `hot_max_factor` (0.2) and `warm_max_factor` (2.0): a HOT
/// entry idle longer than the COLD tail's age / 5, or a WARM one idle longer
/// than twice it, drops to COLD.
const HOT_AGE_DIVISOR: u32 = 5;
const WARM_AGE_FACTOR: u32 = 2;
/// Entries one `lru_pull_tail` call looks at, as in memcached.
const PULL_TRIES: usize = 5;
/// Cap on HOT/WARM juggling rounds per write (memcached's maintainer: 500).
const JUGGLE_MAX: usize = 500;

/// Hit flags (`Header::flags`).
const FETCHED: u8 = 1;
const ACTIVE: u8 = 2;

/// Queue an entry is in (`Header::lru`), also its index into
/// `Queues::q`; `DEAD` once it left the index.
const HOT: u8 = 0;
const WARM: u8 = 1;
const COLD: u8 = 2;
const DEAD: u8 = 3;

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

/// Allocation header of an entry. The key bytes follow it, then the value
/// bytes, all in one slab chunk: no fixed-size key slot, no second
/// allocation for long keys. 32 bytes, so in a 32-aligned chunk it never
/// straddles a cache line.
#[repr(C)]
struct Header {
    rc: AtomicU32,
    /// Value length; frames cap keys and values far below `u32::MAX`.
    len: u32,
    hash: u64,
    /// Shard clock at the last write or activating hit (memcached `it->time`).
    time: AtomicU32,
    klen: u32,
    /// [`FETCHED`] / [`ACTIVE`]; set by readers, cleared under the mutex.
    flags: AtomicU8,
    /// [`HOT`], [`WARM`], [`COLD`] or [`DEAD`]; written under the mutex.
    lru: AtomicU8,
    /// Slab class of the allocation, or [`GLIBC_CLASS`] for an entry too
    /// large for the slab, so `Drop` knows where to return it.
    class: u8,
    /// The deadline, a 40-bit clock reading split over what used to be the
    /// header's padding: bits 32..40 here, bits 0..32 in `deadline_lo`.
    /// Zero is no deadline.
    deadline_hi: u8,
    deadline_lo: u32,
}

const HEADER: usize = std::mem::size_of::<Header>();
const _: () = assert!(HEADER == 32, "entry header must stay 32 bytes");
/// Latest deadline a header can hold: 2^40 ms is about 34 years of uptime,
/// so a later one is as good as none.
pub const MAX_DEADLINE: u64 = (1 << 40) - 1;
/// Values at least this long are copied with non-temporal stores: their
/// destination is a cold, recycled chunk, and streaming past the cache
/// avoids a read-for-ownership per line (2-3x faster on 1-4 KiB copies).
const NT_MIN: usize = 1024;

/// Bytes an entry holds outside its own allocation: its index slot (8 bytes
/// at a load factor between 7/16 and 7/8 after doubling, ~12 on average)
/// and its queue slot (8 bytes in a [`Fifo`] block), rounded up for the
/// partly filled blocks and the old table a resize keeps until the epoch
/// frees it.
const SLOT_OVERHEAD: usize = 24;

/// What an entry of `size` allocated bytes in slab `class` (or
/// [`GLIBC_CLASS`]) is charged against the byte budget: everything it makes
/// resident, so the budget bounds the process's memory, not just payloads.
#[inline]
fn charge(size: usize, class: u8) -> usize {
    let alloc = if class == GLIBC_CLASS {
        size
    } else {
        slab::class_size(class as usize)
    };
    alloc + SLOT_OVERHEAD
}

/// [`charge`] for an entry not built yet.
#[inline]
fn cost_of(klen: usize, vlen: usize) -> usize {
    let size = HEADER + klen + vlen;
    charge(size, slab::class_of(size).map_or(GLIBC_CLASS, |c| c as u8))
}

/// A cached item: refcount, metadata, key and value live in one allocation
/// so a hit touches one or two adjacent cache lines. Thin (one pointer) so
/// an index slot can hold it, immutable once built, atomically refcounted.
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
        if old > i32::MAX as u32 {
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
        let size = HEADER + self.header().klen as usize + self.header().len as usize;
        let class = self.header().class;
        // SAFETY: last handle; nobody else can observe the allocation.
        unsafe {
            std::ptr::drop_in_place(self.0.as_ptr());
            if class == GLIBC_CLASS {
                std::alloc::dealloc(self.0.as_ptr() as *mut u8, glibc_layout(size));
            } else {
                slab::free(self.0.cast(), class);
            }
        }
    }
}

/// [`Header::class`] value of an entry allocated by the global allocator
/// because it is larger than the slab serves ([`slab::MAX_SLAB`]).
const GLIBC_CLASS: u8 = u8::MAX;

/// Layout of a beyond-the-slab entry: exact size, natural alignment.
#[inline]
fn glibc_layout(size: usize) -> std::alloc::Layout {
    std::alloc::Layout::from_size_align(size, std::mem::align_of::<Header>())
        .expect("entry size overflow")
}

impl Entry {
    /// `deadline` is a [`clock`](super::clock) reading up to
    /// [`MAX_DEADLINE`], or 0 for none.
    pub(super) fn new(key: &[u8], value: &[u8], hash: u64, deadline: u64) -> Self {
        debug_assert!(deadline <= MAX_DEADLINE);
        let (klen, len) = (
            u32::try_from(key.len()).expect("key length fits u32"),
            u32::try_from(value.len()).expect("value length fits u32"),
        );
        let size = HEADER + key.len() + value.len();
        // The slab serves every size it covers 32-byte aligned from huge
        // pages; only entries beyond it go to the global allocator.
        let (p, class) = if let Some((p, class)) = slab::alloc(size) {
            (p.cast::<Header>(), class)
        } else {
            let layout = glibc_layout(size);
            // SAFETY: `layout` is nonzero-sized.
            let p = unsafe { std::alloc::alloc(layout) } as *mut Header;
            let Some(p) = NonNull::new(p) else {
                std::alloc::handle_alloc_error(layout)
            };
            (p, GLIBC_CLASS)
        };
        // SAFETY: the chunk holds `size` bytes; the header is written
        // before use, then the key and the value fill the rest.
        unsafe {
            p.as_ptr().write(Header {
                rc: AtomicU32::new(1),
                len,
                hash,
                time: AtomicU32::new(0),
                klen,
                flags: AtomicU8::new(0),
                lru: AtomicU8::new(HOT),
                class,
                deadline_hi: (deadline >> 32) as u8,
                deadline_lo: deadline as u32,
            });
            let data = p.as_ptr().cast::<u8>().add(HEADER);
            std::ptr::copy_nonoverlapping(key.as_ptr(), data, key.len());
            copy_value(data.add(key.len()), value);
            Self(p)
        }
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: valid for the life of any handle.
        unsafe { self.0.as_ref() }
    }

    #[inline]
    fn data(&self) -> *const u8 {
        // SAFETY: the key and value bytes follow the header.
        unsafe { self.0.as_ptr().cast::<u8>().add(HEADER) }
    }

    #[inline]
    pub fn key(&self) -> &[u8] {
        // SAFETY: `klen` initialised key bytes follow the header.
        unsafe { std::slice::from_raw_parts(self.data(), self.header().klen as usize) }
    }

    #[inline]
    pub fn value(&self) -> &[u8] {
        let h = self.header();
        // SAFETY: `len` initialised value bytes follow the key.
        unsafe { std::slice::from_raw_parts(self.data().add(h.klen as usize), h.len as usize) }
    }

    /// Hint the CPU to fetch this entry's header and the first few data lines.
    #[inline]
    pub fn prefetch(&self) {
        #[cfg(target_arch = "x86_64")]
        {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            let p = self.0.as_ptr() as *const i8;
            let h = self.header();
            let lines = ((HEADER + h.klen as usize + h.len as usize) / 64).min(3) + 1;
            // SAFETY: prefetch is a pure hint; it never faults or dereferences.
            unsafe {
                for i in 0..lines {
                    _mm_prefetch(p.add(i * 64), _MM_HINT_T0);
                }
            }
        }
    }

    /// Hint the CPU to fetch only the header line: enough for the queue,
    /// flags and [`cost`](Self::cost), which is all a queue walk reads —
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

    /// The deadline, 0 for none.
    #[inline]
    pub fn deadline(&self) -> u64 {
        let h = self.header();
        ((h.deadline_hi as u64) << 32) | h.deadline_lo as u64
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

    #[inline]
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.0 == b.0
    }

    #[inline]
    fn cost(&self) -> usize {
        let h = self.header();
        charge(HEADER + h.klen as usize + h.len as usize, h.class)
    }

    #[inline]
    pub(super) fn hash(&self) -> u64 {
        self.header().hash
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
        &self.header().flags
    }

    #[inline]
    fn lru(&self) -> &AtomicU8 {
        &self.header().lru
    }

    #[inline]
    fn live(&self) -> bool {
        self.lru().load(Relaxed) != DEAD
    }

    #[inline]
    fn age(&self, now: u32) -> u32 {
        now.wrapping_sub(self.header().time.load(Relaxed))
    }

    /// Record a hit (memcached `do_item_bump`): the first marks the entry
    /// FETCHED, the next makes it ACTIVE. Activating a HOT or WARM entry
    /// refreshes its age; a COLD one keeps it until the tail walk moves it.
    #[inline]
    pub(super) fn touch(&self, clock: &AtomicU32) {
        let f = self.flags().load(Relaxed);
        if f & ACTIVE != 0 {
            return;
        }
        if f & FETCHED == 0 {
            self.flags().fetch_or(FETCHED, Relaxed);
            return;
        }
        self.flags().fetch_or(ACTIVE, Relaxed);
        // The clock is read only here: every write to the shard bumps it, so
        // loading it on every hit would pull a writer-owned line in.
        if self.lru().load(Relaxed) != COLD {
            self.header().time.store(clock.load(Relaxed), Relaxed);
        }
    }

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
    // Stream whole cache lines only. The value starts wherever the key ends,
    // so a 32-byte-aligned start can still split a line between plain and
    // streaming stores, and a partly streamed line costs a write-combining
    // flush per entry: +30-45 % per op on 1-2 KiB values when measured.
    const LINE: usize = 64;
    let head = dst.align_offset(LINE).min(src.len());
    let body = (src.len() - head) / LINE * LINE;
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

/// Entries per [`Fifo`] block: 32 KiB of handles.
const BLOCK: usize = 4096;

/// A FIFO of entry handles in fixed-size blocks. Not one `VecDeque`: a
/// queue that grows by `realloc` leaves every outgrown buffer behind as a
/// hole in glibc's thread arena (measured at ~14 B per cached entry), and
/// its capacity is up to twice its length. Blocks are all one size, so a
/// block freed at one queue's head is reused at another's tail, and a queue
/// holds at most one partly empty block at each end.
type Block = Box<[MaybeUninit<Entry>]>;

#[derive(Default)]
struct Fifo {
    blocks: VecDeque<Block>,
    /// Next slot to pop in the front block.
    head: usize,
    /// Next slot to fill in the back block.
    tail: usize,
    len: usize,
    /// Entries ever popped: the head's sequence number, so a position kept
    /// as `popped + i` survives pops (see [`Queues::crawl`]).
    popped: u64,
}

impl Fifo {
    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    /// The `i`-th entry from the head.
    #[inline]
    fn get(&self, i: usize) -> Option<&Entry> {
        if i >= self.len {
            return None;
        }
        let at = self.head + i;
        // SAFETY: the `len` slots from `head` on are initialised.
        Some(unsafe { self.blocks[at / BLOCK][at % BLOCK].assume_init_ref() })
    }

    #[inline]
    fn front(&self) -> Option<&Entry> {
        self.get(0)
    }

    #[inline]
    fn push_back(&mut self, e: Entry, spare: &mut Vec<Block>) {
        if self.blocks.is_empty() || self.tail == BLOCK {
            let b = spare.pop().unwrap_or_else(|| Box::new_uninit_slice(BLOCK));
            self.blocks.push_back(b);
            self.tail = 0;
        }
        self.blocks.back_mut().unwrap()[self.tail].write(e);
        self.tail += 1;
        self.len += 1;
    }

    #[inline]
    fn pop_front(&mut self, spare: &mut Vec<Block>) -> Option<Entry> {
        if self.len == 0 {
            return None;
        }
        // SAFETY: `len > 0`, so the head slot is initialised; advancing
        // `head` past it hands ownership to the caller.
        let e = unsafe { self.blocks[0][self.head].assume_init_read() };
        self.head += 1;
        self.len -= 1;
        self.popped += 1;
        if self.len == 0 {
            // Empty: rewind into the one remaining block.
            self.head = 0;
            self.tail = 0;
        } else if self.head == BLOCK {
            let b = self.blocks.pop_front().unwrap();
            // Keep a few empty blocks for the next tail; free the rest.
            if spare.len() < SPARE_BLOCKS {
                spare.push(b);
            }
            self.head = 0;
        }
        Some(e)
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &Entry> {
        (0..self.len).map(|i| self.get(i).unwrap())
    }
}

impl Drop for Fifo {
    fn drop(&mut self) {
        let mut spare = Vec::new();
        while self.pop_front(&mut spare).is_some() {}
    }
}

/// Empty blocks a shard keeps for reuse.
const SPARE_BLOCKS: usize = 4;

struct Queues {
    /// Proof of exclusive index write access; lives inside the mutex.
    w: Writer,
    /// HOT, WARM, COLD, indexed by [`HOT`]/[`WARM`]/[`COLD`]; a queue's
    /// front is the tail end in memcached's terms (the next entry to leave).
    q: [Fifo; 3],
    /// Empty [`Fifo`] blocks, shared by the three queues.
    spare: Vec<Block>,
    /// Bytes of live entries in each queue.
    bytes: [usize; 3],
    /// Bytes held by dead entries still sitting in a queue.
    dead_bytes: usize,
    /// What leaving the queues released since the caller last took it.
    released: Retired,
    /// Expired entries reclaimed since the shard last added them to its
    /// stats.
    expired: u64,
    /// Where the crawler resumes: a queue and a sequence number in it
    /// (`popped` plus the position), so slots leaving the head do not move
    /// it past ones it has not seen; compaction renumbers it.
    crawl: (u8, u64),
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

impl Cx<'_> {
    #[inline(always)]
    fn expired(&self, e: &Entry) -> bool {
        self.ms != 0 && e.expired(self.ms)
    }
}

impl Queues {
    #[inline]
    fn used(&self) -> usize {
        self.bytes.iter().sum()
    }

    #[inline]
    fn pop(&mut self, lru: u8) -> Option<Entry> {
        self.q[lru as usize].pop_front(&mut self.spare)
    }

    #[inline]
    fn push(&mut self, lru: u8, e: Entry) {
        self.q[lru as usize].push_back(e, &mut self.spare);
    }

    /// The first live, unexpired entry of `lru`, after dropping the dead
    /// ones ahead of it and reclaiming the expired ones. Every eviction and
    /// juggle step comes through here, so the usual case — the front is
    /// fine — stays inline and the popping is out of line.
    #[inline(always)]
    fn live_front(&mut self, lru: u8, cx: &Cx) -> Option<&Entry> {
        let e: *const Entry = self.q[lru as usize].front()?;
        // SAFETY: `e` points into the queue, which nothing changes between
        // the lookup and this return. A raw pointer only because the borrow
        // checker cannot see that returning the first lookup is sound when
        // the slow path borrows `self` again; looking the front up twice
        // costs ~4 % of a write's instructions here.
        let e = unsafe { &*e };
        if e.live() && !cx.expired(e) {
            return Some(e);
        }
        self.clear_front(lru, cx);
        self.q[lru as usize].front()
    }

    /// Pop dead and expired entries off the front of `lru` until a live,
    /// unexpired one (or nothing) is left there.
    #[inline(never)]
    fn clear_front(&mut self, lru: u8, cx: &Cx) {
        while let Some(e) = self.q[lru as usize].front() {
            if !e.live() {
                let e = self.pop(lru).unwrap();
                self.dead_bytes -= e.cost();
                self.released += Retired::one(&e);
            } else if cx.expired(e) {
                let e = self.pop(lru).unwrap();
                self.expire(e, cx);
            } else {
                return;
            }
        }
    }

    /// Reclaim an expired entry just popped from its queue: as an eviction
    /// does, but counted as expired.
    fn expire(&mut self, e: Entry, cx: &Cx) {
        self.drop_popped(e, cx);
        self.expired += 1;
    }

    /// Take a live entry just popped from its queue out of the cache: out
    /// of the index, its bytes off its queue's count, its slot released.
    #[inline]
    fn drop_popped(&mut self, e: Entry, cx: &Cx) {
        if let Some(h) = cx.index.remove_if_same(&mut self.w, e.hash(), &e, cx.guard) {
            retire(h, cx.guard);
        }
        self.bytes[e.lru().load(Relaxed) as usize] -= e.cost();
        e.lru().store(DEAD, Relaxed);
        self.released += Retired::one(&e);
    }

    /// Append `e` (already popped from its queue) to `to`, updating the
    /// per-queue byte counts.
    fn relink(&mut self, e: Entry, to: u8) {
        let cost = e.cost();
        let from = e.lru().load(Relaxed);
        self.bytes[from as usize] -= cost;
        self.bytes[to as usize] += cost;
        e.lru().store(to, Relaxed);
        self.push(to, e);
    }

    /// Mark an entry removed from the index as dead and release its budget.
    fn kill(&mut self, e: &Entry) {
        let lru = e.lru().swap(DEAD, Relaxed);
        if lru != DEAD {
            let cost = e.cost();
            self.bytes[lru as usize] -= cost;
            self.dead_bytes += cost;
        }
    }

    /// An entry the index let go of: kill it and hand it to the collector.
    fn unlink(&mut self, e: Entry, guard: &Guard) {
        self.kill(&e);
        self.released += Retired::one(&e);
        retire(e, guard);
    }

    /// The maintainer thread's juggle (memcached `lru_maintainer_juggle`):
    /// keep HOT and WARM within their byte shares and idle ages, and move
    /// active COLD tails up to WARM.
    fn juggle(&mut self, now: u32, cx: &Cx) {
        // With COLD empty there is no age to compare against, so only the
        // byte shares apply. (memcached takes 0 there, which its one-second
        // clock makes harmless; with a per-write clock it would drain HOT
        // and WARM into COLD on every write until COLD fills.)
        let (hot_age, warm_age) = match self.live_front(COLD, cx) {
            Some(e) => {
                let cold = e.age(now);
                (cold / HOT_AGE_DIVISOR, cold.saturating_mul(WARM_AGE_FACTOR))
            }
            None => (u32::MAX, u32::MAX),
        };
        let total = self.used();
        for _ in 0..JUGGLE_MAX {
            // `||`: WARM is only looked at when HOT moved nothing, as in
            // memcached; COLD is looked at every round.
            let more = self.pull(HOT, total, hot_age, now, cx)
                || self.pull(WARM, total, warm_age, now, cx);
            if !(self.pull_cold(now, cx) || more) {
                break;
            }
        }
    }

    /// One `lru_pull_tail` on HOT or WARM: rescue active tails (HOT ones to
    /// WARM, WARM ones back to the WARM head), and drop the tail to COLD once
    /// the queue holds more than its share of `total` live bytes or the tail
    /// has been idle longer than `max_age`. `total == 0` drains it. Returns
    /// whether anything moved.
    fn pull(&mut self, lru: u8, total: usize, max_age: u32, now: u32, cx: &Cx) -> bool {
        let pct = if lru == HOT { HOT_PCT } else { WARM_PCT };
        let limit = total * pct / 100;
        let mut moved = false;
        for _ in 0..PULL_TRIES {
            let over = self.bytes[lru as usize] > limit;
            let Some(e) = self.live_front(lru, cx) else {
                break;
            };
            if e.take_active() {
                let e = self.pop(lru).unwrap();
                self.relink(e, WARM);
                moved = true;
                if lru == HOT {
                    break;
                }
            } else if over || e.age(now) > max_age {
                let e = self.pop(lru).unwrap();
                self.relink(e, COLD);
                return true;
            } else {
                break;
            }
        }
        moved
    }

    /// `lru_pull_tail` on COLD without evicting: an active tail moves to
    /// WARM. This is where a COLD hit gets the move memcached's bump buffer
    /// gives it. Returns whether it moved one.
    fn pull_cold(&mut self, now: u32, cx: &Cx) -> bool {
        if !self.live_front(COLD, cx).is_some_and(Entry::take_active) {
            return false;
        }
        let e = self.pop(COLD).unwrap();
        e.header().time.store(now, Relaxed);
        self.relink(e, WARM);
        true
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
    /// Entries reclaimed because their deadline passed.
    pub(super) expired: AtomicU64,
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
    /// Set by the first write with a deadline and never cleared: shards
    /// that never held one are not crawled.
    has_ttl: AtomicBool,
    pub(super) stats: ShardStats,
}

/// What one [`Shard::crawl`] call did.
#[derive(Clone, Copy, Debug, Default)]
pub struct Crawled {
    /// Queue slots looked at.
    pub scanned: usize,
    /// Expired entries reclaimed among them.
    pub expired: usize,
    /// Whether the walk reached the end of the last queue; the next call
    /// starts a new pass.
    pub done: bool,
    pub retired: Retired,
}

impl Shard {
    /// `capacity` is the byte budget of live entries.
    pub fn new(capacity: usize) -> Self {
        Self {
            index: Index::new(),
            q: Mutex::new(Queues {
                w: Writer::new(),
                q: Default::default(),
                spare: Vec::new(),
                bytes: [0; 3],
                dead_bytes: 0,
                released: Retired::default(),
                expired: 0,
                crawl: (HOT, 0),
            }),
            capacity,
            clock: AtomicU32::new(0),
            has_ttl: AtomicBool::new(false),
            stats: ShardStats::default(),
        }
    }

    /// The shard clock, for [`Entry::touch`].
    #[inline]
    pub(super) fn clock(&self) -> &AtomicU32 {
        &self.clock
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
        let cost = cost_of(key.len(), value.len());
        if cost > self.capacity {
            return Err(TooLarge {
                cost,
                capacity: self.capacity,
            });
        }
        Ok(())
    }

    /// Whether any entry written here ever had a deadline.
    #[inline]
    pub fn has_ttl(&self) -> bool {
        self.has_ttl.load(Relaxed)
    }

    /// Insert or replace, with `deadline` (0 for none). `now` is read only
    /// if this entry or the shard has a deadline. Returns what was retired
    /// (replaced, evicted or expired) under `guard`. Callers are expected to
    /// have run [`check_fits`](Self::check_fits); an oversized entry is
    /// stored anyway and simply evicts everything else.
    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
        hash: u64,
        deadline: u64,
        now: impl FnOnce() -> u64,
        guard: &Guard,
    ) -> Retired {
        let entry = Entry::new(key, value, hash, deadline);
        let cost = entry.cost();
        let had_ttl = self.has_ttl.load(Relaxed);
        if deadline != 0 && !had_ttl {
            self.has_ttl.store(true, Relaxed);
        }
        let cx = Cx {
            index: &self.index,
            guard,
            ms: if deadline != 0 || had_ttl { now() } else { 0 },
        };

        let mut q = self.q.lock();
        let now = self.clock.load(Relaxed).wrapping_add(1);
        self.clock.store(now, Relaxed);
        entry.header().time.store(now, Relaxed);
        // Replace first: the old entry's budget is released before deciding
        // how much to evict, so overwriting a key at full capacity does not
        // evict `cost` bytes of neighbours on top of the entry it replaces.
        // The new entry is not in any queue yet, so eviction cannot reach it.
        match self.index.insert(&mut q.w, hash, entry.clone(), guard) {
            Inserted::New => {}
            Inserted::Replaced(old) => q.unlink(old, guard),
            // Colliding hashes filled both of the key's buckets; the index
            // pushed an unrelated entry out rather than grow. Evict it.
            Inserted::Displaced(old) => {
                self.stats.evictions.fetch_add(1, Relaxed);
                q.unlink(old, guard);
            }
        }
        // memcached `do_item_alloc_pull`: evict the COLD tail; with COLD
        // empty, drain HOT (then WARM) into it and try again. Expired tails
        // met on the way are reclaimed first, so they go before live
        // entries are evicted.
        while q.used() + cost > self.capacity {
            if !self.evict_cold(&mut q, now, &cx)
                && !q.pull(HOT, 0, 0, now, &cx)
                && !q.pull(WARM, 0, 0, now, &cx)
            {
                break;
            }
        }
        q.bytes[HOT as usize] += cost;
        q.push(HOT, entry);
        q.juggle(now, &cx);
        self.maybe_compact(&mut q);
        // The next write's juggle and eviction read the queue tails; start
        // those misses now, while this write's caller gets on with its work.
        for v in &q.q {
            for i in 0..2 {
                if let Some(e) = v.get(i) {
                    e.prefetch_header();
                }
            }
        }
        self.take(&mut q)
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
        let mut q = self.q.lock();
        let Some(e) = self.index.remove(&mut q.w, hash, key, guard) else {
            return (false, Retired::default());
        };
        let found = !e.expired_by(now);
        if !found {
            q.expired += 1;
        }
        q.unlink(e, guard);
        self.maybe_compact(&mut q);
        (found, self.take(&mut q))
    }

    /// Reclaim `e`, which a reader found expired, if the mutex is free. A
    /// reader never waits for it: otherwise a queue tail or the crawler
    /// gets the entry later.
    #[cold]
    pub fn reclaim(&self, e: &Entry, guard: &Guard) -> Retired {
        let Some(mut q) = self.q.try_lock() else {
            return Retired::default();
        };
        // No compaction here: a reader never pays for a queue walk; the
        // next write does it.
        if let Some(h) = self.index.remove_if_same(&mut q.w, e.hash(), e, guard) {
            q.unlink(h, guard);
            q.expired += 1;
        }
        self.take(&mut q)
    }

    /// Walk up to `budget` queue slots on from where the last call stopped
    /// (HOT, then WARM, then COLD, each head to tail) and reclaim the
    /// entries expired at clock reading `ms`. They are removed from the
    /// index and their budget released at once; their slots are dropped
    /// when they reach a queue's head or the queues are compacted, as for
    /// deletes. The position survives pops and compaction between calls;
    /// entries juggled to a queue the walk has passed wait for the next pass.
    pub fn crawl(&self, budget: usize, ms: u64, guard: &Guard) -> Crawled {
        // As in `maybe_compact`: overlap the header misses of the walk.
        const AHEAD: usize = 8;
        let mut c = Crawled::default();
        let mut q = self.q.lock();
        while c.scanned < budget {
            let (lru, at) = q.crawl;
            let fifo = &q.q[lru as usize];
            let (len, popped) = (fifo.len(), fifo.popped);
            let pos = at.saturating_sub(popped) as usize;
            if pos >= len {
                let next = if lru == COLD { HOT } else { lru + 1 };
                q.crawl = (next, q.q[next as usize].popped);
                if lru == COLD {
                    c.done = true;
                    break;
                }
                continue;
            }
            let end = len.min(pos + budget - c.scanned);
            for i in pos..end {
                let Queues { w, q: queues, .. } = &mut *q;
                let fifo = &queues[lru as usize];
                if let Some(e) = fifo.get(i + AHEAD) {
                    e.prefetch_header();
                }
                let e = fifo.get(i).expect("within the queue");
                if !(e.live() && e.expired(ms)) {
                    continue;
                }
                if let Some(h) = self.index.remove_if_same(w, e.hash(), e, guard) {
                    q.unlink(h, guard);
                    c.expired += 1;
                }
            }
            c.scanned += end - pos;
            q.crawl = (lru, popped + end as u64);
        }
        q.expired += c.expired as u64;
        self.maybe_compact(&mut q);
        c.retired = self.take(&mut q);
        c
    }

    /// What the last operation released, with its expirations added to the
    /// stats on the way.
    #[inline]
    fn take(&self, q: &mut Queues) -> Retired {
        if q.expired > 0 {
            self.stats.expired.fetch_add(q.expired, Relaxed);
            q.expired = 0;
        }
        std::mem::take(&mut q.released)
    }

    pub fn used_bytes(&self) -> usize {
        self.q.lock().used()
    }

    /// Evict the COLD tail, first moving any active tails up to WARM (the
    /// bump memcached would already have applied). Returns whether it made
    /// room: `false` means COLD held nothing to evict. Expired tails
    /// reclaimed on the way count as room, and then no live entry is
    /// evicted until the caller has checked whether that was enough.
    fn evict_cold(&self, q: &mut Queues, now: u32, cx: &Cx) -> bool {
        let expired = q.expired;
        while q.pull_cold(now, cx) {}
        if q.live_front(COLD, cx).is_none() || q.expired != expired {
            return q.expired != expired;
        }
        let e = q.pop(COLD).unwrap();
        q.drop_popped(e, cx);
        self.stats.evictions.fetch_add(1, Relaxed);
        true
    }

    /// Drop dead entries eagerly once they hold a quarter of the budget.
    fn maybe_compact(&self, q: &mut Queues) {
        if q.dead_bytes <= self.capacity / 4 {
            return;
        }
        let Queues {
            q: queues,
            spare,
            crawl,
            ..
        } = q;
        for (lru, v) in queues.iter_mut().enumerate() {
            // Stable: walk the queue once, re-appending live entries, so
            // blocks stay full. Each liveness check dereferences an entry;
            // prefetching a few headers ahead overlaps the misses.
            const AHEAD: usize = 8;
            let n = v.len();
            // The crawler's position in this queue, if it is here: it moves
            // to the survivors among the slots ahead of it.
            let ahead = if crawl.0 as usize == lru {
                crawl.1.saturating_sub(v.popped) as usize
            } else {
                0
            };
            let mut kept = 0;
            for i in 0..n {
                if let Some(e) = v.get(AHEAD) {
                    e.prefetch_header();
                }
                let e = v.pop_front(spare).unwrap();
                if e.live() {
                    kept += usize::from(i < ahead);
                    v.push_back(e, spare);
                }
            }
            if crawl.0 as usize == lru {
                crawl.1 = v.popped + kept as u64;
            }
        }
        q.dead_bytes = 0;
    }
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
        s.set(
            &key(i),
            &vec![0u8; vlen],
            h(&key(i)),
            0,
            || 1,
            &epoch::pin(),
        );
    }

    fn get(s: &Shard, k: &[u8]) -> Option<Vec<u8>> {
        let g = epoch::pin();
        s.get(h(k), k, &g).map(|e| e.value().to_vec())
    }

    fn del(s: &Shard, k: &[u8]) -> bool {
        s.del(h(k), k, || 1, &epoch::pin()).0
    }

    /// A hit, as `Cache::get` records it.
    fn hit(s: &Shard, i: usize) -> bool {
        let g = epoch::pin();
        s.get(h(&key(i)), &key(i), &g)
            .map(|e| e.touch(s.clock()))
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
                    i,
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
            let e = Entry::new(b"k", &v, 7, 0);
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
    fn respects_capacity() {
        let cap = 100 * (cost_of(10, 100));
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
        let cap = 100 * (cost_of(10, 100));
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
        let cap = 100 * (cost_of(10, 100));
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
        let cap = 1000 * (cost_of(10, 100));
        let s = shard(cap);
        for i in 0..20_000 {
            set(&s, i % 3000, 100);
            hit(&s, (i * 7) % 600);
        }
        let q = s.q.lock();
        let slack = cost_of(10, 100);
        assert!(q.bytes[HOT as usize] <= q.used() * HOT_PCT / 100 + slack);
        assert!(q.bytes[WARM as usize] <= q.used() * WARM_PCT / 100 + slack);
        assert!(q.bytes[COLD as usize] > 0);
    }

    #[test]
    fn delete_frees_budget_and_compacts() {
        let cap = 100 * (cost_of(10, 100));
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
        assert!(q.q.iter().map(Fifo::len).sum::<usize>() <= 25);
    }

    #[test]
    fn replacing_at_full_capacity_evicts_only_the_old_entry() {
        // Ten equal entries fill the shard exactly; overwriting one with a
        // same-sized value must keep the other nine.
        let s = shard(10 * (cost_of(key(0).len(), 100)));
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
        let cap = 100 * (cost_of(10, 100));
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

    /// Keys forced onto one hash, as a collision attack would: the shard
    /// keeps at most two buckets' worth of them, counts the displaced ones
    /// as evictions, and its byte accounting stays exact.
    #[test]
    fn colliding_keys_stay_bounded() {
        let s = shard(1 << 20);
        let g = epoch::pin();
        for i in 0..1000 {
            s.set(&key(i), &[0; 50], 0xDEAD_BEEF_0000_0001, 0, || 1, &g);
        }
        assert!(s.len() <= 16, "{}", s.len());
        assert_eq!(s.stats.evictions.load(Relaxed), 1000 - s.len() as u64);
        let q = s.q.lock();
        let per = walk(&q);
        assert_eq!(per.iter().map(|p| p.1).sum::<usize>(), q.used());
        assert_eq!(per.iter().map(|p| p.0).sum::<usize>(), s.len());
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
        assert_eq!(per.iter().map(|p| p.1).sum::<usize>(), q.used());
        assert_eq!(s.len(), per.iter().map(|p| p.0).sum::<usize>());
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
        let s = shard(cap);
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

    #[test]
    fn deleting_an_expired_entry_reports_it_absent() {
        let s = shard(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        set_ttl(&s, 1, 10, 10, 1);
        let g = epoch::pin();
        assert!(s.del(h(&key(0)), &key(0), || 9, &g).0, "live until 10");
        assert!(!s.del(h(&key(1)), &key(1), || 10, &g).0);
        assert_eq!(s.len(), 0);
        assert_eq!(s.used_bytes(), 0);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
    }

    #[test]
    fn readers_reclaim_what_they_find_expired() {
        let s = shard(1 << 20);
        set_ttl(&s, 0, 10, 10, 1);
        let g = epoch::pin();
        let e = s.get(h(&key(0)), &key(0), &g).unwrap();
        assert!(e.expired(10));
        let r = s.reclaim(&e, &g);
        assert_eq!(r.small, 1);
        assert_eq!((s.len(), s.used_bytes()), (0, 0));
        // A second reader racing for the same entry finds nothing to do.
        assert_eq!(s.reclaim(&e, &g), Retired::default());
        // And never one that is held: the mutex is not waited for.
        set_ttl(&s, 1, 10, 10, 1);
        let e = s.get(h(&key(1)), &key(1), &g).unwrap();
        let held = s.q.lock();
        assert_eq!(s.reclaim(&e, &g), Retired::default());
        drop(held);
        assert_eq!(s.len(), 1);
        assert_eq!(s.stats.expired.load(Relaxed), 1);
    }

    /// The crawler finds expired entries anywhere in the queues, in chunks,
    /// and leaves the rest; its budget accounting matches the live walk.
    #[test]
    fn crawl_reclaims_expired_entries_in_chunks() {
        let s = shard(1 << 22);
        for i in 0..3000 {
            let deadline = if i % 3 == 0 { 0 } else { 50 + i as u64 % 7 };
            set_ttl(&s, i, 40, deadline, 1);
            if i % 5 == 0 {
                hit(&s, i);
                hit(&s, i);
            }
        }
        let g = epoch::pin();
        // Before the deadlines nothing goes.
        let mut passes = 0;
        let (mut scanned, mut expired) = (0, 0);
        loop {
            let c = s.crawl(256, 10, &g);
            assert!(c.scanned <= 256);
            scanned += c.scanned;
            expired += c.expired;
            if c.done {
                passes += 1;
                break;
            }
        }
        assert_eq!((passes, expired), (1, 0));
        assert_eq!(scanned, 3000);
        // After them, every expired entry goes and nothing else does.
        let mut expired = 0;
        while !{
            let c = s.crawl(100, 100, &g);
            expired += c.expired;
            c.done
        } {}
        assert_eq!(expired, 2000);
        assert_eq!(s.len(), 1000);
        assert_eq!(s.stats.expired.load(Relaxed), 2000);
        assert!((0..3000).all(|i| get(&s, &key(i)).is_some() == (i % 3 == 0)));
        let q = s.q.lock();
        let per = walk(&q);
        assert_eq!(per.iter().map(|p| p.1).sum::<usize>(), q.used());
        assert_eq!(per.iter().map(|p| p.0).sum::<usize>(), 1000);
    }

    /// Run one crawl pass at clock reading `ms`, calling `between` after
    /// every chunk; what it reclaimed.
    fn crawl_pass(s: &Shard, ms: u64, mut between: impl FnMut()) -> usize {
        let g = epoch::pin();
        let mut expired = 0;
        loop {
            let c = s.crawl(256, ms, &g);
            expired += c.expired;
            if c.done {
                return expired;
            }
            between();
        }
    }

    /// The crawler's own reclaims make the queues compact under it in a
    /// mass expiry; one pass still reaches every expired entry.
    #[test]
    fn a_crawl_pass_survives_compaction() {
        let s = shard(1 << 20);
        let n = 8000;
        for i in 0..n {
            set_ttl(&s, i, 40, 50, 1);
        }
        assert_eq!(s.len(), n, "all resident");
        assert_eq!(crawl_pass(&s, 100, || {}), n);
        assert_eq!(s.len(), 0);
    }

    /// Slots leaving a queue's head between chunks (as the juggle and
    /// eviction pop them) do not make the pass skip the ones behind them.
    #[test]
    fn a_crawl_pass_survives_pops() {
        let s = shard(1 << 24);
        let n = 8000;
        for i in 0..n {
            set_ttl(&s, i, 40, if i % 2 == 0 { 0 } else { 50 }, 1);
        }
        let expired = crawl_pass(&s, 100, || {
            // Rotate the head of the queue being crawled to its tail.
            let mut q = s.q.lock();
            let lru = q.crawl.0;
            for _ in 0..64 {
                let Some(e) = q.pop(lru) else { break };
                if e.live() {
                    q.push(lru, e);
                } else {
                    q.dead_bytes -= e.cost();
                    q.released += Retired::one(&e);
                }
            }
        });
        assert_eq!(expired, n / 2);
        assert_eq!(s.len(), n / 2);
    }

    #[test]
    fn only_ttl_writes_mark_a_shard_for_the_crawler() {
        let s = shard(1 << 20);
        set(&s, 0, 10);
        assert!(!s.has_ttl());
        set_ttl(&s, 1, 10, 5, 1);
        assert!(s.has_ttl());
    }

    /// An entry idle much longer than the COLD tail has been leaves WARM
    /// even while WARM is under its byte share.
    #[test]
    fn idle_warm_entries_age_out() {
        let cap = 100 * (cost_of(10, 100));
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
