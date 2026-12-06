//! One shard of the cache: the cuckoo [`Index`] for a slice of the key space
//! plus the two queues that decide what stays in it, guarded with the
//! index's single writer by one mutex.
//!
//! The policy is CAR (Bansal & Modha, FAST '04): ARC's adaptive split
//! between recency and frequency, on CLOCK queues, so a hit only sets a
//! bit. On top of it, how much a first hit is worth is learned.
//!
//! - A new key enters RECENT; hits set flags on the entry and nothing else.
//!   When room is needed a tail (the next entry to leave a queue) that was
//!   hit moves to the back of FREQUENT and one that was not is evicted. The
//!   tail comes from RECENT while RECENT holds its target share of the
//!   bytes or more, else from FREQUENT.
//! - An eviction leaves a ghost in the index: the key's tag and a note, in
//!   the slot the entry had, at no memory cost (see
//!   [`table`](super::table)). A key written again while its ghost lasts,
//!   and before the shard has turned over ([`ghost_life`]), has shown
//!   reuse, so it enters FREQUENT, and the queue that evicted it was too
//!   small: a ghost from RECENT raises RECENT's target, one from FREQUENT
//!   lowers it. That is how the split follows the workload: one-off keys
//!   leave through a small RECENT without disturbing FREQUENT, and a
//!   working set that slides gets a RECENT large enough to hold new keys
//!   until they are read again.
//! - Two hits always count: the entry moves to FREQUENT. Hits in the first
//!   [`YOUTH`] writes after the entry's own (fewer in a short queue) count
//!   as one between them, so a key read back by the request that wrote it
//!   has one hit however often that happens.
//! - One hit counts when it has been paying off. In some workloads a key
//!   read once is likely to be read again; in others (a value written,
//!   read back, done; a job produced and consumed) it never is, and moving
//!   those to FREQUENT fills it with dead entries. The shard keeps score:
//!   an entry evicted from RECENT with one hit is noted in its ghost, and
//!   its key coming back is a point for; an entry moved to FREQUENT on one
//!   hit carries a flag, and leaving FREQUENT hit again or not is a point
//!   for or against. One-hit entries move to FREQUENT while at least one
//!   in [`ONCE_ODDS`] proves wanted, and are evicted otherwise.
//! - A working set of new keys read in a cycle is the one thing ghosts can
//!   be too short-lived for: with RECENT small, every key is evicted long
//!   before its turn comes round, and comes back after more evictions than
//!   a ghost counts for or, in a full index, lasts. So the shard remembers
//!   a few of the keys RECENT evicts, by hash. When several in a row come
//!   back from the same distance, RECENT is given room for the cycle
//!   ([`Queues::witness_return`]). A scan, whose keys do not come back,
//!   changes nothing, and neither does a cycle too long to fit.
//!
//! Reads never take the mutex: they hit the index and set a hit flag with
//! a relaxed store. Every queue is a plain FIFO; all moves happen at the
//! tails, inside a write.
//!
//! Entries are immutable once created apart from their flags; removing one
//! marks it dead and it is skipped lazily when it reaches the head of its
//! queue. Dead bytes are tracked and the queues are compacted when they
//! accumulate.
//!
//! An entry may carry a deadline (milliseconds on the
//! [`clock`](super::clock), in its header, which is 32 bytes with or
//! without, so a TTL costs no memory). Readers treat an entry past it as
//! absent. It is reclaimed — removed from the index, its budget released,
//! counted as expired rather than evicted — wherever the shard next meets
//! it: at the tail of either queue (so an expired entry always goes before
//! a live one is evicted), when a reader finds it and the mutex is free, or
//! when the crawler ([`Shard::crawl`]) walks past.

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
/// follows a long run of reads. Steady sweeps are a handful of entries.
const SWEEP_MAX: usize = 256;

/// Writes into RECENT for which a new entry stays young, or a quarter of
/// RECENT's length if that is less (in a shard of a few large values, 64
/// writes would be an entry's whole stay). Short on purpose: it has to
/// cover a request reading back its own write, not a key that is popular
/// from birth, and the entry it ends on must still be in the CPU cache.
const YOUTH: usize = 64;
/// One-hit entries are worth moving to FREQUENT while at least one in this
/// many is wanted again. Low, because the alternative for the others is
/// only a FREQUENT slot held for one pass: measured, the workloads where
/// it pays confirm 31-96 % of them and those where it does not under 1 %
/// (round 23).
const ONCE_ODDS: u32 = 17;
/// The tally of one-hit entries at which a decision is taken. Each
/// decision halves the tallies, so after the first there is one every half
/// as many entries, resting on this many with the older ones counting less.
const JUDGE_EVERY: u32 = 256;
/// Keys evicted from RECENT that the shard remembers at a time (see
/// [`Queues::witness_return`]), and how many must come back from the same
/// distance, one after the other, before that distance is taken for the
/// length of a cycle. One return says no more than a ghost hit does.
const WITNESSES: usize = 4;
const CYCLE_RETURNS: u32 = 3;
/// Evictions from RECENT between one witness and the next, so that they
/// are not keys that were written together and will be again.
const WITNESS_GAP: u64 = 64;

/// `Header::flags`, the hits readers record. Hit at least twice (see
/// [`Entry::touch`]); cleared under the mutex.
const REFERENCED: u8 = 1;
/// Hit once.
const HALF: u8 = 2;

/// `Header::stage`, written only under the mutex. A new entry's bit until
/// [`YOUTH`] writes later.
const YOUNG: u8 = 1;
/// Moved to FREQUENT on one hit, and not seen at its tail since.
const ONCE: u8 = 2;

/// A ghost's note, two bits. The queue its entry left: the index counts
/// ghosts by this one.
const FROM_FREQUENT: u8 = 1;
/// The entry left RECENT with one hit.
const HIT_ONCE: u8 = 2;

/// Queue an entry is in (`Header::queue`), also its index into `Queues::q`;
/// `DEAD` once it left the index.
const RECENT: u8 = 0;
const FREQUENT: u8 = 1;
const DEAD: u8 = 2;

/// Evictions a ghost counts for, in a shard of `len` entries: three
/// quarters as many. The index keeps ghosts for as long as it has slots to
/// spare, which right after it doubles is longer than the shard takes to
/// turn over; a key that old coming back says nothing the cache can use,
/// and a scan that repeats would be mistaken for a working set. (ARC keeps
/// as many ghosts as entries; a little under that measured safer.)
#[inline]
fn ghost_life(len: usize) -> u64 {
    (len - len / 4) as u64
}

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
    klen: u32,
    /// [`REFERENCED`] and [`HALF`].
    flags: AtomicU8,
    /// [`RECENT`], [`FREQUENT`] or [`DEAD`]; written under the mutex.
    queue: AtomicU8,
    /// Slab class of the allocation, or [`GLIBC_CLASS`] for an entry too
    /// large for the slab, so `Drop` knows where to return it.
    class: u8,
    /// [`YOUNG`] and [`ONCE`]. Apart from `flags` so that a reader's store
    /// of a hit can never put back a bit the writer has just cleared.
    stage: AtomicU8,
    /// The deadline, a clock reading up to [`MAX_DEADLINE`]; zero is no
    /// deadline. One word, so the check every lookup makes is one load.
    deadline: u64,
}

const HEADER: usize = std::mem::size_of::<Header>();
const _: () = assert!(HEADER == 32, "entry header must stay 32 bytes");
/// Latest deadline an entry is given: 2^40 ms is about 34 years of uptime,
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

/// Whether an entry for `key`/`value` can ever be resident in a shard of
/// `capacity` bytes.
#[inline]
pub fn check_fits(key: &[u8], value: &[u8], capacity: usize) -> Result<(), TooLarge> {
    let cost = cost_of(key.len(), value.len());
    if cost > capacity {
        return Err(TooLarge { cost, capacity });
    }
    Ok(())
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
                klen,
                flags: AtomicU8::new(0),
                queue: AtomicU8::new(RECENT),
                class,
                stage: AtomicU8::new(YOUNG),
                deadline,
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

    /// Hint the CPU to fetch only the header line: enough for the queue,
    /// flags and [`cost`](Self::cost), which is all a queue walk reads.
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
        self.header().deadline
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
    fn stage(&self) -> &AtomicU8 {
        &self.header().stage
    }

    #[inline]
    fn queue(&self) -> &AtomicU8 {
        &self.header().queue
    }

    #[inline]
    fn live(&self) -> bool {
        self.queue().load(Relaxed) != DEAD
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
            } else if self.stage().load(Relaxed) & YOUNG == 0 {
                self.flags().store(f | REFERENCED, Relaxed);
            }
        }
    }

    /// End the entry's youth, so that a second hit counts from here on.
    /// Returns whether it was young.
    #[inline]
    fn grow_up(&self) -> bool {
        let s = self.stage().load(Relaxed);
        if s & YOUNG != 0 {
            self.stage().store(s & !YOUNG, Relaxed);
        }
        s & YOUNG != 0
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
    /// RECENT and FREQUENT, indexed by [`RECENT`]/[`FREQUENT`]; a queue's
    /// front is its tail in CLOCK terms (the next entry to leave).
    q: [Fifo; 2],
    /// Empty [`Fifo`] blocks, shared by the queues.
    spare: Vec<Block>,
    /// Bytes of live entries in each queue.
    bytes: [usize; 2],
    /// The bytes RECENT is meant to hold: it gives up its tail while it has
    /// this many or more, FREQUENT gives up its own otherwise. Moved by
    /// ghost hits ([`Queues::adapt`]).
    target: usize,
    /// Whether an entry with one hit moves to FREQUENT, as two always do.
    /// Decided by [`judge`](Self::judge) from the tallies below.
    admit_once: bool,
    /// One-hit entries whose outcome is known: evicted from RECENT, or
    /// seen at FREQUENT's tail after moving there.
    once_seen: u32,
    /// Those that were wanted again: written again while their ghost
    /// lasted, or hit again in FREQUENT.
    once_wanted: u32,
    /// Entries RECENT has evicted.
    recent_evictions: u64,
    /// Keys among them that are remembered, by hash, each with the count
    /// at its eviction (0 for none), so that one written again tells how
    /// many evictions it was gone for (see
    /// [`witness_return`](Self::witness_return)); and the count at which
    /// the next is taken.
    witness: [(u64, u64); WITNESSES],
    witness_at: u64,
    /// How many evictions the last witness to come back had been gone
    /// for, and how many in a row have come back from that distance.
    cycle_age: u64,
    cycle_returns: u32,
    /// Entries at the back of RECENT that may still be young.
    young: usize,
    /// Bytes held by dead entries still sitting in a queue.
    dead_bytes: usize,
    /// What leaving the queues released since the caller last took it.
    released: Retired,
    /// Entries evicted, and expired entries reclaimed, since the shard last
    /// added them to its stats.
    evicted: u64,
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
    fn pop(&mut self, queue: u8) -> Option<Entry> {
        self.q[queue as usize].pop_front(&mut self.spare)
    }

    #[inline]
    fn push(&mut self, queue: u8, e: Entry) {
        self.q[queue as usize].push_back(e, &mut self.spare);
    }

    /// The first live, unexpired entry of `queue`, after dropping the dead
    /// ones ahead of it and reclaiming the expired ones. Every replacement
    /// step calls this, so the common case stays inline and the popping is
    /// out of line.
    #[inline(always)]
    fn live_front(&mut self, queue: u8, cx: &Cx) -> Option<&Entry> {
        let e: *const Entry = self.q[queue as usize].front()?;
        // SAFETY: `e` points into the queue, which nothing changes before
        // this return. The raw pointer only works around the borrow checker
        // (the slow path borrows `self` again); looking the front up twice
        // costs ~4 % of a write's instructions.
        let e = unsafe { &*e };
        if e.live() && !cx.expired(e) {
            return Some(e);
        }
        self.clear_front(queue, cx);
        self.q[queue as usize].front()
    }

    /// Pop dead and expired entries off the front of `queue` until a live,
    /// unexpired one (or nothing) is left there.
    #[inline(never)]
    fn clear_front(&mut self, queue: u8, cx: &Cx) {
        while let Some(e) = self.q[queue as usize].front() {
            if !e.live() {
                let e = self.pop(queue).unwrap();
                self.dead_bytes -= e.cost();
                self.released += Retired::one(&e);
            } else if cx.expired(e) {
                let e = self.pop(queue).unwrap();
                self.drop_popped(e, None, cx);
                self.expired += 1;
            } else {
                return;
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
        if let Some(h) = index.remove_if_same(&mut self.w, e.hash(), &e, ghost, cx.guard) {
            retire(h, cx.guard);
        }
        self.bytes[e.queue().load(Relaxed) as usize] -= e.cost();
        e.queue().store(DEAD, Relaxed);
        self.released += Retired::one(&e);
    }

    /// Before a push to RECENT: the entries whose youth the new one ends
    /// are young no longer. Youth lasts [`YOUTH`] writes, or a quarter of
    /// RECENT's length (one write at least) if that is less, so the young
    /// are the last so many entries of the queue. That is one entry fewer
    /// with each push while the queue is long; when a short queue shrinks,
    /// all those the shorter youth no longer covers grow up at once.
    /// Compaction only brings entries closer to the back, so none is
    /// passed over.
    #[inline]
    fn age(&mut self) {
        let recent = &self.q[RECENT as usize];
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
    fn promote(&mut self, e: Entry) {
        let cost = e.cost();
        let from = e.queue().load(Relaxed);
        self.bytes[from as usize] -= cost;
        self.bytes[FREQUENT as usize] += cost;
        e.queue().store(FREQUENT, Relaxed);
        self.push(FREQUENT, e);
    }

    /// Mark an entry removed from the index as dead and release its budget.
    fn kill(&mut self, e: &Entry) {
        let queue = e.queue().swap(DEAD, Relaxed);
        if queue != DEAD {
            let cost = e.cost();
            self.bytes[queue as usize] -= cost;
            self.dead_bytes += cost;
        }
    }

    /// An entry the index let go of: kill it and hand it to the collector.
    fn unlink(&mut self, e: Entry, guard: &Guard) {
        self.kill(&e);
        self.released += Retired::one(&e);
        retire(e, guard);
    }

    /// CAR's replacement: make room by taking one entry out. The tail comes
    /// from RECENT while it holds its target or more, else from FREQUENT. A
    /// tail hit twice, or once while [`admit_once`](Self::admit_once),
    /// moves to the back of FREQUENT; the first tail that does not is
    /// evicted, leaving a ghost. In FREQUENT an entry starts each pass one
    /// hit short, so one more keeps it. Expired tails met on the way are
    /// reclaimed first, and then count as the room made. Returns whether
    /// anything was taken out.
    fn replace(&mut self, cx: &Cx) -> bool {
        let expired = self.expired;
        let mut swept = 0;
        loop {
            let recent = self.bytes[RECENT as usize];
            let mut queue = if recent > 0 && recent >= self.target {
                RECENT
            } else {
                FREQUENT
            };
            if self.live_front(queue, cx).is_none() {
                queue ^= 1;
                if self.live_front(queue, cx).is_none() {
                    break;
                }
            }
            if self.expired != expired {
                break;
            }
            let e = self.pop(queue).expect("a live front");
            let f = e.flags().load(Relaxed);
            let twice = f & REFERENCED != 0;
            if queue == FREQUENT && e.stage().load(Relaxed) & ONCE != 0 {
                self.judge(1, twice as u32);
            }
            let once = queue == RECENT && !twice && f & HALF != 0;
            if swept < SWEEP_MAX && (twice || (once && self.admit_once)) {
                swept += 1;
                e.flags().store(HALF, Relaxed);
                e.stage().store(if once { ONCE } else { 0 }, Relaxed);
                self.promote(e);
            } else {
                let mut note = if queue == FREQUENT { FROM_FREQUENT } else { 0 };
                if once {
                    note |= HIT_ONCE;
                    self.judge(1, 0);
                }
                if queue == RECENT {
                    self.recent_evictions += 1;
                    if self.recent_evictions >= self.witness_at {
                        self.take_witness(e.hash(), cx.index.len() as u64);
                    }
                }
                self.drop_popped(e, Some(note), cx);
                self.evicted += 1;
                return true;
            }
        }
        self.expired != expired
    }

    /// Tally the outcome of one-hit entries, and when [`JUDGE_EVERY`] are
    /// on it decide whether the next ones move to FREQUENT. Halving the
    /// tallies then makes the score a moving one.
    fn judge(&mut self, seen: u32, wanted: u32) {
        self.once_seen += seen;
        self.once_wanted += wanted;
        if self.once_seen >= JUDGE_EVERY {
            self.admit_once = self.once_wanted * ONCE_ODDS >= self.once_seen;
            self.once_seen /= 2;
            self.once_wanted /= 2;
        }
    }

    /// A key evicted from `from` was written again while its ghost lasted:
    /// that queue was too small for it. Move RECENT's target towards it, by
    /// the new entry's `cost` times ARC's step (the ratio of the two ghost
    /// populations, so the scarcer kind of evidence weighs more).
    fn adapt(&mut self, from_frequent: bool, cost: usize, capacity: usize, ghosts: [usize; 2]) {
        let [recent, frequent] = ghosts;
        if from_frequent {
            let step = (recent / (frequent + 1)).max(1) * ADAPT * cost;
            self.target = self.target.saturating_sub(step);
        } else {
            let step = (frequent / (recent + 1)).max(1) * ADAPT * cost;
            self.target = self.target.saturating_add(step).min(capacity);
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
        let at = |w: &(u64, u64)| w.1;
        *self.witness.iter_mut().min_by_key(|w| at(w)).unwrap() = (hash, now);
        let oldest = self.witness.iter().map(at).min().unwrap();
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
    /// Ghost hits get there too while the index has ghosts to spare. When
    /// it is full, a cycle that nearly fills the shard is several times
    /// longer than a ghost lasts, hardly a key comes back recognised, and
    /// [`ADAPT`] entries for each of those take tens of rounds.
    ///
    /// Whatever FREQUENT holds that is still being read stays there: an
    /// entry hit since its last pass is not the one evicted to make the
    /// room, and one evicted all the same moves the target back as its
    /// ghost is hit.
    #[cold]
    fn witness_return(&mut self, i: usize, cost: usize, capacity: usize, len: usize) {
        let (_, at) = std::mem::take(&mut self.witness[i]);
        let now = self.recent_evictions;
        // Its slot is free: the next key evicted takes it.
        self.witness_at = now;
        let age = now - at;
        let recent = self.q[RECENT as usize].len() as u64;
        if at == 0 || age + recent > len as u64 {
            return;
        }
        if age.abs_diff(self.cycle_age) > age / 32 {
            self.cycle_returns = 0;
        }
        self.cycle_age = age;
        self.cycle_returns += 1;
        if self.cycle_returns >= CYCLE_RETURNS {
            // Room for the whole cycle and a little over, taking this
            // entry's cost for every key's.
            let cycle = usize::try_from(age + recent).unwrap_or(usize::MAX);
            let room = (cycle + cycle / 32 + 1).saturating_mul(cost);
            self.target = self.target.max(room).min(capacity);
        }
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
    #[inline]
    pub(super) fn count_gets(&self, hits: u64, misses: u64) {
        add_nonzero(&self.get_hits, hits);
        add_nonzero(&self.get_misses, misses);
    }

    #[inline]
    pub(super) fn count_dels(&self, hits: u64, misses: u64) {
        add_nonzero(&self.del_hits, hits);
        add_nonzero(&self.del_misses, misses);
    }
}

/// Add `n` to `counter`; zero skips the shared line.
#[inline]
fn add_nonzero(counter: &AtomicU64, n: u64) {
    if n > 0 {
        counter.fetch_add(n, Relaxed);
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
                bytes: [0; 2],
                target: capacity * START_PCT / 100,
                admit_once: false,
                once_seen: 0,
                once_wanted: 0,
                recent_evictions: 0,
                witness: [(0, 0); WITNESSES],
                witness_at: WITNESS_GAP,
                cycle_age: 0,
                cycle_returns: 0,
                young: 0,
                dead_bytes: 0,
                released: Retired::default(),
                evicted: 0,
                expired: 0,
                crawl: (RECENT, 0),
            }),
            capacity,
            has_ttl: AtomicBool::new(false),
            stats: ShardStats::default(),
        }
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

    /// Whether any entry written here ever had a deadline.
    #[inline]
    pub fn has_ttl(&self) -> bool {
        self.has_ttl.load(Relaxed)
    }

    /// Insert or replace, with `deadline` (0 for none). `now` is read only
    /// if this entry or the shard has a deadline. Returns what was retired
    /// (replaced, evicted or expired) under `guard`. Callers should run
    /// [`check_fits`] first: an oversized entry is stored anyway and evicts
    /// everything else.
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
        // Replace first, releasing the old entry's budget before eviction:
        // overwriting a key at full capacity must not evict `cost` bytes of
        // neighbours on top of the entry it replaces.
        // The new entry is not in any queue yet, so eviction cannot reach it.
        let mut to = RECENT;
        match self.index.insert(&mut q.w, hash, entry.clone(), guard) {
            Inserted::New(ghost) => {
                let len = self.index.len();
                // Evicted not long ago and wanted again: it starts in
                // FREQUENT as an entry does that was moved there.
                if let Some(g) = ghost
                    && g.age <= ghost_life(len)
                {
                    to = FREQUENT;
                    entry.flags().store(HALF, Relaxed);
                    entry.stage().store(0, Relaxed);
                    if g.note & HIT_ONCE != 0 {
                        q.judge(0, 1);
                    }
                    q.adapt(
                        g.note & FROM_FREQUENT != 0,
                        cost,
                        self.capacity,
                        self.index.ghosts(),
                    );
                }
                if let Some(i) = q.witness.iter().position(|w| w.0 == hash) {
                    q.witness_return(i, cost, self.capacity, len);
                }
            }
            // An overwrite is the same object with a new value: it keeps
            // its queue and its flags.
            Inserted::Replaced(old) => {
                to = old.queue().load(Relaxed);
                entry.flags().store(old.flags().load(Relaxed), Relaxed);
                entry.stage().store(old.stage().load(Relaxed), Relaxed);
                q.unlink(old, guard);
            }
            // Colliding hashes filled both of the key's buckets; the index
            // pushed an unrelated entry out rather than grow. Evict it.
            Inserted::Displaced(old) => {
                q.evicted += 1;
                q.unlink(old, guard);
            }
        }
        while q.used() + cost > self.capacity && q.replace(&cx) {}
        entry.queue().store(to, Relaxed);
        q.bytes[to as usize] += cost;
        if to == RECENT {
            q.age();
        }
        q.push(to, entry);
        self.maybe_compact(&mut q);
        // The next write's replacement reads the queue tails; start those
        // misses now, while this write's caller gets on with its work.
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
        if let Some(h) = self
            .index
            .remove_if_same(&mut q.w, e.hash(), e, None, guard)
        {
            q.unlink(h, guard);
            q.expired += 1;
        }
        self.take(&mut q)
    }

    /// Walk up to `budget` queue slots on from where the last call stopped
    /// (RECENT, then FREQUENT, each head to tail) and reclaim the
    /// entries expired at clock reading `ms`: out of the index and budget at
    /// once, their slots dropped later as for deletes. The position survives
    /// pops and compaction between calls; entries moved to a queue the walk
    /// has passed wait for the next pass.
    pub fn crawl(&self, budget: usize, ms: u64, guard: &Guard) -> Crawled {
        // As in `maybe_compact`: overlap the header misses of the walk.
        const AHEAD: usize = 8;
        let mut c = Crawled::default();
        let mut q = self.q.lock();
        while c.scanned < budget {
            let (queue, at) = q.crawl;
            let fifo = &q.q[queue as usize];
            let (len, popped) = (fifo.len(), fifo.popped);
            let pos = at.saturating_sub(popped) as usize;
            if pos >= len {
                let next = queue ^ 1;
                q.crawl = (next, q.q[next as usize].popped);
                if queue == FREQUENT {
                    c.done = true;
                    break;
                }
                continue;
            }
            let end = len.min(pos + budget - c.scanned);
            for i in pos..end {
                let Queues { w, q: queues, .. } = &mut *q;
                let fifo = &queues[queue as usize];
                if let Some(e) = fifo.get(i + AHEAD) {
                    e.prefetch_header();
                }
                let e = fifo.get(i).expect("within the queue");
                if !(e.live() && e.expired(ms)) {
                    continue;
                }
                if let Some(h) = self.index.remove_if_same(w, e.hash(), e, None, guard) {
                    q.unlink(h, guard);
                    c.expired += 1;
                }
            }
            c.scanned += end - pos;
            q.crawl = (queue, popped + end as u64);
        }
        q.expired += c.expired as u64;
        self.maybe_compact(&mut q);
        c.retired = self.take(&mut q);
        c
    }

    /// What the last operation released, with its evictions and
    /// expirations added to the stats on the way.
    #[inline]
    fn take(&self, q: &mut Queues) -> Retired {
        if q.evicted > 0 {
            self.stats.evictions.fetch_add(q.evicted, Relaxed);
            q.evicted = 0;
        }
        if q.expired > 0 {
            self.stats.expired.fetch_add(q.expired, Relaxed);
            q.expired = 0;
        }
        std::mem::take(&mut q.released)
    }

    pub fn used_bytes(&self) -> usize {
        self.q.lock().used()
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
        for (queue, v) in queues.iter_mut().enumerate() {
            // Stable: re-append live entries in one walk, so blocks stay
            // full. Prefetching headers ahead overlaps the liveness misses.
            const AHEAD: usize = 8;
            let n = v.len();
            // A crawler position in this queue is renumbered to count only
            // the surviving slots ahead of it.
            let ahead = if crawl.0 as usize == queue {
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
            if crawl.0 as usize == queue {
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
        s.get(h(&key(i)), &key(i), &g).map(|e| e.touch()).is_some()
    }

    /// `YOUNG` and `ONCE` as [`state`] shows them: above the hit flags.
    const YOUNG: u8 = super::YOUNG << 2;
    const ONCE: u8 = super::ONCE << 2;

    /// An entry's hit flags and stage bits in one value.
    fn state(e: &Entry) -> u8 {
        e.flags().load(Relaxed) | e.stage().load(Relaxed) << 2
    }

    fn flags_of(s: &Shard, i: usize) -> u8 {
        let g = epoch::pin();
        state(&s.get(h(&key(i)), &key(i), &g).expect("resident"))
    }

    fn queue_of(s: &Shard, i: usize) -> Option<u8> {
        let g = epoch::pin();
        s.get(h(&key(i)), &key(i), &g)
            .map(|e| e.queue().load(Relaxed))
    }

    /// Live entries and bytes found by walking the queues, per queue.
    fn walk(q: &Queues) -> [(usize, usize); 2] {
        let mut out = [(0, 0); 2];
        for (i, v) in q.q.iter().enumerate() {
            for e in v.iter().filter(|e| e.live()) {
                assert_eq!(
                    e.queue().load(Relaxed) as usize,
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
    /// are referenced when they reach RECENT's tail, move to FREQUENT, and
    /// keep being moved on there.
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
        assert!((0..10).all(|i| queue_of(&s, i) == Some(FREQUENT)));
    }

    /// The first hit sets `HALF` and the second `REFERENCED`; while the
    /// entry is young every hit is the first.
    #[test]
    fn hits_count_to_two() {
        let s = shard(1 << 20);
        set(&s, 0, 10);
        let g = epoch::pin();
        let e = s.get(h(&key(0)), &key(0), &g).unwrap();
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
        e.stage().store(super::ONCE, Relaxed);
        e.touch();
        assert_eq!(state(&e), ONCE | HALF);
        e.touch();
        assert_eq!(state(&e), ONCE | HALF | REFERENCED);
    }

    /// A reader stores the hit flags it computed from an earlier load. If
    /// the writer ended the entry's youth in between, that store must not
    /// bring it back: the entry would never count a second hit again.
    #[test]
    fn a_late_hit_cannot_make_an_entry_young_again() {
        let s = shard(1 << 20);
        set(&s, 0, 10);
        let g = epoch::pin();
        let e = s.get(h(&key(0)), &key(0), &g).unwrap();
        // The reader's half of a hit: load, then (later) store.
        let loaded = e.flags().load(Relaxed);
        assert!(e.grow_up());
        e.flags().store(loaded | HALF, Relaxed);
        assert_eq!(state(&e), HALF);
        e.touch();
        assert_eq!(state(&e), HALF | REFERENCED);
    }

    /// Youth ends `YOUTH` writes after the entry's own; from then on a
    /// second hit counts. An overwritten entry starts its wait again, as
    /// young as it was.
    #[test]
    fn youth_ends_after_youth_writes() {
        let s = shard(1 << 20);
        let flags = |i: usize| flags_of(&s, i);
        // RECENT long enough for the full `YOUTH`.
        for i in 0..4 * YOUTH {
            set(&s, 5000 + i, 10);
        }
        for i in 0..3 {
            set(&s, i, 10);
        }
        hit(&s, 1);
        for i in 3..YOUTH {
            set(&s, i, 10);
        }
        assert_eq!([flags(0), flags(1)], [YOUNG, YOUNG | HALF]);
        set(&s, YOUTH, 10);
        assert_eq!([flags(0), flags(1), flags(2)], [0, YOUNG | HALF, YOUNG]);
        set(&s, YOUTH + 1, 10);
        assert_eq!([flags(0), flags(1), flags(2)], [0, HALF, YOUNG]);
        hit(&s, 0);
        hit(&s, 1);
        assert_eq!([flags(0), flags(1)], [HALF, HALF | REFERENCED]);
        // Key 2 is next in line; an overwrite sends it to the back.
        set(&s, 2, 10);
        for i in 0..YOUTH - 1 {
            set(&s, 1000 + i, 10);
            assert_eq!(flags(2), YOUNG, "after {i} more writes");
        }
        set(&s, 2000, 10);
        assert_eq!(flags(2), 0);
        assert!((3..YOUTH + 2).all(|i| flags(i) == 0));
    }

    /// In a RECENT shorter than four times `YOUTH`, youth is a quarter of
    /// its length, and one write at least.
    #[test]
    fn youth_is_a_quarter_of_a_short_queue() {
        let s = shard(1 << 20);
        for i in 0..3 {
            set(&s, i, 10);
            assert_eq!(flags_of(&s, i), YOUNG);
            assert!((0..i).all(|k| flags_of(&s, k) == 0), "after {i}");
        }
        for i in 3..40 {
            set(&s, i, 10);
        }
        assert!((0..=30).all(|i| flags_of(&s, i) == 0));
        assert!((31..40).all(|i| flags_of(&s, i) == YOUNG));
    }

    /// Two hits on an entry count as two as soon as another has been
    /// written, however few the shard holds.
    #[test]
    fn two_hits_count_in_a_shard_of_three() {
        let s = shard(3 * cost_of(10, 100));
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
        let s = shard(40 * small);
        for i in 0..40 {
            set(&s, i, 100);
        }
        assert!((31..40).all(|i| flags_of(&s, i) == YOUNG));
        // One large value takes the room of half the queue.
        s.set(
            &key(900),
            &vec![0u8; 20 * small],
            h(&key(900)),
            0,
            || 1,
            &epoch::pin(),
        );
        let left: Vec<usize> = (0..40).filter(|&i| queue_of(&s, i).is_some()).collect();
        assert!(left.len() < 25 && left.len() > 8, "{} left", left.len());
        // A quarter of them are young, counting the entry just written.
        assert_eq!(flags_of(&s, 900), YOUNG);
        let young = left.len() / 4 - 1;
        let (old, new) = left.split_at(left.len() - young);
        assert!(old.iter().all(|&i| flags_of(&s, i) == 0), "{left:?}");
        assert!(new.iter().all(|&i| flags_of(&s, i) == YOUNG), "{left:?}");
    }

    /// An overwrite puts an entry that has grown up behind young ones. When
    /// the queue then shrinks, the young ahead of it grow up all the same.
    #[test]
    fn the_young_grow_up_past_an_overwritten_entry() {
        let small = cost_of(10, 100);
        let s = shard(44 * small);
        for i in 0..40 {
            set(&s, i, 100);
        }
        set(&s, 0, 100);
        assert_eq!(flags_of(&s, 0), 0, "as it was");
        set(&s, 40, 100);
        set(&s, 41, 100);
        // One large value takes the room of most of the queue.
        let large = key(900);
        let g = epoch::pin();
        s.set(&large, &vec![0u8; 30 * small], h(&large), 0, || 1, &g);
        set(&s, 901, 100);
        let q = s.q.lock();
        let recent = &q.q[RECENT as usize];
        let old = recent.len() - YOUTH.min(recent.len() / 4);
        let young = |e: &&Entry| e.live() && state(e) & YOUNG != 0;
        assert_eq!(recent.iter().take(old).filter(young).count(), 0);
        assert!(recent.iter().skip(old).filter(young).count() > 0);
    }

    /// Compaction closes the gaps dead entries left, which can only bring
    /// a young entry nearer the back of its queue: its youth gets longer,
    /// never skipped.
    #[test]
    fn compaction_keeps_the_young_young() {
        let cost = cost_of(10, 100);
        let s = shard(800 * cost);
        let flags = |i: usize| flags_of(&s, i);
        for i in 0..600 {
            set(&s, i, 100);
        }
        // The second oldest of the young entries.
        let k = 600 - YOUTH + 1;
        assert_eq!([flags(k - 2), flags(k - 1)], [0, YOUNG]);
        // Kill more than a quarter of the budget, which compacts: old
        // entries ahead of key `k` and young ones behind it.
        for i in (560..600).chain(100..300) {
            assert!(del(&s, &key(i)));
        }
        set(&s, 9000, 100);
        assert_eq!(s.len(), 361);
        assert_eq!(flags(k), YOUNG);
        let (len, at) = {
            let q = s.q.lock();
            let recent = &q.q[RECENT as usize];
            let at = recent.iter().position(|e| e.key() == key(k)).unwrap();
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
        let cap = n * (cost_of(10, 100));
        let s = shard(cap);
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
            [0, 1, 2, 3, 5].map(|i| flags_of(&s, i)),
            [HALF | REFERENCED, HALF | REFERENCED, HALF, HALF, 0]
        );
        for i in n..2 * n {
            set(&s, i, 100);
        }
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(queue_of(&s, 1), Some(FREQUENT));
        // One hit short again, as every entry that starts a pass there.
        assert_eq!([flags_of(&s, 0), flags_of(&s, 1)], [HALF, HALF]);
        assert!((2..n).all(|i| queue_of(&s, i).is_none()));
        let q = s.q.lock();
        assert_eq!(q.q[FREQUENT as usize].len(), 2);
        // The even keys but key 0, and key 3.
        assert_eq!((q.once_seen, q.once_wanted), (n as u32 / 2, 0));
        assert!(!q.admit_once);
    }

    /// The decision follows the tallies: one-hit entries are admitted
    /// while at least one in `ONCE_ODDS` was wanted again, and old evidence
    /// fades.
    #[test]
    fn judge_follows_the_odds() {
        let s = shard(1 << 20);
        let mut q = s.q.lock();
        let enough = JUDGE_EVERY.div_ceil(ONCE_ODDS);
        q.judge(0, enough - 1);
        q.judge(JUDGE_EVERY - 1, 0);
        assert!(!q.admit_once && q.once_seen == JUDGE_EVERY - 1, "undecided");
        q.judge(1, 0);
        assert!(!q.admit_once, "one short of the odds");
        assert_eq!(q.once_seen, JUDGE_EVERY / 2);
        assert_eq!(q.once_wanted, (enough - 1) / 2);
        let missing = enough - q.once_wanted;
        q.judge(JUDGE_EVERY / 2, missing);
        assert!(q.admit_once);
        // Nothing wanted from here on: the old points halve away.
        for _ in 0..3 {
            q.judge(JUDGE_EVERY / 2, 0);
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
        let s = shard(2000 * cost_of(10, 100));
        let mut written = Vec::new();
        // 3000 keys in a cycle.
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
                    .filter(|&k| flags_of(&s, k) & ONCE != 0)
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
        let s = shard(2000 * cost_of(10, 100));
        s.q.lock().admit_once = true;
        let mut written = Vec::new();
        for k in 0..2200 {
            write_then_read(&s, &mut written, k);
        }
        let moved =
            |from: usize| (from..from + 1500).filter(|&k| queue_of(&s, k) == Some(FREQUENT));
        assert!(moved(0).count() > 0);
        assert!(moved(0).all(|k| flags_of(&s, k) == HALF | ONCE));
        for k in 2200..40_000 {
            write_then_read(&s, &mut written, k);
        }
        assert!(!s.q.lock().admit_once);
        assert_eq!(moved(38_000).count(), 0);
    }

    /// A shard of 100 entries, all new and in RECENT, then ten more
    /// writes after key 0 was hit twice.
    fn ten_past_full() -> Shard {
        let s = shard(100 * cost_of(10, 100));
        for i in 0..100 {
            set(&s, i, 100);
        }
        assert!((0..100).all(|i| queue_of(&s, i) == Some(RECENT)));
        hit(&s, 0);
        hit(&s, 0);
        for i in 100..110 {
            set(&s, i, 100);
        }
        s
    }

    /// Entries never hit leave from RECENT's tail in the order they came;
    /// one hit twice moves to FREQUENT instead.
    #[test]
    fn tails_hit_twice_move_to_frequent() {
        let s = ten_past_full();
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(flags_of(&s, 0), HALF);
        assert!((1..11).all(|i| get(&s, &key(i)).is_none()));
        assert!((11..110).all(|i| get(&s, &key(i)).is_some()));
    }

    /// A key that comes back after the shard has turned over is a new key,
    /// whether or not the index still holds its ghost.
    #[test]
    fn an_old_ghost_counts_for_nothing() {
        let cap = 100 * (cost_of(10, 100));
        let s = shard(cap);
        for i in 0..300 {
            set(&s, i, 100);
        }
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
        let s = shard(1 << 20);
        set(&s, 0, 100);
        set_ttl(&s, 1, 100, 10, 1);
        set_ttl(&s, 2, 100, 10, 1);
        assert!(del(&s, &key(0)));
        assert_eq!(s.crawl(1, 20, &epoch::pin()).expired, 0, "key 0, dead");
        assert_eq!(s.crawl(1, 20, &epoch::pin()).expired, 1);
        let g = epoch::pin();
        let e = s.get(h(&key(2)), &key(2), &g).unwrap();
        assert_eq!(s.reclaim(&e, &g).small, 1);
        assert_eq!(s.index.ghosts(), [0, 0]);
        for i in 0..3 {
            set(&s, i, 100);
            assert_eq!(queue_of(&s, i), Some(RECENT));
        }

        let s = shard(10 * cost_of(10, 100));
        set_ttl(&s, 0, 100, 10, 1);
        for i in 1..10 {
            set(&s, i, 100);
        }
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
        let s = shard(10 * cost);
        set_ttl(&s, 0, 100, 10, 1);
        for i in 1..10 {
            set(&s, i, 100);
        }
        let large = key(99);
        let g = epoch::pin();
        s.set(&large, &vec![0u8; 3 * cost], h(&large), 0, || 20, &g);
        assert!(s.used_bytes() <= 10 * cost, "{}", s.used_bytes());
        assert_eq!(s.stats.expired.load(Relaxed), 1);
        assert!(s.stats.evictions.load(Relaxed) >= 2);
        assert!(get(&s, &large).is_some());
    }

    /// A key written again while the index still holds its ghost enters
    /// FREQUENT, one hit short like an entry moved there, and moves
    /// RECENT's target: up if RECENT gave it up too early, down if FREQUENT
    /// did.
    #[test]
    fn ghost_hits_move_the_target() {
        let (n, cost) = (1000, cost_of(10, 100));
        let cap = n * cost;
        let s = shard(cap);
        let target = || s.q.lock().target;
        assert_eq!(target(), cap * START_PCT / 100);
        // Fill, evict 20 unread keys from RECENT, and bring them back.
        for i in 0..n + 20 {
            set(&s, i, 100);
        }
        assert_eq!(s.index.ghosts(), [20, 0]);
        let before = target();
        for i in 0..20 {
            set(&s, i, 100);
        }
        assert_eq!(target(), before + 20 * ADAPT * cost);
        assert!((0..20).all(|i| queue_of(&s, i) == Some(FREQUENT)));
        assert!((0..20).all(|i| flags_of(&s, i) == HALF));
        // They sit unread in FREQUENT. With the target above what RECENT
        // holds, FREQUENT's tails go next; bring those back too.
        s.q.lock().target = cap;
        for i in 2 * n..2 * n + 20 {
            set(&s, i, 100);
        }
        assert!((0..20).all(|i| get(&s, &key(i)).is_none()));
        for i in 0..20 {
            set(&s, i, 100);
        }
        assert!(target() <= cap - 20 * ADAPT * cost, "{}", target());
        assert!(s.used_bytes() <= cap);
    }

    /// An overwrite keeps the entry's queue and its flags.
    #[test]
    fn an_overwrite_keeps_queue_and_flags() {
        let s = ten_past_full();
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        hit(&s, 0);
        set(&s, 0, 100);
        assert_eq!(queue_of(&s, 0), Some(FREQUENT));
        assert_eq!(flags_of(&s, 0), HALF | REFERENCED);
        hit(&s, 50);
        set(&s, 50, 100);
        assert_eq!(queue_of(&s, 50), Some(RECENT));
        assert_eq!(flags_of(&s, 50), HALF);
        set(&s, 109, 100);
        assert_eq!(flags_of(&s, 109), YOUNG);
    }

    /// With every entry hit twice, a write moves on at most `SWEEP_MAX`
    /// tails before it evicts one anyway.
    #[test]
    fn a_sweep_is_bounded() {
        let n = 4 * SWEEP_MAX;
        let cap = n * (cost_of(10, 100));
        let s = shard(cap);
        for i in 0..n {
            set(&s, i, 100);
        }
        // The newest `YOUTH` are young, and stay one hit short.
        for i in 0..n {
            hit(&s, i);
            hit(&s, i);
        }
        set(&s, n, 100);
        assert_eq!(s.len(), n);
        assert_eq!(s.stats.evictions.load(Relaxed), 1);
        let still = (0..n)
            .filter(|&i| queue_of(&s, i).is_some() && flags_of(&s, i) & REFERENCED != 0)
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
        let s = shard(n * cost_of(10, 100));
        for i in 0..n {
            set(&s, i, 100);
        }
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
        assert_eq!(q.q[FREQUENT as usize].len(), SWEEP_MAX);
        assert_eq!((q.once_seen, q.once_wanted), (1, 0));
    }

    /// A working set that slides through the key space, in a shard twice
    /// its size: nothing in the window is evicted, so every key misses once
    /// and never again. (A fixed small RECENT fails this: new keys are read
    /// again only after it has given them up.)
    #[test]
    fn a_sliding_working_set_that_fits_is_never_evicted() {
        let (window, cost) = (500, cost_of(10, 100));
        let s = shard(2 * window * cost);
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

    /// A look-aside read as `Cache` does it: a hit is counted, a miss
    /// writes the key.
    fn access(s: &Shard, k: usize) -> bool {
        let found = hit(s, k);
        if found {
            s.stats.get_hits.fetch_add(1, Relaxed);
        } else {
            set(s, k, 100);
        }
        found
    }

    /// A shard of `n` entries as a long skewed phase leaves it: FREQUENT
    /// full of keys (`10_000..`) that are no longer read, and next to no
    /// RECENT.
    fn after_a_skewed_phase(n: usize) -> Shard {
        let s = shard(n * cost_of(10, 100));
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
        assert!(s.q.lock().q[FREQUENT as usize].len() > n * 9 / 10);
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
        let s = shard(n * cost_of(10, 100));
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
        let s = shard(n * cost);
        let mut q = s.q.lock();
        q.target = 0;
        let mut back = |age: u64| {
            q.recent_evictions += 5000;
            q.witness[1] = (7, q.recent_evictions - age);
            q.witness_return(1, cost, n * cost, n);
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
        q.witness_return(0, cost, n * cost, n);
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
        assert!(check_fits(b"k", &[0; 100], 1000).is_ok());
        assert!(check_fits(b"k", &[0; 5000], 1000).is_err());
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

    /// Slots leaving a queue's head between chunks (as replacement pops
    /// them) do not make the pass skip the ones behind them.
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
            let queue = q.crawl.0;
            for _ in 0..64 {
                let Some(e) = q.pop(queue) else { break };
                if e.live() {
                    q.push(queue, e);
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

    /// One-off keys pass through RECENT and leave FREQUENT alone, however
    /// many there are; an idle entry leaves FREQUENT when the new keys are
    /// read again and need the room there.
    #[test]
    fn idle_frequent_entries_leave_for_reused_keys() {
        let cap = 400 * (cost_of(10, 100));
        let s = shard(cap);
        for i in 0..400 {
            set(&s, i, 100);
        }
        hit(&s, 0);
        hit(&s, 0);
        for i in 400..4000 {
            set(&s, i, 100);
        }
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
